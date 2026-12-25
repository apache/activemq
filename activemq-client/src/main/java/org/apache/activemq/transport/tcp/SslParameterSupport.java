/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.tcp;

import java.io.IOException;
import java.net.Socket;
import java.net.SocketException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;

import org.apache.activemq.broker.SslContext;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.transport.TransportServerSupport;
import org.apache.activemq.util.IOExceptionSupport;
import org.apache.activemq.util.IntrospectionSupport;
import org.apache.activemq.util.StringArrayConverter;
import org.apache.activemq.util.URISupport;
import org.apache.activemq.util.URISupport.CompositeData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies the {@code namedGroups} and {@code requirePostQuantumKeyExchange}
 * options of the ssl transports. An option that cannot be honoured is refused
 * when the connector starts or the client connects: without TLS, without a
 * value, in a place where it would be ignored, with a group that TLS does not
 * support, or with other settings that would refuse every connection.
 *
 * <p>The options are for the TLS implementation of Java itself (SunJSSE). Another
 * provider may accept the groups without enforcing them, so it is refused.
 */
public final class SslParameterSupport {

    private static final Logger LOG = LoggerFactory.getLogger(SslParameterSupport.class);

    /** the hybrid groups of JEP 527, in preference order */
    private static final List<String> POST_QUANTUM_GROUPS = List.of("X25519MLKEM768", "SecP256r1MLKEM768", "SecP384r1MLKEM1024");

    private static final String TLS_1_3 = "TLSv1.3";
    private static final int SUPPORTED_GROUPS_EXTENSION = 10;

    private static final String NAMED_GROUPS = "namedGroups";
    private static final String REQUIRE_POST_QUANTUM = "requirePostQuantumKeyExchange";

    /** the package of the engines and sockets of SunJSSE, the same in every Java version */
    private static final String SUN_JSSE_PACKAGE = "sun.security.ssl.";

    private static final List<String> ALL_PROTOCOLS = List.of("TLSv1.2", TLS_1_3);

    // the answers of TLS, which stay the same while the JVM runs
    private static final Map<String, Boolean> SUPPORTED = new ConcurrentHashMap<>();
    private static final Map<List<List<String>>, Boolean> USABLE = new ConcurrentHashMap<>();
    private static final Set<List<String>> WARNED = ConcurrentHashMap.newKeySet();

    private SslParameterSupport() {
    }

    public static void apply(SSLEngine engine, String[] namedGroups, boolean requirePostQuantum) {
        apply(engine, engine::getSSLParameters, engine::setSSLParameters, namedGroups, requirePostQuantum);
    }

    public static void apply(SSLSocket socket, String[] namedGroups, boolean requirePostQuantum) {
        apply(socket, socket::getSSLParameters, socket::setSSLParameters, namedGroups, requirePostQuantum);
    }

    /** For a server, which has the options as text. */
    public static void apply(SSLEngine engine, Map<String, ?> options) {
        if (isRequested(options)) {
            apply(engine, namedGroups(options), isPostQuantumRequired(options));
        }
    }

    /** For a server, which has the options as text. */
    public static void apply(SSLServerSocket socket, Map<String, ?> options) {
        if (isRequested(options)) {
            apply(socket, socket::getSSLParameters, socket::setSSLParameters, namedGroups(options), isPostQuantumRequired(options));
        }
    }

    /**
     * Call this after every other setting of the socket or engine. It checks what the
     * others have left, and limits a connection with only post-quantum groups to
     * TLSv1.3, as an earlier protocol would use a classical key exchange.
     *
     * @param tls the engine or socket itself, which tells the implementation
     * @param current reads its parameters, not called when neither option is set
     * @param changed takes the parameters back
     */
    private static void apply(Object tls, Supplier<SSLParameters> current, Consumer<SSLParameters> changed, String[] namedGroups, boolean requirePostQuantum) {
        if (namedGroups == null && !requirePostQuantum) {
            return;
        }
        if (namedGroups != null && requirePostQuantum) {
            throw new IllegalArgumentException("requirePostQuantumKeyExchange and namedGroups cannot both be set");
        }
        if (!tls.getClass().getName().startsWith(SUN_JSSE_PACKAGE)) {
            throw new IllegalArgumentException(setting(namedGroups) + " can be used with the TLS implementation of Java only, not with " + tls.getClass().getName());
        }
        if (IntrospectionSupport.findSetterMethod(SSLParameters.class, NAMED_GROUPS) == null) {
            throw new IllegalArgumentException(setting(namedGroups) + " needs SSLParameters.setNamedGroups of Java 20 and later, this is Java "
                + Runtime.version());
        }
        checkSupported(namedGroups, requirePostQuantum);
        List<String> groups = groups(namedGroups, requirePostQuantum);
        SSLParameters parameters = current.get();
        if (groups.stream().allMatch(SslParameterSupport::isPostQuantum)) {
            List<String> protocols = List.of(parameters.getProtocols());
            if (!protocols.contains(TLS_1_3)) {
                throw new IllegalArgumentException(setting(namedGroups) + " needs " + TLS_1_3 + ", the enabled protocols are " + protocols);
            }
            List<String> cipherSuites = List.of(parameters.getCipherSuites());
            if (cipherSuites.stream().noneMatch(SslParameterSupport::isTls13CipherSuite)) {
                throw new IllegalArgumentException(setting(namedGroups) + " needs a cipher suite of " + TLS_1_3 + ", the enabled ones are " + cipherSuites);
            }
            parameters.setProtocols(new String[] {TLS_1_3});
        }
        // what the security properties of the JVM disable is still in the lists, so ask TLS itself
        List<String> protocols = List.of(parameters.getProtocols());
        List<String> cipherSuites = List.of(parameters.getCipherSuites());
        if (!USABLE.computeIfAbsent(List.of(protocols, cipherSuites, groups), key -> offeredGroups(protocols, cipherSuites, groups) > 0)) {
            throw new IllegalArgumentException(setting(namedGroups) + " cannot be used with the enabled protocols " + protocols + " and cipher suites " + cipherSuites);
        }
        setNamedGroups(parameters, groups);
        changed.accept(parameters);
    }

    /** by name, as the method is newer than Java 17 */
    private static void setNamedGroups(SSLParameters parameters, List<String> groups) {
        IntrospectionSupport.setProperty(parameters, NAMED_GROUPS, groups.toArray(new String[0]));
    }

    /** such as TLS_AES_128_GCM_SHA256, the names of earlier suites have the key exchange before _WITH_ */
    private static boolean isTls13CipherSuite(String cipherSuite) {
        return !cipherSuite.contains("_WITH_") && !cipherSuite.endsWith("_SCSV");
    }

    /** the namedGroups in the options of a server, or null */
    public static String[] namedGroups(Map<String, ?> options) {
        return options.containsKey(NAMED_GROUPS) ? parseNamedGroups(options.get(NAMED_GROUPS)) : null;
    }

    /** whether the options of a server require post-quantum key exchange */
    public static boolean isPostQuantumRequired(Map<String, ?> options) {
        return options.containsKey(REQUIRE_POST_QUANTUM) && parseRequired(options.get(REQUIRE_POST_QUANTUM));
    }

    /** post-quantum or classical when the options of a server allow nothing else with TLSv1.3, otherwise unknown */
    public static String keyExchange(Map<String, ?> options) {
        String[] groups = namedGroups(options);
        if (isPostQuantumRequired(options) || groups != null && Arrays.stream(groups).allMatch(SslParameterSupport::isPostQuantum)) {
            return "post-quantum";
        }
        return groups != null && Arrays.stream(groups).noneMatch(SslParameterSupport::isPostQuantum) ? "classical" : "unknown";
    }

    /** Takes only true and false, anything else would leave the requirement off. */
    public static boolean parseRequired(Object value) {
        String text = requireValue(REQUIRE_POST_QUANTUM, value);
        if (!"true".equalsIgnoreCase(text) && !"false".equalsIgnoreCase(text)) {
            throw new IllegalArgumentException(REQUIRE_POST_QUANTUM + " is true or false, not '" + text + "'");
        }
        return Boolean.parseBoolean(text);
    }

    public static String[] parseNamedGroups(Object value) {
        return Arrays.stream(requireValue(NAMED_GROUPS, value).split(",", -1))
            .map(group -> requireValue(NAMED_GROUPS + " entry", group).trim()).toArray(String[]::new);
    }

    /** an option that is there without a value was meant to do something */
    private static String requireValue(String option, Object value) {
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException(option + " has no value");
        }
        return value.toString();
    }

    /** whether a server was given one of the options, the names are without the transport. prefix */
    public static boolean isRequested(Map<String, ?> options) {
        return options != null && (options.containsKey(NAMED_GROUPS) || options.containsKey(REQUIRE_POST_QUANTUM));
    }

    /**
     * Refuses the options of a connector that it would ignore or that would make it
     * refuse every client. The server has been created but not started.
     *
     * @param sslContext the context the server was given, or null when it uses the default of the JVM
     */
    public static void checkConnector(URI bindLocation, TransportServer server, SslContext sslContext) throws IOException {
        try {
            checkOptionNames(bindLocation, "transport.");
            Map<String, Object> transportOptions = IntrospectionSupport.extractProperties(new HashMap<>(URISupport.parseParameters(bindLocation)), "transport.");
            if (!isRequested(transportOptions)) {
                return;
            }
            if (!server.isSslServer()) {
                throw new IllegalArgumentException(NAMED_GROUPS + " and " + REQUIRE_POST_QUANTUM + " cannot be used on a connector without TLS");
            }
            if (server instanceof TcpTransportServer tcpServer) {
                SSLContext context = sslContext != null ? sslContext.getSSLContext() : SSLContext.getDefault();
                if (!(tcpServer.serverSocket instanceof SSLServerSocket)) {
                    checkEngine(context, transportOptions);
                }
                checkConnection(tcpServer, context, transportOptions);
            } else {
                // https and wss apply the options to an engine of Jetty when they start
                checkSupported(namedGroups(transportOptions), isPostQuantumRequired(transportOptions));
            }
        } catch (Exception e) {
            throw IOExceptionSupport.create("Invalid transport options: " + e.getMessage(), e);
        }
    }

    /** The nio transports create an engine for each connection, this creates one in the same way. */
    private static void checkEngine(SSLContext context, Map<String, ?> transportOptions) {
        SSLEngine engine = context.createSSLEngine();
        engine.setUseClientMode(false);
        if (transportOptions.get("enabledCipherSuites") != null) {
            engine.setEnabledCipherSuites(StringArrayConverter.convertToStringArray(transportOptions.get("enabledCipherSuites")));
        }
        if (transportOptions.get("enabledProtocols") != null) {
            engine.setEnabledProtocols(StringArrayConverter.convertToStringArray(transportOptions.get("enabledProtocols")));
        }
        apply(engine, transportOptions);
    }

    /**
     * Checks an unconnected socket that has the settings of an accepted one. The
     * transport.socket. options can override what the server socket has, so a conflict
     * would refuse every client.
     */
    private static void checkConnection(TcpTransportServer server, SSLContext context, Map<String, ?> transportOptions) throws IOException {
        if (!(server.serverSocket instanceof SSLServerSocket serverSocket)) {
            try (Socket socket = new Socket()) {
                configure(new TcpTransport(null, socket), socket, transportOptions);
            }
            return;
        }
        try (SSLSocket socket = (SSLSocket) context.getSocketFactory().createSocket()) {
            configureAccepted(socket, serverSocket, transportOptions);
            if (socket.getUseClientMode() || !socket.getEnableSessionCreation()) {
                throw new IllegalArgumentException("a connector cannot accept a connection with useClientMode=true or enableSessionCreation=false");
            }
        }
    }

    /** Gives an unconnected socket the settings that a blocking server gives every accepted one. */
    static void configureAccepted(SSLSocket socket, SSLServerSocket serverSocket, Map<String, ?> transportOptions) throws IOException {
        socket.setUseClientMode(serverSocket.getUseClientMode());
        socket.setEnableSessionCreation(serverSocket.getEnableSessionCreation());
        socket.setSSLParameters(serverSocket.getSSLParameters());
        configure(new SslTransport(null, socket), socket, transportOptions);
    }

    private static void configure(TcpTransport transport, Socket socket, Map<String, ?> transportOptions) throws SocketException {
        Map<String, Object> options = new HashMap<>(transportOptions);
        Map<String, Object> socketOptions = IntrospectionSupport.extractProperties(options, "socket.");
        IntrospectionSupport.setProperties(transport, options);
        transport.setSocketOptions(socketOptions);
        transport.initialiseSocket(socket);
    }

    /**
     * Refuses one of the options where it would be ignored. URISupport reads a location
     * without complaint when an option has another prefix, is in another case, is there
     * twice or follows a wrong separator, so it has to find the option as often as it is
     * written. The values of other options are not looked at.
     *
     * <p>The addresses inside of a composite location are checked as well. One with a
     * mistake would be refused when it is used, and until then the client would connect to
     * the others.
     *
     * @param prefixes those that the options have in this place, none where they have no effect
     */
    public static void checkOptionNames(URI location, String... prefixes) {
        if (location == null) {
            return;
        }
        if (isMentioned(location)) {
            checkAddresses(location);
            addresses(location).forEach(address -> checkOptionNames(address, prefixes(address)));
        }
        if (URISupport.isListWithoutBrackets(location)) {
            // its options are those of the addresses, only a fragment is for the list itself
            if (location.getRawFragment() != null && isMentioned(location.getRawFragment())) {
                throw new IllegalArgumentException(NAMED_GROUPS + " and " + REQUIRE_POST_QUANTUM + " would be ignored behind a number sign");
            }
            return;
        }
        if (!isWritten(location)) {
            return;
        }
        Map<String, String> options = parameters(location);
        for (String option : List.of(NAMED_GROUPS, REQUIRE_POST_QUANTUM)) {
            List<String> found = Arrays.stream(prefixes).map(prefix -> prefix + option).filter(options::containsKey).toList();
            if (count(option, written(location)) != found.size() || count(option, read(location)) != found.size()) {
                // without the location, its options may hold a password
                throw new IllegalArgumentException(option + " would be ignored in this place or form" + (prefixes.length == 0 ? "" : ", write it once as "
                    + Arrays.stream(prefixes).map(prefix -> prefix + option).collect(Collectors.joining(" or "))));
            }
            found.forEach(name -> checkValue(option, options.get(name)));
        }
    }

    private static void checkValue(String option, String value) {
        if (option.equals(NAMED_GROUPS)) {
            parseNamedGroups(value);
        } else {
            parseRequired(value);
        }
    }

    /** the prefixes of the options in an address inside of another one */
    private static String[] prefixes(URI address) {
        return switch (String.valueOf(address.getScheme())) {
            case "failover" -> new String[] {"nested."};
            case "discovery" -> new String[] {"nested.", "discovered."};
            case "fanout" -> new String[] {"discovered."};
            case "static", "masterslave" -> new String[0];
            default -> new String[] {""};
        };
    }

    /** the addresses in a composite location, none for another one */
    private static List<URI> addresses(URI location) {
        if (!URISupport.hasBrackets(location) && !URISupport.isListWithoutBrackets(location)) {
            return List.of();
        }
        try {
            return List.of(URISupport.parseComposite(location).getComponents());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid address: " + e.getReason());
        }
    }

    /**
     * Refuses the options for a discovery agent, which has no use for them.
     *
     * @param addresses all in the brackets of the discovery URL, where only the first one is used
     */
    public static void checkDiscoveryAgent(URI... addresses) {
        checkSameOptions(List.of(addresses));
        checkOptionNames(addresses[0]);
    }

    /**
     * Refuses a list of addresses without brackets that do not have the same options. There
     * an option is for the address it follows, such as the last one in
     * failover:ssl://host1,ssl://host2?option, and the others would connect without it.
     * Inside of brackets a list like that has no clear end, so it counts with all that
     * follows it.
     */
    public static void checkAddresses(URI location) {
        if (!isMentioned(location)) {
            return;
        }
        List<URI> addresses = addresses(location);
        int start = 0;
        while (URISupport.hasBrackets(location) && start < addresses.size() && !URISupport.isListWithoutBrackets(addresses.get(start))) {
            start++;
        }
        checkSameOptions(addresses.subList(start, addresses.size()));
    }

    private static void checkSameOptions(List<URI> addresses) {
        Set<List<Object>> found = new HashSet<>();
        for (URI address : addresses) {
            try {
                // one with a mistake in the option is refused when it is used
                found.add(List.of(isMentioned(address), isMentioned(address) ? sharedOptions(address) : Map.of()));
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException("Invalid address: " + e.getReason());
            }
        }
        if (found.size() > 1) {
            throw new IllegalArgumentException(NAMED_GROUPS + " and " + REQUIRE_POST_QUANTUM + " would not be used for every address, write the addresses in brackets"
                + " and the option behind them, such as failover:(ssl://host1,ssl://host2)?nested." + REQUIRE_POST_QUANTUM + "=true");
        }
    }

    /** whether the text has the name of one of the options anywhere, also in an address inside */
    private static boolean isMentioned(URI location) {
        return isMentioned(location.toString());
    }

    private static boolean isMentioned(String text) {
        String decoded = decode(decode(text)).toLowerCase(Locale.ROOT);
        return decoded.contains(NAMED_GROUPS.toLowerCase(Locale.ROOT)) || decoded.contains(REQUIRE_POST_QUANTUM.toLowerCase(Locale.ROOT));
    }

    private static Map<String, String> parameters(URI location) {
        try {
            return URISupport.parseParameters(location);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid options: " + e.getReason());
        }
    }

    private static int count(String option, List<String> names) {
        return (int) names.stream().filter(name -> option.equalsIgnoreCase(withoutPrefix(name))).count();
    }

    /**
     * The names of the options as they are written in the location itself. Those of an
     * address inside a composite location do not count. URISupport separates options with
     * &amp; only and skips all before the last question mark, so a semicolon or a second
     * question mark in front of an option is a mistake. So is an option without any
     * question mark, which is in the path or the fragment. An escaped separator is part of
     * a value.
     */
    private static List<String> written(URI location) {
        // without brackets an option is decoded once more, by URI.getQuery
        boolean decodedTwice = location != null && !URISupport.hasBrackets(location);
        Stream<String> options = Arrays.stream(optionsOf(location).split("[&;?]")).map(option -> decodedTwice ? decode(option.replace("+", "%2B")) : option);
        Stream<String> others = Arrays.stream(textAroundOptions(location).split("[/&;?#]")).filter(text -> text.contains("="));
        return Stream.concat(options, others).map(SslParameterSupport::name).toList();
    }

    /** The text of the location itself without its options, and without the addresses inside of brackets. */
    private static String textAroundOptions(URI location) {
        if (location == null) {
            return "";
        }
        try {
            String text = URISupport.removeQuery(location).getRawSchemeSpecificPart();
            if (URISupport.hasBrackets(location)) {
                text = text.substring(URISupport.indexOfParenthesisMatch(text, text.indexOf('(')) + 1);
            }
            return text + '#' + location.getRawFragment();
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(e.getReason());
        }
    }

    /**
     * The names of the options as URISupport reads them. Without brackets it decodes the
     * options before it separates them. An escaped &amp; ends a value there, and the rest of
     * the value is an option that nobody has written.
     */
    private static List<String> read(URI location) {
        String options = optionsOf(location);
        if (!options.isEmpty() && !URISupport.hasBrackets(location)) {
            options = location.getQuery();
        }
        return Arrays.stream(options.substring(options.lastIndexOf('?') + 1).split("&")).map(SslParameterSupport::name).toList();
    }

    private static String optionsOf(URI location) {
        try {
            String options = location != null ? URISupport.getOptions(location) : null;
            return options != null ? options : "";
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(e.getReason());
        }
    }

    private static String name(String option) {
        return decode(option.split("=", 2)[0]);
    }

    private static String decode(String text) {
        try {
            return URLDecoder.decode(text, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            LOG.trace("A percent sign in an option is not an encoded character", e);
            return text;
        }
    }

    private static String withoutPrefix(String name) {
        return name.substring(name.lastIndexOf('.') + 1).trim();
    }

    /**
     * Refuses an option that is lost when the options of a location are read into a map
     * and written again, as the connection factory does when it takes out those for
     * itself. One that is given twice would be there once, and it can be the wrong one.
     * The transport checks the rest.
     */
    public static void checkRewritten(URI location) {
        Map<String, String> options = parameters(location);
        for (String option : List.of(NAMED_GROUPS, REQUIRE_POST_QUANTUM)) {
            List<String> names = options.keySet().stream().filter(name -> option.equalsIgnoreCase(withoutPrefix(name))).toList();
            if (count(option, written(location)) != names.size() || count(option, read(location)) != names.size()) {
                throw new IllegalArgumentException(option + " is given twice or would be ignored in this form");
            }
            names.forEach(name -> requireValue(name, options.get(name)));
        }
    }

    private static boolean isWritten(URI location) {
        return Stream.of(written(location), read(location)).anyMatch(names -> count(NAMED_GROUPS, names) + count(REQUIRE_POST_QUANTUM, names) > 0);
    }

    /**
     * The options that every one of these addresses has with the same value. A composite
     * address has those of the addresses inside, and the ones that it adds to them.
     */
    public static Map<String, String> sharedOptions(URI... locations) throws URISyntaxException {
        Map<String, String> shared = null;
        for (URI location : locations) {
            Map<String, String> options;
            if (URISupport.hasBrackets(location) || URISupport.isListWithoutBrackets(location)) {
                CompositeData composite = URISupport.parseComposite(location);
                options = new HashMap<>(sharedOptions(composite.getComponents()));
                for (String prefix : List.of("nested.", "discovered.")) {
                    IntrospectionSupport.extractProperties(new HashMap<>(composite.getParameters()), prefix)
                        .forEach((name, value) -> options.put(name, (String) value));
                }
            } else {
                options = new HashMap<>(URISupport.parseParameters(location));
            }
            options.keySet().retainAll(List.of(NAMED_GROUPS, REQUIRE_POST_QUANTUM));
            if (shared == null) {
                shared = options;
            } else {
                shared.entrySet().retainAll(options.entrySet());
            }
        }
        return shared != null ? shared : Map.of();
    }

    /**
     * Gives an address the options that the others share, when it comes from somebody
     * else, such as a broker. One that has an option with another value gets it as well
     * and is refused then.
     */
    public static URI withSharedOptions(URI location, Map<String, String> shared) throws URISyntaxException {
        if (shared.isEmpty()) {
            return location;
        }
        Map<String, String> missing = new HashMap<>(shared);
        missing.entrySet().removeAll(sharedOptions(location).entrySet());
        // a composite address hands the nested. options on to those inside
        String prefix = URISupport.hasBrackets(location) ? "nested." : "";
        return URISupport.addOptions(location, missing.entrySet().stream().collect(Collectors.toMap(option -> prefix + option.getKey(), Map.Entry::getValue)));
    }

    /**
     * Refuses a server with the options that did not pass {@link #checkConnector}, as
     * one that the application has bound itself, since nothing has checked that it
     * applies them.
     */
    public static void checkBoundElsewhere(TransportServer server) {
        if (server == null || server instanceof TransportServerSupport support && support.isOptionsChecked()) {
            return;
        }
        boolean requested = server instanceof TransportServerSupport support
            && (isRequested(support.getTransportOptions()) || isWritten(support.getBindLocation()));
        if (requested || isWritten(server.getConnectURI())) {
            throw new IllegalArgumentException(NAMED_GROUPS + " and " + REQUIRE_POST_QUANTUM
                + " cannot be used on a server that was bound before it was added to the broker, add the connector by its URI");
        }
    }

    /**
     * Refuses a group that TLS does not support, such as a misspelled one, which Java
     * ignores without a word. A known post-quantum group may be missing when another
     * group is left, so one list can serve several Java versions.
     */
    static void checkSupported(String[] namedGroups, boolean requirePostQuantum) {
        if (namedGroups == null && !requirePostQuantum) {
            return;
        }
        List<String> groups = groups(namedGroups, requirePostQuantum);
        List<String> unsupported = groups.stream().filter(group -> !SUPPORTED.computeIfAbsent(group, SslParameterSupport::isSupported)).toList();
        if (unsupported.size() == groups.size() || !unsupported.stream().allMatch(group -> POST_QUANTUM_GROUPS.stream().anyMatch(group::equalsIgnoreCase))) {
            throw new IllegalArgumentException(setting(namedGroups) + ": the TLS of Java " + Runtime.version() + " does not support " + unsupported);
        }
        if (!unsupported.isEmpty() && !requirePostQuantum && WARNED.add(groups)) {
            LOG.warn("The TLS of Java {} does not support {} of namedGroups {}, the other groups are used", Runtime.version(), unsupported, groups);
        }
    }

    private static boolean isSupported(String group) {
        if (offeredGroups(ALL_PROTOCOLS, null, null) == 0) {
            throw new IllegalArgumentException(NAMED_GROUPS + " and " + REQUIRE_POST_QUANTUM + " cannot be checked, as the TLS of this JVM"
                + " offers no named groups. The system property jdk.tls.client.disableExtensions can turn them off");
        }
        return offeredGroups(ALL_PROTOCOLS, null, List.of(group)) == 1;
    }

    /**
     * Asks SunJSSE for a ClientHello with these settings and counts the groups it offers.
     * SSLParameters.getNamedGroups is no answer, it lists the groups that are used by
     * default, which jdk.tls.namedGroups changes. The answer is the same for every
     * SSLContext of SunJSSE, and apply refuses any other implementation.
     *
     * <p>Protocols and cipher suites are always set. Their defaults here are those of a
     * client, which jdk.tls.client.protocols and jdk.tls.client.cipherSuites change.
     *
     * @param cipherSuites null for all that are supported
     * @param groups null for the default ones
     */
    private static int offeredGroups(List<String> protocols, List<String> cipherSuites, List<String> groups) {
        try {
            SSLEngine engine = probeEngine();
            SSLParameters parameters = engine.getSSLParameters();
            parameters.setProtocols(protocols.toArray(new String[0]));
            parameters.setCipherSuites(cipherSuites != null ? cipherSuites.toArray(new String[0]) : engine.getSupportedCipherSuites());
            if (groups != null) {
                setNamedGroups(parameters, groups);
            }
            engine.setSSLParameters(parameters);
            ByteBuffer hello = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
            engine.wrap(ByteBuffer.allocate(0), hello);
            hello.flip();
            // after the record header, the handshake header, the version and the random come
            // the session id, the cipher suites, the compression methods and the extensions
            hello.position(5 + 4 + 2 + 32);
            skip(hello, hello.get() & 0xff);
            skip(hello, hello.getShort() & 0xffff);
            skip(hello, hello.get() & 0xff);
            hello.getShort();
            while (hello.hasRemaining()) {
                int extension = hello.getShort() & 0xffff;
                int length = hello.getShort() & 0xffff;
                if (extension == SUPPORTED_GROUPS_EXTENSION) {
                    // the list starts with its length in bytes, a group has two
                    return (hello.getShort() & 0xffff) / 2;
                }
                skip(hello, length);
            }
        } catch (GeneralSecurityException | SSLException | RuntimeException e) {
            LOG.debug("No ClientHello with the named groups {}", groups, e);
        }
        return 0;
    }

    private static SSLEngine probeEngine() throws GeneralSecurityException {
        SSLContext context = SSLContext.getInstance("TLS", "SunJSSE");
        // no trust managers, so the trust store of the JVM is not read for this
        context.init(null, new TrustManager[0], null);
        SSLEngine engine = context.createSSLEngine();
        engine.setUseClientMode(true);
        return engine;
    }

    private static void skip(ByteBuffer buffer, int length) {
        buffer.position(buffer.position() + length);
    }

    private static List<String> groups(String[] namedGroups, boolean requirePostQuantum) {
        return requirePostQuantum ? POST_QUANTUM_GROUPS : List.of(namedGroups);
    }

    private static String setting(String[] namedGroups) {
        return namedGroups == null ? REQUIRE_POST_QUANTUM : NAMED_GROUPS + " " + Arrays.toString(namedGroups);
    }

    private static boolean isPostQuantum(String namedGroup) {
        return namedGroup.toUpperCase(Locale.ROOT).contains("MLKEM");
    }
}
