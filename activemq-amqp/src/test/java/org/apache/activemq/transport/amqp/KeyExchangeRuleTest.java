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
package org.apache.activemq.transport.amqp;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.Session;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQSslConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.DefaultSslContext;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.ConnectionControl;
import org.apache.activemq.transport.failover.FailoverTransport;
import org.apache.activemq.util.IntrospectionSupport;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

import com.sun.net.httpserver.HttpServer;

/**
 * One rule for every combination of settings: a connector that starts with the
 * requirement for post-quantum key exchange serves a client that has it and
 * refuses one that has not. Where that is not possible it does not start. A client
 * with the requirement never connects without it.
 *
 * <p>A client counts as served when the broker answers it, as some settings are
 * applied to a connection after its handshake.
 */
@Category(ParallelTest.class)
public class KeyExchangeRuleTest {

    private static final String REQUIRE = "requirePostQuantumKeyExchange=true";
    private static final String HYBRID = "X25519MLKEM768,SecP256r1MLKEM768,SecP384r1MLKEM1024";
    private static final String TLS12_SUITE = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256";
    private static final String TLS13_SUITE = "TLS_AES_128_GCM_SHA256";
    private static final String JMS_OPTION = "jms.useAsyncSend=true";
    private static final String HIDES_GROUPS = "-Djdk.tls.client.disableExtensions=supported_groups";

    private static final List<String> SSL = List.of("ssl", "nio+ssl", "auto+ssl", "auto+nio+ssl");
    private static final List<String> ALL = List.of("ssl", "nio+ssl", "auto+ssl", "auto+nio+ssl", "amqp+ssl", "amqp+nio+ssl",
            "mqtt+ssl", "mqtt+nio+ssl", "stomp+ssl", "stomp+nio+ssl", "https", "wss");

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder(new File("target"));

    private final List<String> violations = new ArrayList<>();
    private BrokerService broker;
    private DefaultSslContext sslContext;

    @Before
    public void setUp() throws Exception {
        sslContext = (DefaultSslContext) SslConnectorOptionsAndContextTest.sslContext("keystore");
        broker = startBroker(sslContext);
    }

    private static BrokerService startBroker(SslContext sslContext) throws Exception {
        BrokerService broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.setSslContext(sslContext);
        broker.start();
        broker.waitUntilStarted();
        return broker;
    }

    @After
    public void tearDown() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
    }

    /** protocols and cipher suites for the connector, and again for each connection with transport.socket. */
    @Test(timeout = 300000)
    public void everyCombinationOfProtocolsAndCipherSuites() throws Exception {
        assumeHybridGroups();
        String[] protocols = {null, "TLSv1.2", "TLSv1.3", "TLSv1.2,TLSv1.3"};
        String[] suites = {null, TLS12_SUITE, TLS13_SUITE, TLS12_SUITE + "," + TLS13_SUITE};
        int started = 0;
        for (String transport : SSL) {
            for (String policy : new String[] {REQUIRE, "namedGroups=X25519MLKEM768", "namedGroups=X25519MLKEM768,x25519"}) {
                for (String protocol : protocols) {
                    for (String suite : suites) {
                        for (String socketProtocol : protocols) {
                            for (String socketSuite : suites) {
                                started += check(transport, "transport." + policy + option("enabledProtocols", protocol) + option("enabledCipherSuites", suite)
                                        + option("socket.enabledProtocols", socketProtocol) + option("socket.enabledCipherSuites", socketSuite)) ? 1 : 0;
                            }
                        }
                    }
                }
            }
        }
        assertNoViolations();
        assertTrue("some have to start: " + started, started > 500);
    }

    private static String option(String name, String value) {
        return value != null ? "&transport." + name + "=" + value : "";
    }

    @Test(timeout = 120000)
    public void settingsThatRefuseEveryConnectionStopTheConnector() throws Exception {
        assumeHybridGroups();
        for (String transport : ALL) {
            for (String setting : new String[] {"socket.useClientMode=true", "useClientMode=true", "socket.enableSessionCreation=false", "enableSessionCreation=false",
                    "socket.needClientAuth=false", "socket.unknown=1", "verifyHostName=true"}) {
                check(transport, "transport." + REQUIRE + "&transport." + setting);
            }
        }
        assertNoViolations();
    }

    /** an unknown option is ignored, which must not happen to a requirement that is only in the wrong place */
    @Test(timeout = 120000)
    public void misplacedOptionsStopTheConnector() throws Exception {
        for (String transport : ALL) {
            for (String options : new String[] {REQUIRE, "socket." + REQUIRE, "transport.socket." + REQUIRE, "tcp." + REQUIRE, "auto." + REQUIRE, "http." + REQUIRE,
                    "wireFormat." + REQUIRE, "Transport." + REQUIRE, "transport.requirepostquantumkeyexchange=true", "transport.RequirePostQuantumKeyExchange=true",
                    "transport.namedgroups=X25519MLKEM768", "transport.socket.namedGroups=X25519MLKEM768",
                    "transport." + REQUIRE + "&transport.requirePostQuantumKeyExchange=false", "transport.namedGroups=X25519MLKEM768&transport.namedGroups=x25519",
                    "transport." + REQUIRE + "?transport.needClientAuth=false", "transport.needClientAuth=false;transport." + REQUIRE}) {
                TransportConnector connector = startConnector(broker, sslContext, transport, options);
                if (connector != null) {
                    violations.add(transport + "?" + options + " starts");
                    connector.stop();
                }
            }
        }
        assertNoViolations();
    }

    /**
     * Settings of the whole JVM, with the broker in a process of its own. Those for
     * clients must not keep a connector from starting, except for one that hides the
     * groups, as the options cannot be checked then. The Jetty connectors do take their
     * protocols and cipher suites from the defaults for clients.
     */
    @Test(timeout = 300000)
    public void settingsOfTheJvm() throws Exception {
        assumeHybridGroups();
        Map<String, Boolean> startsWith = new LinkedHashMap<>();
        startsWith.put("-Djdk.tls.client.cipherSuites=" + TLS12_SUITE, true);
        startsWith.put("-Djdk.tls.client.protocols=TLSv1.2", true);
        startsWith.put(HIDES_GROUPS, false);
        startsWith.put(HIDES_GROUPS + "|" + disabledAlgorithms("TLSv1.3"), false);
        startsWith.put(HIDES_GROUPS + "|-Djdk.tls.namedGroups=secp256r1", false);
        startsWith.put("-Djdk.tls.client.SignatureSchemes=rsa_pkcs1_sha256", true);
        startsWith.put("-Djdk.tls.namedGroups=secp256r1", true);
        startsWith.put(disabledAlgorithms("X25519MLKEM768"), true);
        startsWith.put(disabledAlgorithms("X25519MLKEM768, SecP256r1MLKEM768, SecP384r1MLKEM1024"), false);
        startsWith.put(disabledAlgorithms("TLSv1.3"), false);
        startsWith.put(disabledAlgorithms("TLS_AES_128_GCM_SHA256, TLS_AES_256_GCM_SHA384, TLS_CHACHA20_POLY1305_SHA256"), false);
        startsWith.put("-Djdk.tls.server.cipherSuites=" + TLS12_SUITE, false);
        startsWith.put("-Djdk.tls.server.protocols=TLSv1.2", false);
        for (Map.Entry<String, Boolean> setting : startsWith.entrySet()) {
            List<String> command = new ArrayList<>(List.of(System.getProperty("java.home") + "/bin/java"));
            command.addAll(List.of(setting.getKey().split("\\|")));
            command.addAll(List.of("-cp", System.getProperty("java.class.path"), OtherJvm.class.getName()));
            Process other = new ProcessBuilder(command).redirectErrorStream(true).start();
            int connectors = 0;
            try (BufferedReader output = new BufferedReader(new InputStreamReader(other.getInputStream())); OutputStream next = other.getOutputStream()) {
                for (String line = output.readLine(); line != null; line = output.readLine()) {
                    if (line.startsWith(OtherJvm.PREFIX)) {
                        String[] connector = line.substring(OtherJvm.PREFIX.length()).split(" ", 3);
                        String name = setting.getKey() + " " + connector[0];
                        int port = Integer.parseInt(connector[1]);
                        connectors++;
                        if (port >= 0) {
                            checkRule(name, REQUIRE, served(connector[0], port, HYBRID, "TLSv1.3"),
                                    served(connector[0], port, "x25519", "TLSv1.3") || served(connector[0], port, null, "TLSv1.2"));
                        }
                        if (connector[0].contains("ssl") && port >= 0 != setting.getValue()) {
                            violations.add(name + (port >= 0 ? " starts" : " does not start"));
                        }
                        if (port < 0 && setting.getKey().startsWith(HIDES_GROUPS) && !connector[2].contains("jdk.tls.client.disableExtensions")) {
                            violations.add(name + " does not say why: " + connector[2]);
                        }
                        next.write('\n');
                        next.flush();
                    }
                }
            }
            other.waitFor();
            assertEquals(setting.getKey(), ALL.size(), connectors);
        }
        assertNoViolations();
    }

    private String disabledAlgorithms(String names) throws IOException {
        Path file = folder.newFile().toPath();
        Files.writeString(file, "jdk.tls.disabledAlgorithms=SSLv3, TLSv1, TLSv1.1, " + names);
        return "-Djava.security.properties=" + file;
    }

    /** starts one connector after the other, prints its port and waits for a line */
    public static final class OtherJvm {
        static final String PREFIX = "connector: ";

        public static void main(String[] args) throws Exception {
            SslContext sslContext = SslConnectorOptionsAndContextTest.sslContext("keystore");
            BrokerService broker = startBroker(sslContext);
            BufferedReader next = new BufferedReader(new InputStreamReader(System.in));
            for (String transport : ALL) {
                TransportConnector connector = connector(broker, sslContext, transport, "transport." + REQUIRE);
                try {
                    connector.start();
                    System.out.println(PREFIX + transport + " " + connector.getConnectUri().getPort());
                } catch (Exception refused) {
                    System.out.println(PREFIX + transport + " -1 " + refused.getMessage().replace('\n', ' '));
                }
                next.readLine();
                connector.stop();
            }
            System.exit(0);
        }
    }

    /** a session from a connector without the requirement does not help with the one that has it */
    @Test(timeout = 60000)
    public void aResumedSessionIsNoWayAround() throws Exception {
        assumeHybridGroups();
        for (String transport : SSL) {
            TransportConnector open = startConnector(broker, sslContext, transport, "");
            TransportConnector strict = startConnector(broker, sslContext, transport, "transport." + REQUIRE);
            SSLContext client = clientContext();
            assertTrue(transport, served(client, transport, open.getConnectUri().getPort(), "x25519", "TLSv1.3"));
            assertTrue(transport, served(client, transport, open.getConnectUri().getPort(), "x25519", "TLSv1.3"));
            if (served(client, transport, strict.getConnectUri().getPort(), "x25519", "TLSv1.3")) {
                violations.add(transport);
            }
            open.stop();
            strict.stop();
        }
        assertNoViolations();
    }

    /** $ is the address of a broker, the forms that have to work are marked with a plus */
    @Test(timeout = 180000)
    public void aClientWithTheRequirementNeverConnectsWithoutIt() throws Exception {
        assumeHybridGroups();
        TransportConnector classical = startConnector(broker, sslContext, "ssl", "transport.enabledProtocols=TLSv1.2");
        TransportConnector capable = startConnector(broker, sslContext, "ssl", "");
        String once = "startupMaxReconnectAttempts=1&maxReconnectAttempts=1&timeout=2000";
        for (String form : new String[] {"+$?" + REQUIRE, "$?transport." + REQUIRE, "$?socket." + REQUIRE, "$?requirepostquantumkeyexchange=true",
                "$?requirePostQuantumKeyExchange", "$?" + REQUIRE + "&requirePostQuantumKeyExchange=false", "+nio+$?" + REQUIRE,
                "+failover:($?" + REQUIRE + ")?" + once, "+failover://($?" + REQUIRE + ")?" + once, "+failover:$?" + REQUIRE,
                "+failover:($)?nested." + REQUIRE + "&" + once, "failover:($)?" + REQUIRE + "&" + once,
                "+failover:($?" + REQUIRE + ",$)?nested." + REQUIRE + "&nested.soTimeout=0&" + once, "$?" + REQUIRE + "?soTimeout=0",
                "failover:($?" + REQUIRE + ")?nested.requirePostQuantumKeyExchange=false&" + once,
                "failover:($)?nested." + REQUIRE + "&nested.requirePostQuantumKeyExchange=false&" + once,
                "discovery:(static:($))?discovered." + REQUIRE + "&discovered.requirePostQuantumKeyExchange=false&" + once,
                "+discovery:(static:($))?discovered." + REQUIRE + "&" + once, "+discovery:(static:($))?nested." + REQUIRE + "&" + once,
                "+discovery:(static:($?" + REQUIRE + "))?" + once, "discovery:(static:($))?" + REQUIRE + "&" + once,
                "+fanout:(static:($?" + REQUIRE + "))?minAckCount=1", "+fanout:(static:($))?minAckCount=1&discovered." + REQUIRE,
                "fanout:(static:($))?minAckCount=1&" + REQUIRE, "fanout:(static:($))?minAckCount=1&nested." + REQUIRE,
                // the connection factory takes the jms. options out of the URL and writes it again
                "+$?" + REQUIRE + "&" + JMS_OPTION, "$?" + REQUIRE + "&requirePostQuantumKeyExchange=false&" + JMS_OPTION,
                "$?" + JMS_OPTION + "&" + REQUIRE + "&requirePostQuantumKeyExchange=false", "$?" + JMS_OPTION + ";" + REQUIRE,
                "$?" + REQUIRE + "?" + JMS_OPTION, "$?requirePostQuantumKeyExchange&" + JMS_OPTION,
                "+failover:($)?nested." + REQUIRE + "&" + JMS_OPTION + "&" + once,
                "failover:($)?nested." + REQUIRE + "&nested.requirePostQuantumKeyExchange=false&" + JMS_OPTION + "&" + once,
                "failover://($)?nested." + REQUIRE + "&nested.requirePostQuantumKeyExchange=false&" + JMS_OPTION + "&" + once,
                "failover:($)?nested." + REQUIRE + "?" + JMS_OPTION + "&" + once, "failover:($)?" + JMS_OPTION + ";nested." + REQUIRE + "&" + once,
                "failover:($?" + REQUIRE + "&requirePostQuantumKeyExchange=false)?" + JMS_OPTION + "&" + once,
                "+failover:(failover:($)?nested." + REQUIRE + ")?nested.timeout=20000&" + once,
                // an escaped separator in the value of another option
                "$?" + REQUIRE + "&jms.clientIDPrefix=a%26requirePostQuantumKeyExchange=false", "+$?" + REQUIRE + "&jms.clientIDPrefix=a%3BrequirePostQuantumKeyExchange=false",
                "+failover:($)?nested." + REQUIRE + "&jms.clientIDPrefix=a%26nested.requirePostQuantumKeyExchange=false&" + once,
                "+failover://($)?nested." + REQUIRE + "&jms.clientIDPrefix=a%26nested.requirePostQuantumKeyExchange=false&" + once,
                "+failover://($)?nested.namedGroups=X25519MLKEM768%2CSecP256r1MLKEM768&" + JMS_OPTION + "&" + once,
                // and in one that failover or discovery adds to the address, next to the requirement
                "+failover:($?" + REQUIRE + ")?nested.wireFormat.host=a%3BrequirePostQuantumKeyExchange=false&" + once,
                "+discovery:(static:($?" + REQUIRE + "))?discovered.wireFormat.host=a%26requirePostQuantumKeyExchange=false&" + once,
                "+discovery:(static:($))?nested." + REQUIRE + "&discovered.wireFormat.host=a%3FrequirePostQuantumKeyExchange=false&" + once}) {
            String uri = form.startsWith("+") ? form.substring(1) : form;
            if (connects(uri.replace("$", address(classical)), classical)) {
                violations.add(uri + " connects to a broker without post-quantum key exchange");
            }
            if (form.startsWith("+") && !connects(uri.replace("$", address(capable)), capable)) {
                violations.add(uri + " does not connect to a broker that has it");
            }
        }
        assertNoViolations();
    }

    /**
     * $0 is a broker without post-quantum key exchange and $1 one that has it. Without brackets an option is for the last
     * address only, and a discovery agent has no TLS options. The forms with a plus have to connect to the second broker.
     */
    @Test(timeout = 180000)
    public void aListOfAddressesHasTheRequirementEverywhereOrIsRefused() throws Exception {
        assumeHybridGroups();
        TransportConnector classical = startConnector(broker, sslContext, "ssl", "transport.enabledProtocols=TLSv1.2");
        TransportConnector capable = startConnector(broker, sslContext, "ssl", "");
        String once = "startupMaxReconnectAttempts=2&maxReconnectAttempts=2&initialReconnectDelay=10&randomize=false";
        for (String form : new String[] {"failover:$0,$1?" + REQUIRE, "failover:$0?" + REQUIRE + ",$1", "failover:$1?" + REQUIRE + ",$0", "+failover:$0?" + REQUIRE + ",$1?" + REQUIRE,
                "failover:$0,$1?nested." + REQUIRE, "failover://$0,$1?" + REQUIRE, "failover://$0,$1?nested." + REQUIRE, "+failover://$0?" + REQUIRE + ",$1?" + REQUIRE,
                "+failover://$1?" + REQUIRE, "+failover://$1?" + REQUIRE + "&" + JMS_OPTION, "failover://$0,$1?" + REQUIRE + "&" + JMS_OPTION,
                "failover:(failover:$0,$1?" + REQUIRE + ")?" + once, "+failover:(failover:$1?" + REQUIRE + ",$0?" + REQUIRE + ")?" + once,
                "failover:failover:$0,$1?" + REQUIRE, "failover:failover:($0),$1?" + REQUIRE, "failover:failover:($0),$1?nested." + REQUIRE,
                "discovery:static:$0,$1?" + REQUIRE, "discovery:(static:$0,$1?" + REQUIRE + ")?" + once, "discovery:(static:($0),$1?" + REQUIRE + ")?" + once,
                "discovery:(static:(failover:$0,$1?" + REQUIRE + "))?" + once, "discovery://static://$0,$1?" + REQUIRE, "fanout:(static:$0,$1?" + REQUIRE + ")?minAckCount=1",
                // the options of the agent itself
                "discovery:(static:($0)?" + REQUIRE + ")?" + once, "discovery:(static:($0,$1)?discovered." + REQUIRE + ")?" + once, "discovery:(masterslave:($0,$1)?nested." + REQUIRE + ")?" + once,
                "fanout:(static:($0)?" + REQUIRE + ")?minAckCount=1",
                // the bracket is in the wrong place, so it is an option of the second address that has no effect
                "failover:($0,$1?nested." + REQUIRE + ")", "discovery:(static:($0,$1?discovered." + REQUIRE + "))?" + once,
                // without a question mark
                "failover:($0)&nested." + REQUIRE, "failover:($0);nested." + REQUIRE, "failover:($0)#nested." + REQUIRE, "$0/" + REQUIRE, "$0#" + REQUIRE, "$0?soTimeout=0#" + REQUIRE,
                "discovery:(static:($0))/discovered." + REQUIRE}) {
            String uri = (form.startsWith("+") ? form.substring(1) : form).replace("$0", address(classical)).replace("$1", address(capable));
            checkConnected(form, firstConnected(uri, classical, capable), classical, form.startsWith("+") ? capable : null);
        }
        assertNoViolations();
    }

    /** What a client or a network connector adds to a discovered address is for every address in it. */
    @Test(timeout = 180000)
    public void aDiscoveredListGetsTheRequirementEverywhere() throws Exception {
        assumeHybridGroups();
        AtomicReference<String> answer = new AtomicReference<>();
        HttpServer registry = registry(answer);
        TransportConnector classical = startConnector(broker, sslContext, "ssl", "transport.enabledProtocols=TLSv1.2");
        TransportConnector capable = startConnector(broker, sslContext, "ssl", "");
        try {
            // the order is random, so the first broker is there more than once
            for (String list : new String[] {"failover:$0,$0,$0,$1", "failover://$0,$0,$0,$1", "failover:failover:$1,$0,$0,$0", "failover:$0,$0,$0,$1?" + REQUIRE, "failover:$0?soTimeout=0,$0,$1?soTimeout=0"}) {
                answer.set(list.replace("$0", address(classical)).replace("$1", address(capable)));
                for (String option : new String[] {REQUIRE, "namedGroups=X25519MLKEM768%2CSecP256r1MLKEM768"}) {
                    if (list.contains(REQUIRE) && !option.equals(REQUIRE)) {
                        continue;
                    }
                    for (String own : new String[] {"?discovered." + option, "?nested." + option, "?nested." + option + "&discovered.soTimeout=0"}) {
                        checkConnected(list + " with " + own, firstConnected(address(registry) + own, classical, capable), classical, capable);
                    }
                    String uri = "http://localhost:" + registry.getAddress().getPort() + "/registry?discovered." + option;
                    checkConnected(list + " of a network connector with " + option, firstBridged(uri, classical, capable), classical, capable);
                }
            }
            assertNoViolations();
        } finally {
            registry.stop(0);
        }
    }

    private void checkConnected(String name, TransportConnector connected, TransportConnector classical, TransportConnector expected) {
        if (connected == classical) {
            violations.add(name + " connects to a broker without post-quantum key exchange");
        } else if (connected != expected) {
            violations.add(name + (expected != null ? " does not connect to a broker that has it" : " is not refused"));
        }
    }

    /** the client for https has no such option and must not ignore it */
    @Test(timeout = 60000)
    public void aClientForHttpsRefusesTheRequirement() throws Exception {
        TransportConnector connector = startConnector(broker, sslContext, "https", "");
        String address = "https://localhost:" + connector.getConnectUri().getPort();
        for (String uri : new String[] {address + "?" + REQUIRE, "failover:(" + address + "?" + REQUIRE + ")", "failover:(" + address + ")?nested." + REQUIRE}) {
            if (connects(uri, connector)) {
                violations.add(uri);
            }
        }
        assertNoViolations();
    }

    private boolean connects(String uri, TransportConnector connector) throws Exception {
        return firstConnected(uri, connector) != null;
    }

    /** @return the one of these that a client with the URI connects to, or null */
    private TransportConnector firstConnected(String uri, TransportConnector... connectors) throws Exception {
        Thread client = new Thread(() -> {
            try (ActiveMQConnection connection = createConnection(uri)) {
                connection.start();
                Thread.sleep(60000);
            } catch (Exception expected) {
                // refused, or interrupted below
            }
        });
        client.setDaemon(true);
        client.start();
        Wait.waitFor(() -> !client.isAlive() || connected(connectors) != null, 3000, 20);
        TransportConnector connected = connected(connectors);
        client.interrupt();
        // one that was refused can go on, as a nested failover does not stop until it has connected
        client.join(1000);
        waitUntilUnused(connectors);
        return connected;
    }

    private static TransportConnector connected(TransportConnector... connectors) {
        return Arrays.stream(connectors).filter(KeyExchangeRuleTest::isConnected).findFirst().orElse(null);
    }

    private static void waitUntilUnused(TransportConnector... connectors) throws Exception {
        Wait.waitFor(() -> Arrays.stream(connectors).allMatch(connector -> connector.getConnections().isEmpty()), 5000, 20);
    }

    private static boolean isConnected(TransportConnector connector) {
        return connector.getConnections().stream().anyMatch(connection -> connection.getClientId() != null);
    }

    /** a broker can send its clients the addresses of others, as with updateClusterClients, or tell them to reconnect to one */
    @Test(timeout = 120000)
    public void anAddressSentByABrokerGetsTheRequirementToo() throws Exception {
        assumeHybridGroups();
        TransportConnector capable = startConnector(broker, sslContext, "ssl", "");
        for (String form : new String[] {"failover:($?" + REQUIRE + ")", "failover:($?" + REQUIRE + ")?maxReconnectDelay=50", "failover:($)?nested." + REQUIRE,
                "discovery:(static:($))?maxReconnectDelay=50&discovered." + REQUIRE,
                "failover:$?" + REQUIRE, "failover:(failover:($?" + REQUIRE + "))", "discovery:(static:($?" + REQUIRE + "))",
                // the answer of a discovery agent can be a failover URL
                "discovery:(static:(failover:($?" + REQUIRE + ")))", "discovery:(static:(failover:($)?nested." + REQUIRE + "))",
                "discovery:(static:($))?discovered." + REQUIRE, "discovery:(static:($))?nested." + REQUIRE}) {
            for (String sent : form.contains("maxReconnectDelay") ? List.of("reconnectTo with a list") : List.of("connectedBrokers", "reconnectTo")) {
                TransportConnector first = startConnector(broker, sslContext, "ssl", "");
                TransportConnector classical = startConnector(broker, sslContext, "ssl", "transport.enabledProtocols=TLSv1.2");
                ActiveMQConnection connection = createConnection(form.replace("$", address(first)));
                connection.start();
                ConnectionControl control = new ConnectionControl();
                if (sent.equals("connectedBrokers")) {
                    control.setConnectedBrokers(address(classical));
                } else {
                    // a nested failover does not stop until it has connected, so the list ends with a broker that it can use
                    control.setReconnectTo(sent.equals("reconnectTo") ? address(classical)
                            : "failover:" + (address(classical) + ",").repeat(3) + address(capable) + "?soTimeout=0");
                }
                connection.getTransport().narrow(FailoverTransport.class).handleConnectionControl(control);
                first.stop();
                if (Wait.waitFor(() -> isConnected(classical), 1500, 20)) {
                    violations.add(form + " goes with " + sent + " to a broker without post-quantum key exchange");
                }
                connection.getTransport().stop();
                classical.stop();
            }
        }
        assertNoViolations();
    }

    /**
     * A client that only knows a registry can be sent a whole failover URL. The addresses,
     * the failover options and the TLS options of the answer apply, together with the jms.
     * options and those for failover and discovery that the client has itself.
     */
    @Test(timeout = 300000)
    public void aDiscoveredFailoverUrlKeepsItsOptions() throws Exception {
        assumeHybridGroups();
        AtomicReference<String> answer = new AtomicReference<>();
        HttpServer registry = registry(answer);
        TransportConnector classical = startConnector(broker, sslContext, "ssl", "transport.enabledProtocols=TLSv1.2");
        try {
            for (String own : new String[] {"", "&nested.timeout=20000", "&discovered.timeout=20000", "&nested.timeout=20000&discovered.maxReconnectDelay=100"}) {
                for (String form : new String[] {"failover:($0,$1,$2)?randomize=false&initialReconnectDelay=20&nested." + REQUIRE,
                        "failover:($0?" + REQUIRE + ",$1?" + REQUIRE + ",$2?" + REQUIRE + ")?randomize=false&initialReconnectDelay=20",
                        "failover://($0,$1,$2)?randomize=false&initialReconnectDelay=20&nested.namedGroups=X25519MLKEM768"}) {
                    String name = own + " " + form;
                    TransportConnector first = startConnector(broker, sslContext, "ssl", "");
                    TransportConnector second = startConnector(broker, sslContext, "ssl", "");
                    answer.set(form.replace("$0", address(classical)).replace("$1", address(first)).replace("$2", address(second)));
                    try (ActiveMQConnection connection = createConnection(address(registry) + "?jms.useAsyncSend=true&jms.prefetchPolicy.queuePrefetch=7" + own)) {
                        connection.start();
                        assertTrue(name, connection.isUseAsyncSend());
                        assertEquals(name, 7, connection.getPrefetchPolicy().getQueuePrefetch());
                        assertTrue(name + " takes the first address that has it", Wait.waitFor(() -> isConnected(first), 10000, 20));
                        first.stop();
                        assertTrue(name + " goes on to the next address", Wait.waitFor(() -> isConnected(second), 10000, 20));
                        assertWorks(connection);
                        if (isConnected(classical)) {
                            violations.add(name + " connects to a broker without post-quantum key exchange");
                        }
                    }
                    second.stop();
                }
            }
            assertNoViolations();
        } finally {
            registry.stop(0);
        }
    }

    private static void assertWorks(ActiveMQConnection connection) throws Exception {
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        var queue = session.createTemporaryQueue();
        session.createProducer(queue).send(session.createTextMessage("text"));
        assertNotNull(session.createConsumer(queue).receive(5000));
    }

    /** What the answer of a registry asks for is done or refused, nothing is left out. */
    @Test(timeout = 180000)
    public void aDiscoveredUrlIsRefusedWithAnOptionThatDoesNotApply() throws Exception {
        assumeHybridGroups();
        AtomicReference<String> answer = new AtomicReference<>();
        HttpServer registry = registry(answer);
        TransportConnector connector = startConnector(broker, sslContext, "ssl", "");
        try {
            // the jms. options are for the connection, which exists before the answer
            for (String form : new String[] {"failover:($)?jms.useAsyncSend=true", "$?jms.useAsyncSend=true", "failover:($)?" + REQUIRE,
                    "failover:($)?nested." + REQUIRE + "&nested.requirePostQuantumKeyExchange=false", "$?" + REQUIRE + "&requirePostQuantumKeyExchange=false"}) {
                answer.set(form.replace("$", address(connector)));
                if (connects(address(registry) + "?startupMaxReconnectAttempts=2&maxReconnectAttempts=2", connector)) {
                    violations.add(form);
                }
            }
            assertNoViolations();
        } finally {
            registry.stop(0);
        }
    }

    /** answers every lookup of the http discovery agent with this text */
    private static HttpServer registry(AtomicReference<String> answer) throws IOException {
        HttpServer registry = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        registry.createContext("/", exchange -> {
            byte[] text = answer.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, text.length);
            exchange.getResponseBody().write(text);
            exchange.close();
        });
        registry.start();
        return registry;
    }

    private static String address(HttpServer registry) {
        return "discovery:(http://localhost:" + registry.getAddress().getPort() + "/registry)";
    }

    /**
     * Failover and discovery add options to an address. Those that it has itself stay as they are: with an
     * escaped character in the value, and without brackets, where all of them are for the address inside.
     */
    @Test(timeout = 180000)
    public void optionsAddedToAnAddressDoNotChangeItsOwn() throws Exception {
        assumeHybridGroups();
        TransportConnector classical = startConnector(broker, sslContext, "ssl", "transport.enabledProtocols=TLSv1.2");
        TransportConnector capable = startConnector(broker, sslContext, "ssl", "");
        String once = "startupMaxReconnectAttempts=1&maxReconnectAttempts=1&timeout=2000";
        for (String option : new String[] {REQUIRE, "namedGroups=X25519MLKEM768%2CSecP256r1MLKEM768"}) {
            for (String address : new String[] {"$?" + option, "failover:($)?nested." + option, "failover:$?" + option}) {
                // these get an option for failover, the others one for the address itself
                String added = address.contains("(") ? "timeout=20000" : "soTimeout=0";
                for (String uri : new String[] {"failover:(" + address + ")?nested." + added + "&" + once,
                        "discovery:(static:(" + address + "))?discovered." + added + "&" + once, "static:(" + address + ")?discovered." + added}) {
                    boolean network = uri.startsWith("static:");
                    String toClassical = uri.replace("$", address(classical));
                    if (network ? bridges(toClassical, classical) : connects(toClassical, classical)) {
                        violations.add(uri + " connects to a broker without post-quantum key exchange");
                    }
                    String toCapable = uri.replace("$", address(capable));
                    if (!(network ? bridges(toCapable, capable) : connects(toCapable, capable))) {
                        violations.add(uri + " does not connect to a broker that has it");
                    }
                }
            }
        }
        assertNoViolations();
    }

    @Test(timeout = 180000)
    public void aNetworkConnectorWithTheRequirementNeverConnectsWithoutIt() throws Exception {
        assumeHybridGroups();
        TransportConnector classical = startConnector(broker, sslContext, "ssl", "transport.enabledProtocols=TLSv1.2");
        TransportConnector capable = startConnector(broker, sslContext, "ssl", "");
        for (String form : new String[] {"+static:($?" + REQUIRE + ")", "+static://($?" + REQUIRE + ")", "+static:$?" + REQUIRE,
                "+static:($)?discovered." + REQUIRE, "static:($)?" + REQUIRE, "static:($)?nested." + REQUIRE,
                "static:($)?transport." + REQUIRE, "+masterslave:($?" + REQUIRE + ",$?" + REQUIRE + ")", "+masterslave:($,$)?discovered.nested." + REQUIRE,
                "static:($)?discovered." + REQUIRE + "&discovered.requirePostQuantumKeyExchange=false",
                "masterslave:($,$)?" + REQUIRE, "masterslave:($,$)?nested." + REQUIRE, "+static:(failover:($)?nested." + REQUIRE + ")",
                "+static:(failover:($)?nested." + REQUIRE + ")?discovered.timeout=20000"}) {
            String uri = form.startsWith("+") ? form.substring(1) : form;
            if (bridges(uri.replace("$", address(classical)), classical)) {
                violations.add(uri + " connects to a broker without post-quantum key exchange");
            }
            if (form.startsWith("+") && !bridges(uri.replace("$", address(capable)), capable)) {
                violations.add(uri + " does not connect to a broker that has it");
            }
        }
        assertNoViolations();
    }

    private boolean bridges(String uri, TransportConnector connector) throws Exception {
        return firstBridged(uri, connector) != null;
    }

    private TransportConnector firstBridged(String uri, TransportConnector... connectors) throws Exception {
        BrokerService local = new BrokerService();
        local.setBrokerName("local");
        local.setPersistent(false);
        local.setUseJmx(false);
        local.setSslContext(sslContext);
        try {
            local.addNetworkConnector(uri);
            local.start();
            Wait.waitFor(() -> connected(connectors) != null, 2000, 20);
            return connected(connectors);
        } catch (IllegalArgumentException refused) {
            return null;
        } finally {
            local.stop();
            local.waitUntilStopped();
            waitUntilUnused(connectors);
        }
    }

    /** @return whether the connector started */
    private boolean check(String transport, String options) throws Exception {
        TransportConnector connector = startConnector(broker, sslContext, transport, options);
        if (connector == null) {
            return false;
        }
        int port = connector.getConnectUri().getPort();
        checkRule(transport + "?" + options, options, served(transport, port, HYBRID, "TLSv1.3"),
                served(transport, port, "x25519", "TLSv1.3") || served(transport, port, null, "TLSv1.2"));
        connector.stop();
        return true;
    }

    private void checkRule(String name, String options, boolean postQuantum, boolean classical) {
        boolean classicalAllowed = options.contains(",x25519");
        if (classical && !classicalAllowed) {
            violations.add(name + " serves a classical client");
        } else if (!postQuantum && !(classical && classicalAllowed)) {
            violations.add(name + " starts and refuses every client");
        }
    }

    private void assertNoViolations() {
        assertTrue(violations.size() + " violations, such as " + violations.stream().limit(10).toList(), violations.isEmpty());
    }

    /** @return null when the connector does not start */
    private static TransportConnector startConnector(BrokerService broker, SslContext sslContext, String transport, String options) throws Exception {
        TransportConnector connector = connector(broker, sslContext, transport, options);
        try {
            connector.start();
            return connector;
        } catch (Exception refused) {
            return null;
        }
    }

    private static TransportConnector connector(BrokerService broker, SslContext sslContext, String transport, String options) throws Exception {
        TransportConnector connector = new TransportConnector();
        connector.setName("connector");
        connector.setUri(new URI(transport + "://localhost:0" + (options.isEmpty() ? "" : "?" + options)));
        connector.setSslContext(sslContext);
        connector.setBrokerService(broker);
        return connector;
    }

    private static String address(TransportConnector connector) throws Exception {
        return "ssl://localhost:" + connector.getConnectUri().getPort();
    }

    private ActiveMQConnection createConnection(String uri) throws Exception {
        ActiveMQSslConnectionFactory factory = new ActiveMQSslConnectionFactory(uri);
        factory.setKeyAndTrustManagers(null, sslContext.getTrustManagers(), null);
        return (ActiveMQConnection) factory.createConnection();
    }

    private static SSLContext clientContext() throws Exception {
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, new TrustManager[] {new DefaultTrustManager()}, null);
        return context;
    }

    private static boolean served(String transport, int port, String namedGroups, String protocol) throws Exception {
        return served(clientContext(), transport, port, namedGroups, protocol);
    }

    /** whether the broker answers a client that offers these groups and this protocol, and everything else that TLS has */
    private static boolean served(SSLContext context, String transport, int port, String namedGroups, String protocol) throws Exception {
        try (SSLSocket socket = (SSLSocket) context.getSocketFactory().createSocket("localhost", port)) {
            socket.setSoTimeout(5000);
            SSLParameters parameters = socket.getSSLParameters();
            parameters.setProtocols(new String[] {protocol});
            parameters.setCipherSuites(socket.getSupportedCipherSuites());
            if (namedGroups != null) {
                assertTrue(IntrospectionSupport.setProperty(parameters, "namedGroups", namedGroups));
            }
            socket.setSSLParameters(parameters);
            socket.startHandshake();
            byte[] hello = hello(transport);
            socket.getOutputStream().write(hello);
            socket.getOutputStream().flush();
            return socket.getInputStream().read() != -1;
        } catch (IOException refused) {
            return false;
        }
    }

    private static byte[] hello(String transport) {
        if (transport.startsWith("amqp")) {
            return new byte[] {'A', 'M', 'Q', 'P', 0, 1, 0, 0};
        }
        if (transport.startsWith("mqtt")) {
            return new byte[] {0x10, 14, 0, 4, 'M', 'Q', 'T', 'T', 4, 2, 0, 30, 0, 2, 'i', 'd'};
        }
        if (transport.startsWith("stomp") || transport.startsWith("auto")) {
            return "CONNECT\naccept-version:1.2\nhost:localhost\n\n\0".getBytes(StandardCharsets.US_ASCII);
        }
        // an OpenWire broker speaks first
        return transport.contains("ssl") ? new byte[0] : "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    }

    /** asks TLS itself, so the test does not rely on the answer of the code it tests */
    private static void assumeHybridGroups() throws Exception {
        assumeTrue("Java " + Runtime.version(), Runtime.version().feature() >= 20);
        String[] groups = (String[]) SSLParameters.class.getMethod("getNamedGroups").invoke(SSLContext.getDefault().getSupportedSSLParameters());
        assumeTrue("Java " + Runtime.version(), List.of(groups).contains("X25519MLKEM768"));
    }
}
