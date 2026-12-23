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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.management.JMX;
import javax.management.ObjectName;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedKeyManager;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.DefaultSslContext;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.jmx.BrokerMBeanSupport;
import org.apache.activemq.broker.jmx.ConnectionViewMBean;
import org.apache.activemq.broker.jmx.ConnectorViewMBean;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Compares the TLS attributes of the connector and connection MBeans with what
 * a client sees in its own handshake, for every SSL capable transport.
 */
@Category(ParallelTest.class)
@RunWith(Parameterized.class)
public class SslMBeanTest {

    private static final String KEYSTORE = "keystore";
    private static final String KEYSTORE_ALIAS = "activemq";
    private static final String SERVER_NAME = "broker.example.com";

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> transports() {
        List<Object[]> transports = new ArrayList<>(SslConnectorOptionsAndContextTest.transports());
        transports.add(new Object[] {"https"});
        transports.add(new Object[] {"wss"});
        return transports;
    }

    @Parameterized.Parameter
    public String transport;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder(new File("target"));

    private final List<Socket> clients = new ArrayList<>();
    private BrokerService broker;

    @Before
    public void setUp() {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setAdvisorySupport(false);
        broker.setUseJmx(true);
        broker.getManagementContext().setCreateConnector(false);
    }

    @After
    public void tearDown() throws Exception {
        for (Socket client : clients) {
            client.close();
        }
        broker.stop();
        broker.waitUntilStopped();
    }

    @Test(timeout = 60000)
    public void connectionShowsWhatWasNegotiated() throws Exception {
        assumeTrue("an http client has no TLS session of its own", !transport.equals("https"));
        start(connector("tls", "?transport.wantClientAuth=true", SslConnectorOptionsAndContextTest.sslContext(KEYSTORE)));
        X509Certificate certificate = SslConnectorOptionsAndContextTest.certificate(KEYSTORE, KEYSTORE_ALIAS);

        SSLSocket client = connect("tls", "TLSv1.3", SslConnectorOptionsAndContextTest.keyManagers(KEYSTORE));

        ConnectionViewMBean view = connection("tls");
        assertTrue("session is known", Wait.waitFor(() -> view.getSslProtocol() != null, 10000, 10));
        assertTrue(view.isSsl());
        assertEquals("TLSv1.3", view.getSslProtocol());
        assertEquals(client.getSession().getCipherSuite(), view.getSslCipherSuite());
        assertEquals(SERVER_NAME, view.getSslRequestedServerName());
        assertTrue(view.isSslClientCertificate());
        assertEquals(certificate.getSubjectX500Principal().getName(), view.getSslClientSubject());
        assertEquals(certificate.getIssuerX500Principal().getName(), view.getSslClientIssuer());
        assertEquals(certificate.getSerialNumber().toString(16), view.getSslClientSerialNumber());
        assertEquals(Long.valueOf(certificate.getNotAfter().getTime()), view.getSslClientCertificateExpiry());
    }

    @Test(timeout = 60000)
    public void connectionWithoutAClientCertificateSaysSo() throws Exception {
        assumeTrue("an http client has no TLS session of its own", !transport.equals("https"));
        start(connector("tls", "?transport.wantClientAuth=true", SslConnectorOptionsAndContextTest.sslContext(KEYSTORE)));

        SSLSocket client = connect("tls", "TLSv1.2", null);

        ConnectionViewMBean view = connection("tls");
        assertTrue("session is known", Wait.waitFor(() -> view.getSslProtocol() != null, 10000, 10));
        assertEquals("TLSv1.2", view.getSslProtocol());
        assertEquals(client.getSession().getCipherSuite(), view.getSslCipherSuite());
        assertEquals("TLSv1.2 has no post-quantum groups", "classical", view.getSslKeyExchange());
        assertFalse(view.isSslClientCertificate());
        assertNull(view.getSslClientSubject());
        assertNull(view.getSslClientIssuer());
        assertNull(view.getSslClientSerialNumber());
        assertNull(view.getSslClientCertificateExpiry());
    }

    @Test(timeout = 60000)
    public void keyExchangeIsNamedOnlyWhenTheConnectorLeavesNoChoice() throws Exception {
        assumeTrue("an http client has no TLS session of its own", !transport.equals("https"));
        assumeTrue("needs SSLParameters.setNamedGroups", Runtime.version().feature() > 17);
        SslContext context = SslConnectorOptionsAndContextTest.sslContext(KEYSTORE);
        boolean hybrid = Arrays.asList((String[]) SSLParameters.class.getMethod("getNamedGroups")
                .invoke(context.getSSLContext().getSupportedSSLParameters())).contains("X25519MLKEM768");
        List<TransportConnector> connectors = new ArrayList<>();
        connectors.add(connector("default", "", context));
        connectors.add(connector("classical", "?transport.namedGroups=x25519,secp256r1", context));
        if (hybrid) {
            connectors.add(connector("required", "?transport.requirePostQuantumKeyExchange=true", context));
            connectors.add(connector("listed", "?transport.namedGroups=X25519MLKEM768", context));
            connectors.add(connector("mixed", "?transport.namedGroups=X25519MLKEM768,x25519", context));
        }
        start(connectors.toArray(new TransportConnector[0]));

        assertEquals("unknown", keyExchange("default"));
        assertEquals("classical", keyExchange("classical"));
        if (hybrid) {
            assertEquals("post-quantum", keyExchange("required"));
            assertEquals("post-quantum", keyExchange("listed"));
            assertEquals("unknown", keyExchange("mixed"));
        }
    }

    private String keyExchange(String connector) throws Exception {
        connect(connector, "TLSv1.3", null);
        ConnectionViewMBean view = connection(connector);
        assertTrue("session is known", Wait.waitFor(() -> view.getSslProtocol() != null, 10000, 10));
        return view.getSslKeyExchange();
    }

    @Test(timeout = 60000)
    public void httpsConnectionIsTlsWithoutDetails() throws Exception {
        assumeTrue(transport.equals("https"));
        start(connector("tls", "", SslConnectorOptionsAndContextTest.sslContext(KEYSTORE)));

        connect("tls", "TLSv1.3", null);

        ConnectionViewMBean view = connection("tls");
        assertTrue(view.isSsl());
        assertNull(view.getSslProtocol());
        assertNull(view.getSslCipherSuite());
        assertNull(view.getSslKeyExchange());
        assertFalse(view.isSslClientCertificate());
        assertEquals(Map.of("unknown", 1), view("tls").getSslConnectionCounts());
    }

    @Test(timeout = 60000)
    public void connectorCountsConnectionsPerProtocol() throws Exception {
        assumeTrue("an http client has no TLS session of its own", !transport.equals("https"));
        start(connector("tls", "", SslConnectorOptionsAndContextTest.sslContext(KEYSTORE)));
        ConnectorViewMBean view = view("tls");
        assertEquals(Map.of(), view.getSslConnectionCounts());

        connect("tls", "TLSv1.2", null);
        connect("tls", "TLSv1.3", null);
        SSLSocket last = connect("tls", "TLSv1.3", null);
        assertCounts(view, Map.of("TLSv1.2", 1, "TLSv1.3", 2));

        // a WebSocket that never sent a STOMP frame stays until its connectAttemptTimeout
        if (!transport.equals("wss")) {
            last.close();
            assertCounts(view, Map.of("TLSv1.2", 1, "TLSv1.3", 1));
        }
    }

    private static void assertCounts(ConnectorViewMBean view, Map<String, Integer> expected) throws Exception {
        Wait.waitFor(() -> expected.equals(view.getSslConnectionCounts()), 15000, 20);
        assertEquals(expected, view.getSslConnectionCounts());
    }

    /** the attribute is compared with what a client is asked for in its handshake */
    @Test(timeout = 60000)
    public void clientCertificateModeIsWhatTheHandshakeDoes() throws Exception {
        SslContext context = SslConnectorOptionsAndContextTest.sslContext(KEYSTORE);
        Map<String, String> options = new HashMap<>(Map.of(
                "none", "",
                "need", "?transport.needClientAuth=true",
                "want", "?transport.wantClientAuth=true",
                "bareNeed", "?needClientAuth=true",
                "bareWant", "?wantClientAuth=true",
                "needOverridden", "?needClientAuth=true&transport.needClientAuth=false"));
        if (transport.contains("ssl") && !transport.contains("nio")) {
            // the others have no TLS socket that could take these
            options.put("socketNeed", "?transport.socket.needClientAuth=true");
            options.put("socketWant", "?transport.socket.wantClientAuth=true");
            options.put("socketOverridesNeed", "?needClientAuth=true&transport.socket.needClientAuth=false");
        }
        List<TransportConnector> connectors = new ArrayList<>();
        for (Map.Entry<String, String> option : options.entrySet()) {
            connectors.add(connector(option.getKey(), option.getValue(), context));
        }
        start(connectors.toArray(new TransportConnector[0]));

        for (String name : options.keySet()) {
            assertEquals(options.get(name), observedMode(name), view(name).getSslClientCertificateMode());
        }
        assertEquals("off", view("none").getSslClientCertificateMode());
        assertEquals("required", view("need").getSslClientCertificateMode());
        assertEquals("optional", view("want").getSslClientCertificateMode());
    }

    private String observedMode(String connector) throws Exception {
        NoCertificate noCertificate = new NoCertificate();
        try {
            handshake(connector, "TLSv1.2", new KeyManager[] {noCertificate});
        } catch (IOException refused) {
            return noCertificate.asked ? "required" : "refused for another reason: " + refused;
        }
        return noCertificate.asked ? "optional" : "off";
    }

    @Test(timeout = 60000)
    public void failedHandshakesAreCounted() throws Exception {
        start(connector("tls", "?transport.needClientAuth=true", SslConnectorOptionsAndContextTest.sslContext(KEYSTORE)));
        ConnectorViewMBean view = view("tls");
        assertEquals(0, view.getSslHandshakeFailureCount());

        for (int i = 1; i <= 2; i++) {
            assertThrows(IOException.class, () -> handshake("tls", "TLSv1.2", null));
            assertFailures(view, i);
        }
        connect("tls", "TLSv1.2", SslConnectorOptionsAndContextTest.keyManagers(KEYSTORE));
        // a port check connects and leaves without a word
        URI uri = broker.getConnectorByName("tls").getConnectUri();
        new Socket(uri.getHost(), uri.getPort()).close();
        Thread.sleep(500);
        assertFailures(view, 2);

        view.resetStatistics();
        assertFailures(view, 0);
    }

    private static void assertFailures(ConnectorViewMBean view, long expected) throws Exception {
        Wait.waitFor(() -> expected == view.getSslHandshakeFailureCount(), 10000, 20);
        assertEquals(expected, view.getSslHandshakeFailureCount());
    }

    @Test(timeout = 60000)
    public void certificateExpiryIsKnownBeforeTheFirstClient() throws Exception {
        broker.setSslContext(SslConnectorOptionsAndContextTest.sslContext(KEYSTORE));
        KeyStore twoKeys = twoKeys();
        KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(twoKeys, "password".toCharArray());
        start(connector("own", "", new DefaultSslContext(keyManagers.getKeyManagers(), null, null)), connector("broker", "", null));

        assertEquals(expiry(KEYSTORE, KEYSTORE_ALIAS), view("broker").getSslCertificateExpiry());
        Long earliest = ((X509Certificate) twoKeys.getCertificate("month")).getNotAfter().getTime();
        assertEquals(earliest, view("own").getSslCertificateExpiry());
        assertTrue("a different certificate", earliest < view("broker").getSslCertificateExpiry());
    }

    /** an RSA key with a certificate for a year and an EC key with one for a month */
    private KeyStore twoKeys() throws Exception {
        File file = new File(folder.getRoot(), "two.keystore");
        for (String[] key : new String[][] {{"year", "RSA", "365"}, {"month", "EC", "30"}}) {
            Process keytool = new ProcessBuilder(System.getProperty("java.home") + "/bin/keytool", "-genkeypair", "-alias", key[0], "-keyalg", key[1],
                    "-validity", key[2], "-dname", "CN=localhost", "-keystore", file.getPath(), "-storepass", "password", "-storetype", "PKCS12")
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            assertEquals(0, keytool.waitFor());
        }
        return KeyStore.getInstance(file, "password".toCharArray());
    }

    @Test(timeout = 60000)
    public void certificateExpiryComesFromAConnectionWhenTheContextDoesNotTell() throws Exception {
        assumeTrue("an http client has no TLS session of its own", !transport.equals("https"));
        SSLContext opaque = SslConnectorOptionsAndContextTest.sslContext(KEYSTORE).getSSLContext();
        start(connector("tls", "", new SslContext() {
            @Override
            public SSLContext getSSLContext() {
                return opaque;
            }
        }));
        ConnectorViewMBean view = view("tls");
        assertNull(view.getSslCertificateExpiry());

        connect("tls", "TLSv1.3", null);
        assertTrue(Wait.waitFor(() -> view.getSslCertificateExpiry() != null, 10000, 10));
        assertEquals(expiry(KEYSTORE, KEYSTORE_ALIAS), view.getSslCertificateExpiry());
    }

    @Test(timeout = 60000)
    public void certificateExpiryOfAJettyKeyStore() throws Exception {
        assumeTrue("only the Jetty connectors have a keyStore option", transport.equals("https") || transport.equals("wss"));
        String keyStore = new File(getClass().getClassLoader().getResource(KEYSTORE).toURI()).getPath();
        start(connector("tls", "?transport.keyStore=" + keyStore + "&transport.keyStorePassword=password&transport.keyStoreType=JKS", null));

        assertEquals(expiry(KEYSTORE, KEYSTORE_ALIAS), view("tls").getSslCertificateExpiry());
    }

    @Test(timeout = 60000)
    public void stoppedConnectorIsNotBoundByAnAttribute() throws Exception {
        start(connector("tls", "?transport.needClientAuth=true", SslConnectorOptionsAndContextTest.sslContext(KEYSTORE)));
        URI uri = broker.getConnectorByName("tls").getConnectUri();
        ConnectorViewMBean view = view("tls");
        view.stop();

        assertNull(view.getSslClientCertificateMode());
        assertNull(view.getSslCertificateExpiry());
        assertEquals(Map.of(), view.getSslConnectionCounts());
        view.getSslHandshakeFailureCount();
        assertThrows(IOException.class, () -> new Socket(uri.getHost(), uri.getPort()).close());
    }

    private static Long expiry(String keyStore, String alias) throws Exception {
        return SslConnectorOptionsAndContextTest.certificate(keyStore, alias).getNotAfter().getTime();
    }

    private TransportConnector connector(String name, String options, SslContext sslContext) throws Exception {
        TransportConnector connector = new TransportConnector();
        connector.setName(name);
        connector.setUri(new URI(transport + "://localhost:0" + options));
        connector.setSslContext(sslContext);
        return connector;
    }

    private void start(TransportConnector... connectors) throws Exception {
        for (TransportConnector connector : connectors) {
            broker.addConnector(connector);
        }
        broker.start();
        broker.waitUntilStarted();
    }

    private ConnectorViewMBean view(String connector) throws Exception {
        ObjectName name = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName().toString(), "clientConnectors", connector);
        return JMX.newMBeanProxy(ManagementFactory.getPlatformMBeanServer(), name, ConnectorViewMBean.class);
    }

    private ConnectionViewMBean connection(String connector) throws Exception {
        ObjectName query = new ObjectName(broker.getBrokerObjectName() + ",connector=clientConnectors,connectorName=" + connector
                + ",connectionViewType=remoteAddress,connectionName=*");
        assertTrue("connection is registered", Wait.waitFor(() -> !broker.getManagementContext().queryNames(query, null).isEmpty(), 10000, 10));
        Set<ObjectName> names = broker.getManagementContext().queryNames(query, null);
        assertEquals(names.toString(), 1, names.size());
        return JMX.newMBeanProxy(ManagementFactory.getPlatformMBeanServer(), names.iterator().next(), ConnectionViewMBean.class);
    }

    private SSLSocket handshake(String connector, String protocol, KeyManager[] keyManagers) throws Exception {
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers, new TrustManager[] {new DefaultTrustManager()}, null);
        URI uri = broker.getConnectorByName(connector).getConnectUri();
        SSLSocket socket = (SSLSocket) context.getSocketFactory().createSocket(uri.getHost(), uri.getPort());
        clients.add(socket);
        socket.setSoTimeout(10000);
        SSLParameters parameters = socket.getSSLParameters();
        parameters.setProtocols(new String[] {protocol});
        parameters.setServerNames(List.of(new SNIHostName(SERVER_NAME)));
        socket.setSSLParameters(parameters);
        socket.startHandshake();
        return socket;
    }

    /** a handshake and as much of the protocol as it takes for the broker to have a connection */
    private SSLSocket connect(String connector, String protocol, KeyManager[] keyManagers) throws Exception {
        SSLSocket socket = handshake(connector, protocol, keyManagers);
        if (transport.equals("wss")) {
            send(socket, "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                    + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: stomp\r\n\r\n");
            assertTrue(readHead(socket), readHead.startsWith("HTTP/1.1 101"));
        } else if (transport.equals("https")) {
            send(socket, "HEAD / HTTP/1.1\r\nHost: localhost\r\nclientID: " + connector + "\r\n\r\n");
            assertTrue(readHead(socket), readHead.startsWith("HTTP/1.1 200"));
        } else if (transport.startsWith("auto")) {
            send(socket, "CONNECT\naccept-version:1.2\nhost:localhost\n\n\0");
        }
        return socket;
    }

    private String readHead;

    private String readHead(Socket socket) throws IOException {
        StringBuilder head = new StringBuilder();
        InputStream in = socket.getInputStream();
        for (int c = in.read(); c != -1; c = in.read()) {
            head.append((char) c);
            if (head.toString().endsWith("\r\n\r\n")) {
                break;
            }
        }
        readHead = head.toString();
        return readHead;
    }

    private static void send(Socket socket, String text) throws IOException {
        socket.getOutputStream().write(text.getBytes(StandardCharsets.US_ASCII));
        socket.getOutputStream().flush();
    }

    /** answers a request for a certificate with none and remembers that there was one */
    private static final class NoCertificate extends X509ExtendedKeyManager {
        private volatile boolean asked;

        @Override
        public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket) {
            asked = true;
            return null;
        }

        @Override
        public String[] getClientAliases(String keyType, Principal[] issuers) {
            return null;
        }

        @Override
        public String[] getServerAliases(String keyType, Principal[] issuers) {
            return null;
        }

        @Override
        public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket) {
            return null;
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias) {
            return null;
        }

        @Override
        public PrivateKey getPrivateKey(String alias) {
            return null;
        }
    }
}
