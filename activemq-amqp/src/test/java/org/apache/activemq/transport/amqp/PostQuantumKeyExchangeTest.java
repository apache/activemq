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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import javax.management.JMX;
import javax.management.ObjectName;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.jmx.BrokerMBeanSupport;
import org.apache.activemq.broker.jmx.ConnectorViewMBean;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.util.IntrospectionSupport;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Binds every SSL capable transport with the key exchange options and probes it
 * with raw handshakes whose client side offers chosen groups. Skipped on a JDK
 * whose TLS does not offer the hybrid post-quantum groups.
 */
@Category(ParallelTest.class)
@RunWith(Parameterized.class)
public class PostQuantumKeyExchangeTest {

    private static final String REQUIRED = "?transport.requirePostQuantumKeyExchange=true";
    private static final String X25519_HYBRID = "X25519MLKEM768";
    private static final String P256_HYBRID = "SecP256r1MLKEM768";
    private static final String CLASSICAL = "x25519,secp256r1";
    private static final String TLS12_SUITE = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256";

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> transports() {
        List<Object[]> transports = new ArrayList<>(SslConnectorOptionsAndContextTest.transports());
        transports.add(new Object[] {"https"});
        transports.add(new Object[] {"wss"});
        return transports;
    }

    @Parameterized.Parameter
    public String transport;

    private BrokerService broker;

    /** asks the JDK directly, so the test does not rely on the answer of the code it tests */
    @BeforeClass
    public static void needsTheHybridGroups() throws Exception {
        try {
            String[] offered = (String[]) SSLParameters.class.getMethod("getNamedGroups").invoke(SSLContext.getDefault().getSupportedSSLParameters());
            assumeTrue(Arrays.asList(offered).contains(X25519_HYBRID));
        } catch (NoSuchMethodException e) {
            assumeTrue("Java " + Runtime.version(), false);
        }
    }

    @Before
    public void setUp() {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
    }

    @After
    public void tearDown() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
    }

    @Test(timeout = 60000)
    public void requiredPostQuantumKeyExchangeRefusesClassicalClients() throws Exception {
        TransportConnector connector = start(REQUIRED + "&transport.enabledProtocols=TLSv1.2,TLSv1.3");

        assertEquals("TLSv1.3", handshake(connector, null, null));
        assertEquals("TLSv1.3", handshake(connector, X25519_HYBRID, null));
        assertThrows(IOException.class, () -> handshake(connector, CLASSICAL, null));
        assertThrows(IOException.class, () -> handshake(connector, null, "TLSv1.2"));
    }

    @Test(timeout = 60000)
    public void namedGroupsOfOnlyHybridGroupsRefuseClassicalClients() throws Exception {
        TransportConnector connector = start("?transport.namedGroups=" + P256_HYBRID);

        assertEquals("TLSv1.3", handshake(connector, P256_HYBRID, null));
        assertThrows(IOException.class, () -> handshake(connector, X25519_HYBRID, null));
        assertThrows(IOException.class, () -> handshake(connector, CLASSICAL, null));
        assertThrows(IOException.class, () -> handshake(connector, null, "TLSv1.2"));
    }

    @Test(timeout = 60000)
    public void namedGroupsWithAClassicalGroupKeepTls12() throws Exception {
        TransportConnector connector = start("?transport.namedGroups=" + X25519_HYBRID + ",%20x25519");

        assertEquals("TLSv1.2", handshake(connector, null, "TLSv1.2"));
        assertEquals("TLSv1.3", handshake(connector, X25519_HYBRID, null));
        assertEquals("TLSv1.3", handshake(connector, "x25519", null));
        assertThrows(IOException.class, () -> handshake(connector, "secp256r1", null));
    }

    @Test(timeout = 60000)
    public void defaultConnectorStillAcceptsClassicalClients() throws Exception {
        TransportConnector connector = start("");

        assertEquals("TLSv1.3", handshake(connector, CLASSICAL, null));
        assertEquals("TLSv1.2", handshake(connector, null, "TLSv1.2"));
    }

    @Test(timeout = 60000)
    public void jmxShowsTheSettings() throws Exception {
        broker.setUseJmx(true);
        broker.getManagementContext().setCreateConnector(false);
        SslContext sslContext = SslConnectorOptionsAndContextTest.sslContext("keystore");
        addConnector(REQUIRED, sslContext).setName("required");
        addConnector("?transport.namedGroups=" + X25519_HYBRID + ",%20x25519", sslContext).setName("groups");
        addConnector("", sslContext).setName("default");
        broker.start();
        broker.waitUntilStarted();

        assertTrue(view("required").isRequirePostQuantumKeyExchange());
        assertNull(view("required").getNamedGroups());
        assertFalse(view("groups").isRequirePostQuantumKeyExchange());
        assertArrayEquals(new String[] {X25519_HYBRID, "x25519"}, view("groups").getNamedGroups());
        assertFalse(view("default").isRequirePostQuantumKeyExchange());
        assertNull(view("default").getNamedGroups());
    }

    private ConnectorViewMBean view(String connector) throws Exception {
        ObjectName name = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName().toString(), "clientConnectors", connector);
        return JMX.newMBeanProxy(ManagementFactory.getPlatformMBeanServer(), name, ConnectorViewMBean.class);
    }

    @Test(timeout = 60000)
    public void enabledProtocolsWithoutTls13StopTheConnector() throws Exception {
        assumeTrue("the Jetty connectors have no enabledProtocols option", transport.contains("ssl"));
        assertStartFails("needs TLSv1.3", REQUIRED + "&transport.enabledProtocols=TLSv1.2", SslConnectorOptionsAndContextTest.sslContext("keystore"));
    }

    @Test(timeout = 60000)
    public void anOptionWithoutTheTransportPrefixStopsTheConnector() throws Exception {
        assertStartFails("transport.requirePostQuantumKeyExchange", "?requirePostQuantumKeyExchange=true",
                SslConnectorOptionsAndContextTest.sslContext("keystore"));
    }

    @Test(timeout = 60000)
    public void namedGroupsWithoutTheTransportPrefixStopTheConnector() throws Exception {
        assertStartFails("transport.namedGroups", "?namedGroups=" + X25519_HYBRID, SslConnectorOptionsAndContextTest.sslContext("keystore"));
    }

    @Test(timeout = 60000)
    public void aValueOtherThanTrueOrFalseStopsTheConnector() throws Exception {
        assertStartFails("true or false", "?transport.requirePostQuantumKeyExchange=yes", SslConnectorOptionsAndContextTest.sslContext("keystore"));
    }

    @Test(timeout = 60000)
    public void aValueWithATrailingSpaceStopsTheConnector() throws Exception {
        assertStartFails("true or false", REQUIRED + "%20", SslConnectorOptionsAndContextTest.sslContext("keystore"));
    }

    @Test(timeout = 60000)
    public void aMissingValueStopsTheConnector() throws Exception {
        for (String options : new String[] {"?transport.requirePostQuantumKeyExchange", "?transport.requirePostQuantumKeyExchange=",
                "?transport.namedGroups", "?transport.namedGroups=", "?transport.namedGroups=%20", "?transport.namedGroups=" + X25519_HYBRID + ","}) {
            assertStartFails("has no value", options, SslConnectorOptionsAndContextTest.sslContext("keystore"));
            tearDown();
            setUp();
        }
    }

    @Test(timeout = 60000)
    public void aMisspelledGroupStopsTheConnector() throws Exception {
        for (String groups : new String[] {"X25519MLKEM786", "X25519MLKEM786,x25519", X25519_HYBRID + ",x25591"}) {
            assertStartFails("does not support", "?transport.namedGroups=" + groups, SslConnectorOptionsAndContextTest.sslContext("keystore"));
            tearDown();
            setUp();
        }
    }

    @Test(timeout = 60000)
    public void falseLeavesTheConnectorAtTheDefault() throws Exception {
        TransportConnector connector = start("?transport.requirePostQuantumKeyExchange=false");

        assertEquals("TLSv1.2", handshake(connector, null, "TLSv1.2"));
    }

    @Test(timeout = 60000)
    public void aCipherSuiteListWithoutTls13StopsTheConnector() throws Exception {
        assumeTrue("the Jetty connectors have no enabledCipherSuites option", transport.contains("ssl"));
        for (String option : new String[] {"requirePostQuantumKeyExchange=true", "namedGroups=" + X25519_HYBRID}) {
            assertStartFails("needs a cipher suite of TLSv1.3", "?transport." + option + "&transport.enabledCipherSuites=" + TLS12_SUITE,
                    SslConnectorOptionsAndContextTest.sslContext("keystore"));
            tearDown();
            setUp();
        }
        // one suite of TLSv1.3 is enough, and a classical group may use the others
        TransportConnector connector = start(REQUIRED + "&transport.enabledCipherSuites=" + TLS12_SUITE + ",TLS_AES_128_GCM_SHA256");
        assertEquals("TLSv1.3", handshake(connector, X25519_HYBRID, null));
        tearDown();
        setUp();
        connector = start("?transport.namedGroups=" + X25519_HYBRID + ",x25519&transport.enabledCipherSuites=" + TLS12_SUITE);
        assertEquals("TLSv1.2", handshake(connector, null, "TLSv1.2"));
    }

    /** only for the TLS implementation of Java itself it is known that the groups are enforced */
    @Test(timeout = 60000)
    public void anotherTlsImplementationStopsTheConnector() throws Exception {
        SSLContext context = new OtherImplementation(SslConnectorOptionsAndContextTest.sslContext("keystore").getSSLContext());
        SslContext other = new SslContext() {
            @Override
            public SSLContext getSSLContext() {
                return context;
            }
        };
        for (String option : new String[] {"requirePostQuantumKeyExchange=true", "namedGroups=" + X25519_HYBRID + ",x25519"}) {
            assertStartFails("TLS implementation", "?transport." + option, other);
            tearDown();
            setUp();
        }
    }

    /** a connector without an SslContext uses the default one of the JVM, which an application can replace */
    @Test(timeout = 60000)
    public void theDefaultContextOfTheJvmIsTheOneChecked() throws Exception {
        assumeTrue("the others do not use an engine of the default context", transport.contains("nio"));
        SSLContext before = SSLContext.getDefault();
        SSLContext.setDefault(new Tls12Engines(SslConnectorOptionsAndContextTest.sslContext("keystore").getSSLContext()));
        try {
            assertStartFails("needs TLSv1.3", REQUIRED, null);
        } finally {
            SSLContext.setDefault(before);
        }
    }

    /** a Jetty connector with its own key store does not depend on the default context of the JVM */
    @Test(timeout = 60000)
    public void aJettyKeyStoreIsCheckedWithItsOwnEngine() throws Exception {
        assumeTrue(!transport.contains("ssl"));
        String keyStore = new File(getClass().getClassLoader().getResource("keystore").toURI()).getPath();
        SSLContext before = SSLContext.getDefault();
        SSLContext.setDefault(new Tls12Engines(SslConnectorOptionsAndContextTest.sslContext("keystore").getSSLContext()));
        try {
            TransportConnector connector = addConnector(REQUIRED + "&transport.keyStore=" + keyStore
                    + "&transport.keyStorePassword=password&transport.keyStoreType=JKS", null);
            broker.start();
            assertEquals("TLSv1.3", handshake(connector, X25519_HYBRID, null));
            assertThrows(IOException.class, () -> handshake(connector, CLASSICAL, null));
        } finally {
            SSLContext.setDefault(before);
        }
    }

    @Test(timeout = 60000)
    public void aServerBoundElsewhereIsRefusedWithTheOptions() throws Exception {
        for (String option : new String[] {"transport.requirePostQuantumKeyExchange=true", "transport.namedGroups=x25519", "requirePostQuantumKeyExchange=true"}) {
            TransportServer server = TransportFactory.bind(new URI(transport + "://localhost:0?" + option));
            try {
                var thrown = assertThrows(option, IllegalArgumentException.class, () -> broker.addConnector(server));
                assertTrue(thrown.getMessage(), thrown.getMessage().contains("bound"));
            } finally {
                server.stop();
            }
        }
    }

    /** as on a JVM run with -Djdk.tls.server.protocols=TLSv1.2 */
    @Test(timeout = 60000)
    public void enginesWithoutTls13StopTheConnector() throws Exception {
        assumeTrue("the others do not handshake with an engine", transport.contains("nio") || !transport.contains("ssl"));
        SSLContext context = new Tls12Engines(SslConnectorOptionsAndContextTest.sslContext("keystore").getSSLContext());
        assertStartFails("needs TLSv1.3", REQUIRED, new SslContext() {
            @Override
            public SSLContext getSSLContext() {
                return context;
            }
        });
    }

    private void assertStartFails(String expectedText, String options, SslContext sslContext) throws Exception {
        addConnector(options, sslContext);
        Exception thrown = assertThrows(Exception.class, () -> broker.start());
        StringBuilder messages = new StringBuilder();
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            messages.append(t.getMessage()).append(" | ");
        }
        assertTrue(messages.toString(), messages.toString().contains(expectedText));
    }

    private TransportConnector start(String options) throws Exception {
        TransportConnector connector = addConnector(options, SslConnectorOptionsAndContextTest.sslContext("keystore"));
        broker.start();
        broker.waitUntilStarted();
        return connector;
    }

    private TransportConnector addConnector(String options, SslContext sslContext) throws Exception {
        TransportConnector connector = new TransportConnector();
        connector.setUri(new URI(transport + "://localhost:0" + options));
        connector.setSslContext(sslContext);
        return broker.addConnector(connector);
    }

    /** @return the negotiated protocol, null arguments leave the client at the JDK default */
    private static String handshake(TransportConnector connector, String clientNamedGroups, String clientProtocol) throws Exception {
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, new TrustManager[] {new DefaultTrustManager()}, null);
        URI uri = connector.getConnectUri();
        try (SSLSocket socket = (SSLSocket) context.getSocketFactory().createSocket(uri.getHost(), uri.getPort())) {
            socket.setSoTimeout(10000);
            SSLParameters parameters = socket.getSSLParameters();
            if (clientProtocol != null) {
                parameters.setProtocols(new String[] {clientProtocol});
            }
            if (clientNamedGroups != null) {
                assertTrue(IntrospectionSupport.setProperty(parameters, "namedGroups", clientNamedGroups));
            }
            socket.setSSLParameters(parameters);
            socket.startHandshake();
            return socket.getSession().getProtocol();
        }
    }

    /** hands out engines and server sockets that are not those of Java, as another provider does */
    private static final class OtherImplementation extends SSLContext {
        OtherImplementation(SSLContext delegate) {
            super(new SSLContextSpi() {
                @Override protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom random) { }
                @Override protected SSLSocketFactory engineGetSocketFactory() { return delegate.getSocketFactory(); }
                @Override protected SSLEngine engineCreateSSLEngine(String host, int port) { return engineCreateSSLEngine(); }
                @Override protected SSLSessionContext engineGetServerSessionContext() { return delegate.getServerSessionContext(); }
                @Override protected SSLSessionContext engineGetClientSessionContext() { return delegate.getClientSessionContext(); }
                @Override protected SSLParameters engineGetDefaultSSLParameters() { return delegate.getDefaultSSLParameters(); }
                @Override protected SSLParameters engineGetSupportedSSLParameters() { return delegate.getSupportedSSLParameters(); }

                @Override
                protected SSLEngine engineCreateSSLEngine() {
                    return mock(SSLEngine.class, delegatesTo(delegate.createSSLEngine()));
                }

                @Override
                protected SSLServerSocketFactory engineGetServerSocketFactory() {
                    SSLServerSocketFactory factory = delegate.getServerSocketFactory();
                    return mock(SSLServerSocketFactory.class, invocation -> {
                        Object result = invocation.getMethod().invoke(factory, invocation.getArguments());
                        return result instanceof SSLServerSocket ? mock(SSLServerSocket.class, delegatesTo(result)) : result;
                    });
                }
            }, delegate.getProvider(), delegate.getProtocol());
        }
    }

    private static final class Tls12Engines extends SSLContext {
        Tls12Engines(SSLContext delegate) {
            super(new SSLContextSpi() {
                @Override protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom random) { }
                @Override protected SSLSocketFactory engineGetSocketFactory() { return delegate.getSocketFactory(); }
                @Override protected SSLServerSocketFactory engineGetServerSocketFactory() { return delegate.getServerSocketFactory(); }
                @Override protected SSLEngine engineCreateSSLEngine(String host, int port) { return engineCreateSSLEngine(); }
                @Override protected SSLSessionContext engineGetServerSessionContext() { return delegate.getServerSessionContext(); }
                @Override protected SSLSessionContext engineGetClientSessionContext() { return delegate.getClientSessionContext(); }
                @Override protected SSLParameters engineGetDefaultSSLParameters() { return engineCreateSSLEngine().getSSLParameters(); }

                @Override
                protected SSLEngine engineCreateSSLEngine() {
                    SSLEngine engine = delegate.createSSLEngine();
                    engine.setEnabledProtocols(new String[] {"TLSv1.2"});
                    return engine;
                }
            }, delegate.getProvider(), delegate.getProtocol());
        }
    }
}
