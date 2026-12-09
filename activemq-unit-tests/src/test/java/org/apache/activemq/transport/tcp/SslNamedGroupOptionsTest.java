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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.lang.management.ManagementFactory;
import java.net.ServerSocket;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.management.JMX;
import javax.management.ObjectName;

import jakarta.jms.JMSException;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.jmx.BrokerMBeanSupport;
import org.apache.activemq.broker.jmx.ConnectorViewMBean;
import org.apache.activemq.util.DefaultTestAppender;
import org.apache.activemq.util.Wait;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A connector with a key exchange setting the running JDK cannot honour must
 * refuse to start with a message saying what the JDK lacks, on the blocking and
 * the NIO ssl transports alike; on a JDK that can, it starts.
 */
@RunWith(Parameterized.class)
public class SslNamedGroupOptionsTest {

    private static final boolean NAMED_GROUPS = SslParameterSupportTest.NAMED_GROUPS;
    private static final boolean SIGNATURE_SCHEMES = SslParameterSupportTest.SIGNATURE_SCHEMES;
    private static final boolean HYBRID_GROUP = SslParameterSupportTest.HYBRID_GROUP;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[][] {{"ssl"}, {"nio+ssl"}});
    }

    @Parameterized.Parameter
    public String transport;

    private BrokerService broker;

    @Before
    public void setUp() {
        System.setProperty("javax.net.ssl.keyStore", SslTransportBrokerTest.SERVER_KEYSTORE);
        System.setProperty("javax.net.ssl.keyStorePassword", SslTransportBrokerTest.PASSWORD);
        System.setProperty("javax.net.ssl.keyStoreType", SslTransportBrokerTest.KEYSTORE_TYPE);
        System.setProperty("javax.net.ssl.trustStore", SslTransportBrokerTest.TRUST_KEYSTORE);
        System.setProperty("javax.net.ssl.trustStorePassword", SslTransportBrokerTest.PASSWORD);
        System.setProperty("javax.net.ssl.trustStoreType", SslTransportBrokerTest.KEYSTORE_TYPE);
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
    }

    @After
    public void tearDown() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
    }

    @Test
    public void requirePostQuantumKeyExchangeNeedsTheHybridGroup() throws Exception {
        String uri = transport + "://localhost:0?transport.requirePostQuantumKeyExchange=true";
        if (HYBRID_GROUP) {
            assertNotNull(broker.addConnector(uri));
            broker.start();
            assertTrue(broker.isStarted());
        } else {
            assertRefused(uri, "requirePostQuantumKeyExchange needs a JDK");
        }
    }

    @Test
    public void namedGroupsNeedTheJdkSetter() throws Exception {
        String uri = transport + "://localhost:0?transport.namedGroups=x25519,secp256r1";
        if (NAMED_GROUPS) {
            assertNotNull(broker.addConnector(uri));
            broker.start();
            assertTrue(broker.isStarted());
        } else {
            assertRefused(uri, "namedGroups needs a JDK");
        }
    }

    @Test
    public void namedGroupsOfOnlyPostQuantumGroupsNeedTheHybridGroup() throws Exception {
        String uri = transport + "://localhost:0?transport.namedGroups=X25519MLKEM768,SecP256r1MLKEM768";
        if (HYBRID_GROUP) {
            assertNotNull(broker.addConnector(uri));
            broker.start();
            assertTrue(broker.isStarted());
        } else {
            assertRefused(uri, "are all post-quantum groups");
        }
    }

    @Test(timeout = 60000)
    public void namedGroupsWithAClassicalFallbackWorkWithoutTheHybridGroup() throws Exception {
        assumeTrue(NAMED_GROUPS);
        TransportConnector connector = broker.addConnector(transport + "://localhost:0?transport.namedGroups=X25519MLKEM768,x25519");
        broker.start();

        connect(connector, "");
    }

    @Test
    public void jmxShowsTheConfiguredValues() throws Exception {
        broker.setUseJmx(true);
        broker.getManagementContext().setCreateConnector(false);
        TransportConnector plain = broker.addConnector(transport + "://localhost:0");
        TransportConnector configured = NAMED_GROUPS && SIGNATURE_SCHEMES
                ? broker.addConnector(transport + "://localhost:0?transport.namedGroups=x25519,%20secp256r1&transport.signatureSchemes=ed25519%20,rsa_pss_rsae_sha256")
                : null;
        TransportConnector postQuantum = HYBRID_GROUP
                ? broker.addConnector(transport + "://localhost:0?transport.requirePostQuantumKeyExchange=true")
                : null;
        broker.start();

        ConnectorViewMBean plainView = view(plain);
        assertNull(plainView.getNamedGroups());
        assertNull(plainView.getSignatureSchemes());
        assertFalse(plainView.isRequirePostQuantumKeyExchange());
        if (configured != null) {
            ConnectorViewMBean view = view(configured);
            assertArrayEquals(new String[] {"x25519", "secp256r1"}, view.getNamedGroups());
            assertArrayEquals(new String[] {"ed25519", "rsa_pss_rsae_sha256"}, view.getSignatureSchemes());
            assertFalse(view.isRequirePostQuantumKeyExchange());
        }
        if (postQuantum != null) {
            ConnectorViewMBean view = view(postQuantum);
            assertTrue(view.isRequirePostQuantumKeyExchange());
            assertNull("the switch, not an explicit list", view.getNamedGroups());
        }
    }

    @Test
    public void jmxShowsNothingForAConnectorThatIsNotSsl() throws Exception {
        broker.setUseJmx(true);
        broker.getManagementContext().setCreateConnector(false);
        String plainTransport = transport.replace("+ssl", "").replace("ssl", "tcp");
        TransportConnector plain = broker.addConnector(plainTransport
                + "://localhost:0?transport.requirePostQuantumKeyExchange=true&transport.namedGroups=x25519&transport.signatureSchemes=ed25519");
        broker.start();

        ConnectorViewMBean view = view(plain);
        assertFalse(view.isSsl());
        assertNull(view.getNamedGroups());
        assertNull(view.getSignatureSchemes());
        assertFalse(view.isRequirePostQuantumKeyExchange());
    }

    private ConnectorViewMBean view(TransportConnector connector) throws Exception {
        ObjectName name = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName().toString(), "clientConnectors", connector.getName());
        return JMX.newMBeanProxy(ManagementFactory.getPlatformMBeanServer(), name, ConnectorViewMBean.class);
    }

    @Test(timeout = 60000)
    public void clientRequiringPostQuantumKeyExchangeRefusesATls12Broker() throws Exception {
        assumeTrue(HYBRID_GROUP);
        TransportConnector tls12 = broker.addConnector(transport + "://localhost:0?transport.enabledProtocols=TLSv1.2");
        TransportConnector tls13 = broker.addConnector(transport + "://localhost:0");
        broker.start();

        connect(tls12, "");
        connect(tls13, "&requirePostQuantumKeyExchange=true");
        var thrown = assertThrows(JMSException.class, () -> connect(tls12, "&requirePostQuantumKeyExchange=true"));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains("TLS handshake with"));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains("The peer may not support TLSv1.3 or the TLS named groups"));
    }

    @Test(timeout = 60000)
    public void namedGroupsOfOnlyPostQuantumGroupsRefuseATls12Client() throws Exception {
        assumeTrue(HYBRID_GROUP);
        TransportConnector postQuantum = broker.addConnector(transport + "://localhost:0?transport.namedGroups=X25519MLKEM768");
        TransportConnector fallback = broker.addConnector(transport + "://localhost:0?transport.namedGroups=X25519MLKEM768,x25519");
        broker.start();

        connect(postQuantum, "");
        connect(fallback, "&socket.enabledProtocols=TLSv1.2");
        assertThrows(JMSException.class, () -> connect(postQuantum, "&socket.enabledProtocols=TLSv1.2"));
    }

    @Test
    public void namedGroupsOfOnlyPostQuantumGroupsNeedTls13() {
        assumeTrue(HYBRID_GROUP);
        assertRefused(transport + "://localhost:0?transport.namedGroups=X25519MLKEM768&transport.enabledProtocols=TLSv1.2",
                "are all post-quantum groups and need TLSv1.3");
    }

    @Test(timeout = 60000)
    public void namedGroupsKeepEveryEntryInsideAFailoverUri() throws Exception {
        assumeTrue(NAMED_GROUPS);
        TransportConnector connector = broker.addConnector(transport
                + "://localhost:0?transport.namedGroups=secp256r1&transport.enabledProtocols=TLSv1.3");
        broker.start();
        String server = "ssl://localhost:" + connector.getConnectUri().getPort() + "?socket.verifyHostName=false";
        String once = "startupMaxReconnectAttempts=1&maxReconnectAttempts=1";

        // the broker takes the second entry only, so the connection needs the whole list
        connect("failover:(" + server + "&namedGroups=x25519%2Csecp256r1)?" + once);
        connect("failover:(" + server + ")?nested.namedGroups=x25519,secp256r1&" + once);
        assertThrows(JMSException.class, () -> connect("failover:(" + server + "&namedGroups=x25519)?" + once));
    }

    @Test(timeout = 60000)
    public void namedGroupMismatchIsNamedOnBothSides() throws Exception {
        assumeTrue(NAMED_GROUPS);
        var refusals = new CopyOnWriteArrayList<String>();
        var logger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(TransportConnector.class);
        var appender = new DefaultTestAppender() {
            @Override
            public void append(LogEvent event) {
                String message = event.getMessage().getFormattedMessage();
                if (message.contains("refused the connection")) {
                    refusals.add(message);
                }
            }
        };
        appender.start();
        logger.addAppender(appender);
        try {
            TransportConnector connector = broker.addConnector(transport
                    + "://localhost:0?transport.namedGroups=secp256r1&transport.enabledProtocols=TLSv1.3");
            broker.start();

            var thrown = assertThrows(JMSException.class, () -> connect(connector, "&namedGroups=x25519"));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("TLS handshake with"));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("Received fatal alert"));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("may not support the TLS named groups [x25519] of this connection"));

            // a blocking ssl connector may report the closed connection first, so only nio+ssl is checked
            if (transport.contains("nio")) {
                assertTrue("broker logs the mismatch", Wait.waitFor(() -> !refusals.isEmpty(), 10000, 10));
                assertTrue(refusals.get(0), refusals.get(0).contains("the client offers none of the TLS named groups [secp256r1] of this connector"));
            }
        } finally {
            logger.removeAppender(appender);
        }
    }

    @Test(timeout = 60000)
    public void connectionRefusedForAnotherReasonIsNotBlamedOnTheNamedGroups() throws Exception {
        assumeTrue(NAMED_GROUPS);
        TransportConnector connector = broker.addConnector(transport + "://localhost:0?maximumConnections=1");
        broker.start();
        String uri = "ssl://localhost:" + connector.getConnectUri().getPort() + "?socket.verifyHostName=false&namedGroups=x25519";

        try (var first = new ActiveMQConnectionFactory(uri).createConnection()) {
            first.start();
            var thrown = assertThrows(JMSException.class, () -> connect(uri));
            assertFalse(thrown.getMessage(), thrown.getMessage().contains("named groups"));
        }
    }

    private void connect(TransportConnector connector, String options) throws Exception {
        connect("ssl://localhost:" + connector.getConnectUri().getPort() + "?socket.verifyHostName=false" + options);
    }

    private void connect(String uri) throws Exception {
        var factory = new ActiveMQConnectionFactory(uri);
        try (var connection = factory.createConnection()) {
            connection.start();
        }
    }

    @Test
    public void requireAndNamedGroupsTogetherAreRefused() {
        assertRefused(transport + "://localhost:0?transport.requirePostQuantumKeyExchange=true&transport.namedGroups=x25519", "cannot both be set");
    }

    @Test
    public void refusedConnectorReleasesItsPort() throws Exception {
        int port;
        try (var free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        String uri = transport + "://localhost:" + port;
        assertRefused(uri + "?transport.requirePostQuantumKeyExchange=true&transport.namedGroups=x25519", "cannot both be set");

        assertNotNull(broker.addConnector(uri));
        broker.start();
        assertTrue(broker.isStarted());
    }

    private void assertRefused(String uri, String expectedText) {
        Exception thrown = assertThrows(Exception.class, () -> broker.addConnector(uri));
        String messages = "";
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            messages += t.getMessage() + " | ";
        }
        assertTrue(messages, messages.contains(expectedText));
    }
}
