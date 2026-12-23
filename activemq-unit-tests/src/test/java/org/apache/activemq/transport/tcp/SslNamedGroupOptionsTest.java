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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

import java.lang.management.ManagementFactory;
import java.net.URI;
import java.util.Arrays;
import java.util.Collection;

import javax.management.JMX;
import javax.management.ObjectName;

import jakarta.jms.JMSException;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.jmx.BrokerMBeanSupport;
import org.apache.activemq.broker.jmx.ConnectionView;
import org.apache.activemq.broker.jmx.ConnectorViewMBean;
import org.apache.activemq.transport.failover.FailoverTransport;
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
            assertRefused(uri, NAMED_GROUPS ? "does not support" : "SSLParameters.setNamedGroups");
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
            assertRefused(uri, "SSLParameters.setNamedGroups");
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
            assertRefused(uri, NAMED_GROUPS ? "does not support" : "SSLParameters.setNamedGroups");
        }
    }

    @Test(timeout = 60000)
    public void namedGroupsWithAClassicalFallbackWorkWithoutTheHybridGroup() throws Exception {
        assumeTrue(NAMED_GROUPS);
        TransportConnector connector = broker.addConnector(transport + "://localhost:0?transport.namedGroups=X25519MLKEM768,x25519");
        broker.start();

        connect(connector, "");
    }

    @Test(timeout = 60000)
    public void clientRequiringPostQuantumKeyExchangeRefusesATls12Broker() throws Exception {
        assumeTrue(HYBRID_GROUP);
        TransportConnector tls12 = broker.addConnector(transport + "://localhost:0?transport.enabledProtocols=TLSv1.2");
        TransportConnector tls13 = broker.addConnector(transport + "://localhost:0");
        broker.start();

        connect(tls12, "");
        connect(tls13, "&requirePostQuantumKeyExchange=true");
        assertThrows(JMSException.class, () -> connect(tls12, "&requirePostQuantumKeyExchange=true"));
    }

    @Test(timeout = 60000)
    public void clientOnAJdkWithoutTheHybridGroupDoesNotConnect() throws Exception {
        assumeFalse(HYBRID_GROUP);
        TransportConnector connector = broker.addConnector(transport + "://localhost:0");
        broker.start();

        var thrown = assertThrows(JMSException.class, () -> connect(connector, "&requirePostQuantumKeyExchange=true"));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains(NAMED_GROUPS ? "does not support" : "SSLParameters.setNamedGroups"));
    }

    @Test(timeout = 60000)
    public void clientOptionOtherThanTrueOrFalseIsRefused() throws Exception {
        TransportConnector connector = broker.addConnector(transport + "://localhost:0");
        broker.start();

        connect(connector, "&requirePostQuantumKeyExchange=false");
        for (String option : new String[] {"requirePostQuantumKeyExchange=yes", "requirePostQuantumKeyExchange=true%20",
                "requirePostQuantumKeyExchange=", "requirePostQuantumKeyExchange", "namedGroups=", "namedGroups", "namedGroups=x25519,"}) {
            var thrown = assertThrows(option, JMSException.class, () -> connect(connector, "&" + option));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("Invalid connect parameters"));
        }
    }

    @Test(timeout = 60000)
    public void clientWithAMisspelledGroupIsRefused() throws Exception {
        assumeTrue(NAMED_GROUPS);
        TransportConnector connector = broker.addConnector(transport + "://localhost:0");
        broker.start();

        for (String groups : new String[] {"X25519MLKEM786", "X25519MLKEM786,x25519", "x25519,x25591"}) {
            var thrown = assertThrows(groups, JMSException.class, () -> connect(connector, "&namedGroups=" + groups));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("does not support"));
        }
    }

    @Test(timeout = 60000)
    public void clientWithACipherSuiteListWithoutTls13IsRefused() throws Exception {
        assumeTrue(HYBRID_GROUP);
        TransportConnector connector = broker.addConnector(transport + "://localhost:0");
        broker.start();

        String suites = "&socket.enabledCipherSuites=TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256";
        connect(connector, suites);
        var thrown = assertThrows(JMSException.class, () -> connect(connector, suites + "&requirePostQuantumKeyExchange=true"));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains("needs a cipher suite of TLSv1.3"));
        connect(connector, suites + ",TLS_AES_128_GCM_SHA256&requirePostQuantumKeyExchange=true");
    }

    /** jdk.tls.namedGroups is the default for connections that ask for nothing, not a list of what TLS can do */
    @Test(timeout = 120000)
    public void explicitGroupsDoNotDependOnTheDefaultsOfTheJvm() throws Exception {
        assumeTrue(HYBRID_GROUP);
        for (String option : new String[] {"requirePostQuantumKeyExchange=true", "namedGroups=X25519MLKEM768"}) {
            Process other = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-Djdk.tls.namedGroups=secp256r1",
                    "-cp", System.getProperty("java.class.path"), OtherJvm.class.getName(), transport, option)
                    .redirectErrorStream(true).start();
            String output = new String(other.getInputStream().readAllBytes());
            assertEquals(output, 0, other.waitFor());
            assertTrue(output, output.contains("connected with " + option));
        }
    }

    public static final class OtherJvm {
        public static void main(String[] args) throws Exception {
            var test = new SslNamedGroupOptionsTest();
            test.transport = args[0];
            test.setUp();
            try {
                TransportConnector connector = test.broker.addConnector(args[0] + "://localhost:0?transport." + args[1]);
                test.broker.start();
                test.connect(connector, "&" + args[1]);
                System.out.println("connected with " + args[1]);
            } finally {
                test.tearDown();
            }
            System.exit(0);
        }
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

    /** failover looks for the address that failed in its list and tries it last */
    @Test(timeout = 60000)
    public void anAddressWithTheOptionStaysAsItIsInAFailoverUri() throws Exception {
        assumeTrue(NAMED_GROUPS);
        TransportConnector connector = broker.addConnector(transport + "://localhost:0");
        broker.start();
        String server = "ssl://localhost:" + connector.getConnectUri().getPort() + "?socket.verifyHostName=false&namedGroups=x25519";

        for (String options : new String[] {"", "&nested.namedGroups=x25519"}) {
            var factory = new ActiveMQConnectionFactory("failover:(" + server + ")?maxReconnectAttempts=1" + options);
            try (var connection = (ActiveMQConnection) factory.createConnection()) {
                connection.start();
                assertEquals(new URI(server), connection.getTransport().narrow(FailoverTransport.class).getConnectedTransportURI());
            }
        }
    }

    @Test
    public void jmxShowsNothingForAConnectorWithoutTls() throws Exception {
        broker.setUseJmx(true);
        broker.getManagementContext().setCreateConnector(false);
        String plain = transport.equals("ssl") ? "tcp" : "nio";
        broker.addConnector(plain + "://localhost:0").setName("plain");
        broker.addConnector(transport + "://localhost:0").setName("tls");
        broker.start();

        for (String connector : new String[] {"plain", "tls"}) {
            ObjectName name = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName().toString(), "clientConnectors", connector);
            var view = JMX.newMBeanProxy(ManagementFactory.getPlatformMBeanServer(), name, ConnectorViewMBean.class);
            assertFalse(connector, view.isRequirePostQuantumKeyExchange());
            assertNull(connector, view.getNamedGroups());
        }

        try (var connection = new ActiveMQConnectionFactory("tcp://localhost:" + broker.getConnectorByName("plain").getConnectUri().getPort()).createConnection()) {
            connection.start();
            var connector = JMX.newMBeanProxy(ManagementFactory.getPlatformMBeanServer(),
                    BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName().toString(), "clientConnectors", "plain"), ConnectorViewMBean.class);
            assertNull(connector.getSslClientCertificateMode());
            assertNull(connector.getSslCertificateExpiry());
            assertTrue(connector.getSslConnectionCounts().isEmpty());
            var view = new ConnectionView(broker.getConnectorByName("plain").getConnections().get(0));
            assertFalse(view.isSsl());
            assertNull(view.getSslProtocol());
            assertNull(view.getSslCipherSuite());
            assertNull(view.getSslKeyExchange());
            assertNull(view.getSslRequestedServerName());
            assertFalse(view.isSslClientCertificate());
            assertNull(view.getSslClientSubject());
        }
    }

    private void connect(TransportConnector connector, String options) throws Exception {
        // a nio+ssl client has its options on the same transport class as an ssl one
        connect(transport + "://localhost:" + connector.getConnectUri().getPort() + "?socket.verifyHostName=false" + options);
    }

    private void connect(String uri) throws Exception {
        var factory = new ActiveMQConnectionFactory(uri);
        try (var connection = factory.createConnection()) {
            connection.start();
        }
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
