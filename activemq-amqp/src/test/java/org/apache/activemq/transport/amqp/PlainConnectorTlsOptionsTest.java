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

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.net.BindException;
import java.net.ServerSocket;
import java.net.URI;
import java.util.Arrays;
import java.util.Collection;

import jakarta.jms.JMSException;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.proxy.ProxyConnector;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A connector without TLS cannot apply the key exchange options, so it must not
 * start with them, whatever Java version runs it.
 */
@Category(ParallelTest.class)
@RunWith(Parameterized.class)
public class PlainConnectorTlsOptionsTest {

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[][] {
            {"tcp"}, {"nio"}, {"auto"}, {"auto+nio"}, {"amqp"}, {"amqp+nio"}, {"mqtt"}, {"mqtt+nio"}, {"stomp"}, {"stomp+nio"}, {"http"}, {"ws"},
        });
    }

    @Parameterized.Parameter
    public String transport;

    private BrokerService broker;

    @Before
    public void setUp() {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
    }

    @After
    public void tearDown() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
    }

    @Test(timeout = 60000)
    public void keyExchangeOptionsStopAConnectorWithoutTls() throws Exception {
        for (String option : new String[] {"requirePostQuantumKeyExchange=true", "requirePostQuantumKeyExchange=false", "namedGroups=x25519"}) {
            for (int attempt = 1; !isRefusedAndReleasesThePort(option); attempt++) {
                assertTrue(option + " keeps the port", attempt < 5);
            }
        }
    }

    /** @return false when the port was in use, as another process can take it at any time */
    private boolean isRefusedAndReleasesThePort(String option) throws Exception {
        int port;
        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        TransportConnector connector = new TransportConnector();
        connector.setUri(new URI(transport + "://localhost:" + port + "?transport." + option));
        connector.setBrokerService(broker);
        Exception thrown = assertThrows(Exception.class, connector::getServer);
        if (thrown.getMessage().contains("already in use")) {
            return false;
        }
        assertTrue(thrown.getMessage(), thrown.getMessage().contains("without TLS"));
        try {
            new ServerSocket(port).close();
            return true;
        } catch (BindException inUse) {
            return false;
        }
    }

    @Test(timeout = 60000)
    public void brokerDoesNotStartWithSuchAConnector() throws Exception {
        TransportConnector connector = new TransportConnector();
        connector.setUri(new URI(transport + "://localhost:0?transport.requirePostQuantumKeyExchange=true"));
        broker.addConnector(connector);

        assertThrows(Exception.class, broker::start);
    }

    /** a server that the application binds itself does not pass the checks of the broker */
    @Test(timeout = 60000)
    public void aServerBoundElsewhereIsRefusedWithTheOptions() throws Exception {
        for (String option : new String[] {"transport.requirePostQuantumKeyExchange=true", "transport.namedGroups=x25519", "requirePostQuantumKeyExchange=true"}) {
            TransportServer server = TransportFactory.bind(new URI(transport + "://localhost:0?" + option));
            try {
                for (ThrowingRunnable use : new ThrowingRunnable[] {() -> broker.addConnector(server), () -> new TransportConnector(server),
                        () -> new TransportConnector().setServer(server), () -> new ProxyConnector().setServer(server)}) {
                    var thrown = assertThrows(option, IllegalArgumentException.class, use);
                    assertTrue(thrown.getMessage(), thrown.getMessage().contains("bound"));
                }
            } finally {
                server.stop();
            }
        }
    }

    @Test(timeout = 60000)
    public void aServerBoundElsewhereIsAcceptedWithoutTheOptions() throws Exception {
        TransportServer server = TransportFactory.bind(new URI(transport + "://localhost:0?transport.soLinger=0"));
        broker.addConnector(server);
        broker.start();
        broker.waitUntilStarted();
        assertTrue(broker.isStarted());
    }

    @Test(timeout = 60000)
    public void clientWithoutTlsRefusesTheOptions() throws Exception {
        if (!transport.equals("tcp") && !transport.equals("nio") && !transport.equals("http")) {
            return;
        }
        TransportConnector connector = new TransportConnector();
        connector.setUri(new URI(transport + "://localhost:0"));
        broker.addConnector(connector);
        broker.start();
        broker.waitUntilStarted();
        String uri = broker.getTransportConnectors().get(0).getConnectUri().toString();

        for (String option : new String[] {"requirePostQuantumKeyExchange=true", "namedGroups=x25519"}) {
            assertThrows(JMSException.class, () -> new ActiveMQConnectionFactory(uri + "?" + option).createConnection().start());
        }
    }
}
