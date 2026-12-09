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
package org.apache.activemq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.ResourceAllocationException;
import jakarta.jms.Session;
import jakarta.jms.XAConnection;
import jakarta.jms.XASession;
import javax.transaction.xa.XAResource;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQXAConnectionFactory;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.transport.stomp.Stomp;
import org.apache.activemq.transport.stomp.StompConnection;
import org.apache.activemq.transport.stomp.StompFrame;
import org.apache.activemq.util.Wait;
import org.fusesource.mqtt.client.BlockingConnection;
import org.fusesource.mqtt.client.MQTT;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Exercises the per-connection and broker-wide open transaction limits across
 * the broker's wire protocols using real connectors and clients. A transaction
 * is opened for every begin and is not released until the matching commit,
 * rollback or disconnect, so a client that keeps opening transactions without
 * finishing them accumulates connection state without bound; the limits cap how
 * many a single connection, and the broker as a whole, may hold open at once.
 *
 * <p>OpenWire and STOMP both open transactions and so run the full set of
 * checks. MQTT has no transaction concept, so its only check is that it offers
 * no way to open one. AMQP is covered separately by
 * {@code AmqpTransactionLimitTest} in the activemq-amqp module (its client is
 * not reachable from here); the WebSocket and HTTP transports are covered by
 * {@code OpenTransactionLimitTransportTest} in the activemq-http module, which
 * is where those transports live.
 */
@RunWith(Parameterized.class)
public class OpenTransactionLimitTest {

    @Parameters(name = "{0}")
    public static Collection<Object[]> protocols() {
        return Arrays.asList(new Object[][] {
            {new OpenWireProtocol()},
            {new StompProtocol()},
            {new MqttProtocol()},
        });
    }

    private final Protocol protocol;
    private BrokerService broker;
    private final Map<String, Integer> ports = new HashMap<>();
    private final List<ProtocolClient> clients = new ArrayList<>();

    public OpenTransactionLimitTest(Protocol protocol) {
        this.protocol = protocol;
    }

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.addConnector("tcp://localhost:0");
        broker.addConnector("stomp://localhost:0");
        broker.addConnector("mqtt://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        for (TransportConnector connector : broker.getTransportConnectors()) {
            ports.put(connector.getConnectUri().getScheme(), connector.getConnectUri().getPort());
        }
    }

    @After
    public void tearDown() throws Exception {
        for (ProtocolClient client : clients) {
            try {
                client.close();
            } catch (Exception ignore) {
            }
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    private ProtocolClient newClient() throws Exception {
        ProtocolClient client = protocol.create("localhost", ports.get(protocol.scheme()));
        clients.add(client);
        client.connect();
        return client;
    }

    private void awaitOpenTransactionCount(int expected) throws Exception {
        assertTrue("expected open transaction count of " + expected + " but was "
                + broker.getCurrentOpenTransactionCount(),
                Wait.waitFor(() -> broker.getCurrentOpenTransactionCount() == expected, 10000));
    }

    private void assertNextBeginRefused(ProtocolClient client, int limit) throws Exception {
        if (client instanceof StompClient stompClient) {
            stompClient.assertLimitError(stompClient.sendBegin("refused", true));
        } else {
            assertThrows(ResourceAllocationException.class, client::begin);
        }
        assertEquals(limit, broker.getCurrentOpenTransactionCount());
    }

    @Test(timeout = 60000)
    public void testOpenTransactionLimitIsEnforcedPerConnection() throws Exception {
        broker.setMaxOpenTransactionsPerConnection(5);
        ProtocolClient client = newClient();

        if (!protocol.transactional()) {
            try {
                client.begin();
                fail(protocol + " is not expected to be able to open a transaction");
            } catch (UnsupportedOperationException expected) {
            }
            assertEquals(0, broker.getCurrentOpenTransactionCount());
            return;
        }

        for (int i = 0; i < 5; i++) {
            client.begin();
        }
        awaitOpenTransactionCount(5);

        assertNextBeginRefused(client, 5);
    }

    @Test(timeout = 60000)
    public void testDisabledByDefaultAllowsManyOpenTransactions() throws Exception {
        assumeTrue(protocol.transactional());
        assertEquals(0, broker.getMaxOpenTransactionsPerConnection());

        ProtocolClient client = newClient();
        for (int i = 0; i < 50; i++) {
            client.begin();
        }
        awaitOpenTransactionCount(50);
    }

    @Test(timeout = 60000)
    public void testCommitFreesPerConnectionHeadroom() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenTransactionsPerConnection(5);

        ProtocolClient client = newClient();
        Object first = null;
        for (int i = 0; i < 5; i++) {
            Object tx = client.begin();
            if (first == null) {
                first = tx;
            }
        }
        awaitOpenTransactionCount(5);

        // At the limit, finishing one transaction must make room for one more.
        client.commit(first);
        awaitOpenTransactionCount(4);

        client.begin();
        awaitOpenTransactionCount(5);

        assertNextBeginRefused(client, 5);
    }

    @Test(timeout = 60000)
    public void testBrokerWideLimitRejectsAcrossConnections() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenTransactions(6);

        ProtocolClient first = newClient();
        ProtocolClient second = newClient();
        for (int i = 0; i < 5; i++) {
            (i % 2 == 0 ? first : second).begin();
        }
        if (protocol instanceof StompProtocol) {
            first.begin();
            assertNextBeginRefused(second, 6);
            return;
        }

        CyclicBarrier lastSlot = new CyclicBarrier(2);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var a = executor.submit(() -> tryBegin(first, lastSlot));
            var b = executor.submit(() -> tryBegin(second, lastSlot));
            assertTrue(a.get(5, TimeUnit.SECONDS) ^ b.get(5, TimeUnit.SECONDS));
            assertEquals(6, broker.getCurrentOpenTransactionCount());
        } finally {
            executor.shutdownNow();
        }
    }

    private boolean tryBegin(ProtocolClient client, CyclicBarrier lastSlot) throws Exception {
        lastSlot.await(5, TimeUnit.SECONDS);
        try {
            client.begin();
            return true;
        } catch (ResourceAllocationException expected) {
            return false;
        }
    }

    @Test(timeout = 60000)
    public void testRejectedStompBeginCanReuseTransactionId() throws Exception {
        assumeTrue(protocol instanceof StompProtocol);
        broker.setMaxOpenTransactionsPerConnection(1);
        StompClient client = (StompClient) newClient();
        Object accepted = client.begin();
        client.assertLimitError(client.sendBegin("retry-with-receipt", true));
        client.assertLimitError(client.sendBegin("retry-without-receipt", false));
        client.commit(accepted);

        client.expectReceipt(client.sendBegin("retry-with-receipt", true));
        client.commit("retry-with-receipt");
        client.expectReceipt(client.sendBegin("retry-without-receipt", true));
        client.commit("retry-without-receipt");
        assertEquals(0, broker.getCurrentOpenTransactionCount());
    }

    @Test(timeout = 60000)
    public void testPreparedXaHoldsBrokerSlotAcrossDisconnect() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenTransactions(1);
        var factory = new ActiveMQXAConnectionFactory("tcp://localhost:" + ports.get("tcp"));
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(1);
        xid.setGlobalTransactionId(new byte[] {1});
        xid.setBranchQualifier(new byte[] {1});
        try (XAConnection connection = factory.createXAConnection()) {
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            resource.start(xid, XAResource.TMNOFLAGS);
            MessageProducer producer = session.createProducer(new ActiveMQQueue("OPEN.TX.LIMIT"));
            producer.send(session.createTextMessage("prepared"));
            resource.end(xid, XAResource.TMSUCCESS);
            assertEquals(XAResource.XA_OK, resource.prepare(xid));
        }
        assertTrue(Wait.waitFor(() -> broker.getTransportConnectors().get(0).getConnections().isEmpty(), 5000));
        ProtocolClient client = newClient();
        assertNextBeginRefused(client, 1);
        try (XAConnection connection = factory.createXAConnection()) {
            connection.createXASession().getXAResource().commit(xid, false);
        }
        assertEquals(0, broker.getCurrentOpenTransactionCount());
        client.begin();
    }

    @Test(timeout = 60000)
    public void testFailedCommitRetainsOpenTransactionSlot() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenTransactionsPerConnection(1);
        broker.setMaxOpenTransactions(1);
        OpenWireClient client = (OpenWireClient) newClient();
        LocalTransactionId xid = (LocalTransactionId) client.begin();
        TransportConnection connection = broker.getTransportConnectors().get(0).getConnections().get(0);
        connection.lookupConnectionState(xid.getConnectionId()).getContext().getTransactions().get(xid)
                .setRollbackOnly(new JMSException("test rollback-only"));
        assertThrows(JMSException.class, () -> client.commit(xid));
        assertNextBeginRefused(client, 1);

        client.connection.syncSendPacket(new TransactionInfo(xid.getConnectionId(), xid, TransactionInfo.ROLLBACK));
        assertEquals(0, broker.getCurrentOpenTransactionCount());
        client.begin();
    }

    @Test(timeout = 60000)
    public void testAbandonedConnectionReleasesOpenTransactions() throws Exception {
        assumeTrue(protocol.transactional());

        ProtocolClient client = newClient();
        for (int i = 0; i < 10; i++) {
            client.begin();
        }
        awaitOpenTransactionCount(10);

        // Drop the transport without a graceful shutdown, as happens when a
        // client is killed, its socket is reset, or the inactivity monitor
        // closes a dead connection. The broker reaps the connection
        // asynchronously, so wait for the count to settle.
        client.abandon();
        awaitOpenTransactionCount(0);
    }

    @Test(timeout = 60000)
    public void testRuntimeChangeTakesEffectForNewBegins() throws Exception {
        assumeTrue(protocol.transactional());

        ProtocolClient client = newClient();
        for (int i = 0; i < 3; i++) {
            client.begin();
        }
        awaitOpenTransactionCount(3);

        // Tighten the limit below the current count, as an administrator would
        // while testing a value interactively; already-open transactions stand
        // but no further transaction may be opened.
        broker.setMaxOpenTransactionsPerConnection(3);
        assertNextBeginRefused(client, 3);
    }

    // ----- Per-protocol client strategies -----------------------------------

    private interface Protocol {
        String scheme();
        boolean transactional();
        ProtocolClient create(String host, int port) throws Exception;
    }

    private interface ProtocolClient {
        void connect() throws Exception;
        /** Opens one transaction and returns a handle to it, or throws if the broker rejects it. */
        Object begin() throws Exception;
        void commit(Object tx) throws Exception;
        /** Drops the transport abruptly, without a graceful protocol shutdown. */
        void abandon() throws Exception;
        void close() throws Exception;
    }

    private static final class OpenWireProtocol implements Protocol {
        @Override public String scheme() { return "tcp"; }
        @Override public boolean transactional() { return true; }
        @Override public ProtocolClient create(String host, int port) {
            return new OpenWireClient(host, port);
        }
        @Override public String toString() { return "openwire"; }
    }

    private static final class OpenWireClient implements ProtocolClient {
        private final String uri;
        private ActiveMQConnection connection;
        private long nextTransactionId;

        OpenWireClient(String host, int port) {
            this.uri = "tcp://" + host + ":" + port;
        }

        @Override public void connect() throws Exception {
            connection = (ActiveMQConnection) new ActiveMQConnectionFactory(uri).createConnection();
            connection.start();
        }

        @Override public Object begin() throws Exception {
            ConnectionId connectionId = connection.getConnectionInfo().getConnectionId();
            LocalTransactionId xid = new LocalTransactionId(connectionId, ++nextTransactionId);
            connection.syncSendPacket(new TransactionInfo(connectionId, xid, TransactionInfo.BEGIN));
            return xid;
        }

        @Override public void commit(Object tx) throws Exception {
            connection.syncSendPacket(new TransactionInfo(connection.getConnectionInfo().getConnectionId(),
                    (LocalTransactionId) tx, TransactionInfo.COMMIT_ONE_PHASE));
        }

        @Override public void abandon() throws Exception {
            connection.getTransport().stop();
        }

        @Override public void close() throws Exception {
            if (connection != null) {
                connection.close();
            }
        }
    }

    private static final class StompProtocol implements Protocol {
        @Override public String scheme() { return "stomp"; }
        @Override public boolean transactional() { return true; }
        @Override public ProtocolClient create(String host, int port) {
            return new StompClient(host, port);
        }
        @Override public String toString() { return "stomp"; }
    }

    private static final class StompClient implements ProtocolClient {
        private final String host;
        private final int port;
        private final StompConnection stomp = new StompConnection();
        private int txCounter;

        StompClient(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override public void connect() throws Exception {
            stomp.open(host, port);
            stomp.connect("", "");
        }

        @Override public Object begin() throws Exception {
            String txId = "tx-" + (++txCounter);
            expectReceipt(sendBegin(txId, true));
            return txId;
        }

        private String sendBegin(String txId, boolean withReceipt) throws Exception {
            String receipt = withReceipt ? "r-" + txId : null;
            stomp.sendFrame("BEGIN\ntransaction:" + txId + "\n" + (withReceipt ? "receipt:" + receipt + "\n" : "") + "\n" + Stomp.NULL);
            return receipt;
        }

        private void assertLimitError(String receipt) throws Exception {
            StompFrame response = stomp.receive(5000);
            assertEquals(Stomp.Responses.ERROR, response.getAction());
            assertEquals(receipt, response.getHeaders().get(Stomp.Headers.Response.RECEIPT_ID));
            assertTrue(response.getHeaders().get(Stomp.Headers.Error.MESSAGE).contains("maximum number of open transactions"));
        }

        @Override public void commit(Object tx) throws Exception {
            String txId = (String) tx;
            String receipt = "c-" + txId;
            stomp.sendFrame("COMMIT\n" + "transaction:" + txId + "\n" + "receipt:" + receipt + "\n\n" + Stomp.NULL);
            expectReceipt(receipt);
        }

        private void expectReceipt(String receipt) throws Exception {
            StompFrame response = stomp.receive(5000);
            if (response == null || !Stomp.Responses.RECEIPT.equals(response.getAction())) {
                throw new IllegalStateException("Broker did not accept the frame: "
                        + (response == null ? "<no response>" : response.getAction() + " " + response.getBody()));
            }
            assertEquals(receipt, response.getHeaders().get(Stomp.Headers.Response.RECEIPT_ID));
        }

        @Override public void abandon() throws Exception {
            stomp.getStompSocket().close();
        }

        @Override public void close() throws Exception {
            try {
                stomp.disconnect();
            } finally {
                stomp.close();
            }
        }
    }

    private static final class MqttProtocol implements Protocol {
        @Override public String scheme() { return "mqtt"; }
        @Override public boolean transactional() { return false; }
        @Override public ProtocolClient create(String host, int port) {
            return new MqttClient(host, port);
        }
        @Override public String toString() { return "mqtt"; }
    }

    private static final class MqttClient implements ProtocolClient {
        private final String host;
        private final int port;
        private BlockingConnection connection;

        MqttClient(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override public void connect() throws Exception {
            MQTT mqtt = new MQTT();
            mqtt.setHost("tcp://" + host + ":" + port);
            connection = mqtt.blockingConnection();
            connection.connect();
        }

        @Override public Object begin() {
            throw new UnsupportedOperationException("MQTT has no transaction support");
        }

        @Override public void commit(Object tx) {
            throw new UnsupportedOperationException("MQTT has no transaction support");
        }

        @Override public void abandon() throws Exception {
            close();
        }

        @Override public void close() throws Exception {
            if (connection != null && connection.isConnected()) {
                connection.disconnect();
            }
        }
    }
}
