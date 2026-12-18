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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import javax.jms.JMSException;
import javax.jms.MessageProducer;
import javax.jms.ResourceAllocationException;
import javax.jms.Session;
import javax.jms.XAConnection;
import javax.jms.XASession;
import javax.management.ObjectName;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQXAConnectionFactory;
import org.apache.activemq.broker.jmx.ConnectorViewMBean;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.TransactionId;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.transaction.Synchronization;
import org.apache.activemq.transaction.Transaction;
import org.apache.activemq.transport.stomp.Stomp;
import org.apache.activemq.transport.stomp.StompConnection;
import org.apache.activemq.transport.stomp.StompFrame;
import org.apache.activemq.util.DefaultTestAppender;
import org.apache.activemq.util.Wait;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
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

    /** The broker refuses every send to this queue. */
    private static final String FAILING_QUEUE = "open.tx.limit.failing.send";

    private final Protocol protocol;
    private final AtomicReference<Transaction> lastBegun = new AtomicReference<>();
    private volatile boolean clearContextAfterCommit;
    private BrokerService broker;
    private final Map<String, Integer> ports = new HashMap<>();
    private final List<ProtocolClient> clients = new ArrayList<>();

    public OpenTransactionLimitTest(Protocol protocol) {
        this.protocol = protocol;
    }

    @Before
    public void setUp() throws Exception {
        startBroker(true, false);
    }

    private void restartBroker(boolean enableStatistics, boolean useJmx) throws Exception {
        broker.stop();
        broker.waitUntilStopped();
        startBroker(enableStatistics, useJmx);
    }

    private void startBroker(boolean enableStatistics, boolean useJmx) throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(useJmx);
        if (useJmx) {
            broker.getManagementContext().setCreateConnector(false);
        }
        broker.setEnableStatistics(enableStatistics);
        broker.setPlugins(new BrokerPlugin[] {new TransactionProbePlugin()});
        broker.addConnector("tcp://localhost:0");
        broker.addConnector("stomp://localhost:0");
        broker.addConnector("mqtt://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        ports.clear();
        for (TransportConnector connector : broker.getTransportConnectors()) {
            ports.put(connector.getConnectUri().getScheme(), connector.getConnectUri().getPort());
        }
    }

    /** Records the last local transaction begun and refuses sends to {@link #FAILING_QUEUE}. */
    private final class TransactionProbePlugin extends BrokerPluginSupport {
        @Override
        public void beginTransaction(ConnectionContext context, TransactionId xid) throws Exception {
            super.beginTransaction(context, xid);
            lastBegun.set(context.getTransactions().get(xid));
        }

        @Override
        public void commitTransaction(ConnectionContext context, TransactionId xid, boolean onePhase) throws Exception {
            super.commitTransaction(context, xid, onePhase);
            if (clearContextAfterCommit) {
                // What another command on the same connection does to the shared
                // field when the two run at the same time, as on the HTTP tunnel.
                Field field = TransportConnection.class.getDeclaredField("context");
                field.setAccessible(true);
                field.set(context.getConnection(), null);
            }
        }

        @Override
        public void send(ProducerBrokerExchange producerExchange, Message messageSend) throws Exception {
            if (FAILING_QUEUE.equals(messageSend.getDestination().getPhysicalName())) {
                throw new JMSException("Send to " + FAILING_QUEUE + " refused by the test");
            }
            super.send(producerExchange, messageSend);
        }
    }

    private TransportConnector connectorFor(Protocol protocol) throws Exception {
        for (TransportConnector connector : broker.getTransportConnectors()) {
            if (protocol.scheme().equals(connector.getConnectUri().getScheme())) {
                return connector;
            }
        }
        throw new IllegalStateException("No connector for " + protocol);
    }

    private static long refusedCount(TransportConnection connection) {
        return connection.getStatistics().getOpenTransactionLimitExceeded().getCount();
    }

    private void refuseNextBegin(ProtocolClient client) throws Exception {
        if (client instanceof StompClient) {
            StompClient stompClient = (StompClient) client;
            stompClient.assertLimitError(stompClient.sendBegin("refused", true));
        } else {
            assertThrows(ResourceAllocationException.class, client::begin);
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
        long refusedBefore = broker.getOpenTransactionLimitExceededCount();
        refuseNextBegin(client);
        assertEquals(limit, broker.getCurrentOpenTransactionCount());
        assertEquals("each refused begin is counted", refusedBefore + 1, broker.getOpenTransactionLimitExceededCount());
    }

    @Test(timeout = 60000)
    public void testRefusalsRollUpFromConnectionToConnectorToBroker() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenLocalTransactionsPerConnection(1);
        TransportConnector connector = connectorFor(protocol);

        ProtocolClient first = newClient();
        first.begin();
        assertNextBeginRefused(first, 1);
        assertNextBeginRefused(first, 1);
        ProtocolClient second = newClient();
        second.begin();
        assertNextBeginRefused(second, 2);

        List<TransportConnection> connections = connector.getConnections();
        assertEquals(2, connections.size());
        long refusedA = refusedCount(connections.get(0));
        long refusedB = refusedCount(connections.get(1));
        assertEquals("each connection counts its own refusals", 1, Math.min(refusedA, refusedB));
        assertEquals("each connection counts its own refusals", 2, Math.max(refusedA, refusedB));
        assertEquals(3, connector.getStatistics().getOpenTransactionLimitExceeded().getCount());
        assertEquals(3, broker.getOpenTransactionLimitExceededCount());

        // Resetting a connection's statistics does not lower the totals it rolled up into.
        connections.get(0).getStatistics().reset();
        assertEquals(3, connector.getStatistics().getOpenTransactionLimitExceeded().getCount());
        assertEquals(3, broker.getOpenTransactionLimitExceededCount());
    }

    @Test(timeout = 60000)
    public void testRefusalCountsWithJmxEnabled() throws Exception {
        assumeTrue(protocol.transactional());
        // With JMX on, connectors and connections are the managed variants.
        restartBroker(true, true);
        broker.setMaxOpenLocalTransactionsPerConnection(1);

        ProtocolClient client = newClient();
        client.begin();
        assertNextBeginRefused(client, 1);

        assertEquals(1, refusedCount(connectorFor(protocol).getConnections().get(0)));
        assertEquals(1, broker.getAdminView().getOpenTransactionLimitExceededCount());
        long connectorTotal = 0;
        ObjectName connectors = new ObjectName("org.apache.activemq:type=Broker,brokerName=" + broker.getBrokerName()
                + ",connector=clientConnectors,connectorName=*");
        for (ObjectName name : broker.getManagementContext().queryNames(connectors, null)) {
            ConnectorViewMBean view = (ConnectorViewMBean) broker.getManagementContext()
                    .newProxyInstance(name, ConnectorViewMBean.class, true);
            connectorTotal += view.getOpenTransactionLimitExceededCount();
        }
        assertEquals(1, connectorTotal);
    }

    @Test(timeout = 60000)
    public void testRefusalsAreNotCountedWhenStatisticsAreDisabled() throws Exception {
        assumeTrue(protocol.transactional());
        restartBroker(false, false);
        broker.setMaxOpenLocalTransactionsPerConnection(1);

        ProtocolClient client = newClient();
        client.begin();
        refuseNextBegin(client);

        assertEquals(1, broker.getCurrentOpenTransactionCount());
        assertEquals(0, refusedCount(connectorFor(protocol).getConnections().get(0)));
        assertEquals(0, connectorFor(protocol).getStatistics().getOpenTransactionLimitExceeded().getCount());
        assertEquals(0, broker.getOpenTransactionLimitExceededCount());
    }

    @Test(timeout = 60000)
    public void testRefusedBeginIsNotLoggedAsWarning() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenLocalTransactionsPerConnection(1);

        List<String> warnings = new CopyOnWriteArrayList<>();
        Appender appender = new DefaultTestAppender() {
            @Override
            public void append(LogEvent event) {
                String message = event.getMessage().getFormattedMessage();
                if (event.getLevel().isMoreSpecificThan(Level.WARN) && message.contains("maximum number of open")) {
                    warnings.add(event.getLoggerName() + ": " + message);
                }
            }

            @Override
            public boolean isStarted() {
                return true;
            }
        };
        // Attach without changing any level: the broker must not warn at the configured level.
        org.apache.logging.log4j.core.Logger root = (org.apache.logging.log4j.core.Logger) LogManager.getRootLogger();
        root.addAppender(appender);
        try {
            ProtocolClient client = newClient();
            client.begin();
            if (client instanceof OpenWireClient) {
                OpenWireClient openWire = (OpenWireClient) client;
                // The JMS client sends BEGIN one way, so the refusal is reported asynchronously.
                // The broker logs before it sends the error, so once it arrives the log is written.
                openWire.beginOneWay();
                assertTrue(Wait.waitFor(() -> !openWire.asyncErrors.isEmpty(), 10000));
            } else {
                StompClient stomp = (StompClient) client;
                stomp.assertLimitError(stomp.sendBegin("refused", false));
            }
            assertEquals(1, broker.getOpenTransactionLimitExceededCount());
            assertTrue("a refused begin must not be logged as a warning: " + warnings, warnings.isEmpty());
        } finally {
            root.removeAppender(appender);
        }
    }

    @Test(timeout = 60000)
    public void testOpenTransactionLimitIsEnforcedPerConnection() throws Exception {
        broker.setMaxOpenLocalTransactionsPerConnection(5);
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
        assertEquals(BrokerService.OPEN_TRANSACTION_LIMIT_DISABLED, broker.getMaxOpenLocalTransactionsPerConnection());
        assertEquals(BrokerService.OPEN_TRANSACTION_LIMIT_DISABLED, broker.getMaxOpenTransactions());

        ProtocolClient client = newClient();
        for (int i = 0; i < 50; i++) {
            client.begin();
        }
        awaitOpenTransactionCount(50);
    }

    @Test(timeout = 60000)
    public void testZeroPerConnectionLimitPermitsNoTransactions() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenLocalTransactionsPerConnection(0);

        ProtocolClient client = newClient();
        assertNextBeginRefused(client, 0);
        assertEquals(1, connectorFor(protocol).getConnections().get(0).getStatistics()
                .getOpenTransactionLimitExceeded().getCount());
    }

    @Test(timeout = 60000)
    public void testZeroBrokerWideLimitPermitsNoTransactions() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenTransactions(0);

        ProtocolClient client = newClient();
        assertNextBeginRefused(client, 0);
    }

    @Test(timeout = 60000)
    public void testMinusOneDisablesLimitsAtRuntime() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenLocalTransactionsPerConnection(0);
        broker.setMaxOpenTransactions(0);
        ProtocolClient client = newClient();
        assertNextBeginRefused(client, 0);

        broker.setMaxOpenLocalTransactionsPerConnection(BrokerService.OPEN_TRANSACTION_LIMIT_DISABLED);
        broker.setMaxOpenTransactions(BrokerService.OPEN_TRANSACTION_LIMIT_DISABLED);
        for (int i = 0; i < 5; i++) {
            client.begin();
        }
        awaitOpenTransactionCount(5);
    }

    @Test(timeout = 60000)
    public void testReleaseAfterStopDoesNotTakeCountBelowZero() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        ProtocolClient client = newClient();
        client.begin();
        awaitOpenTransactionCount(1);

        broker.stop();
        broker.waitUntilStopped();
        assertEquals(0, broker.getCurrentOpenTransactionCount());

        // A connection that closes after the reset still releases its transaction.
        broker.releaseOpenTransaction();
        assertEquals(0, broker.getCurrentOpenTransactionCount());
    }

    @Test
    public void testLimitsBelowMinusOneAreRejected() {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenLocalTransactionsPerConnection(3);
        broker.setMaxOpenTransactions(4);

        assertThrows(IllegalArgumentException.class, () -> broker.setMaxOpenLocalTransactionsPerConnection(-2));
        assertThrows(IllegalArgumentException.class, () -> broker.setMaxOpenTransactions(Integer.MIN_VALUE));
        assertEquals(3, broker.getMaxOpenLocalTransactionsPerConnection());
        assertEquals(4, broker.getMaxOpenTransactions());
    }

    @Test(timeout = 60000)
    public void testCommitFreesPerConnectionHeadroom() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenLocalTransactionsPerConnection(5);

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
            assertEquals("only the losing begin is counted", 1, broker.getOpenTransactionLimitExceededCount());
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
        broker.setMaxOpenLocalTransactionsPerConnection(1);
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
    public void testRefusedBeginIsReportedWhenTheSessionCommits() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenLocalTransactionsPerConnection(1);
        ActiveMQConnection connection = (ActiveMQConnection)
                new ActiveMQConnectionFactory("tcp://localhost:" + ports.get("tcp")).createConnection();
        try {
            List<Throwable> asyncErrors = new CopyOnWriteArrayList<>();
            connection.setExceptionListener(asyncErrors::add);
            connection.start();
            ActiveMQQueue queue = new ActiveMQQueue("open.tx.limit.refused.begin");
            Session holder = connection.createSession(true, Session.SESSION_TRANSACTED);
            holder.createProducer(queue).send(holder.createTextMessage("holds the slot"));
            awaitOpenTransactionCount(1);

            // The JMS client sends BEGIN one way, so the first reply in the refused
            // transaction is the one to the commit.
            Session refused = connection.createSession(true, Session.SESSION_TRANSACTED);
            refused.createProducer(queue).send(refused.createTextMessage("refused"));
            JMSException error = assertThrows(JMSException.class, refused::commit);
            assertTrue("the commit should report the limit: " + error, error instanceof ResourceAllocationException);
            assertTrue(error.getMessage(), error.getMessage().contains("maximum number of open local transactions (1)"));
            assertEquals("only the begin is counted", 1, broker.getOpenTransactionLimitExceededCount());
            assertTrue(Wait.waitFor(() -> asyncErrors.size() >= 2, 5000));
            for (Throwable asyncError : asyncErrors) {
                assertTrue("the begin and the send report the limit: " + asyncError,
                        asyncError.getMessage().contains("maximum number of open local transactions (1)"));
            }

            holder.commit();
            refused.createProducer(queue).send(refused.createTextMessage("accepted"));
            refused.commit();
            assertEquals(2, broker.getDestination(queue).getDestinationStatistics().getMessages().getCount());
        } finally {
            connection.close();
        }
    }

    @Test(timeout = 60000)
    public void testRollbackOfRefusedBeginSucceeds() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenLocalTransactionsPerConnection(0);
        OpenWireClient client = (OpenWireClient) newClient();
        LocalTransactionId xid = client.beginOneWay();
        assertTrue(Wait.waitFor(() -> broker.getOpenTransactionLimitExceededCount() == 1, 10000));

        // Nothing was begun, so there is nothing to roll back.
        client.rollback(xid);
        // The refusal is forgotten once the transaction is finished.
        assertThrows(JMSException.class, () -> client.rollback(xid));
    }

    @Test(timeout = 60000)
    public void testRefusedXaBeginIsReportedAtPrepareAsRolledBack() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        // XA transactions are limited broker-wide only.
        broker.setMaxOpenTransactions(0);
        var factory = new ActiveMQXAConnectionFactory("tcp://localhost:" + ports.get("tcp"));
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(1);
        xid.setGlobalTransactionId(new byte[] {2});
        xid.setBranchQualifier(new byte[] {2});
        try (XAConnection connection = factory.createXAConnection()) {
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            // The XA client also sends BEGIN one way when the branch starts.
            resource.start(xid, XAResource.TMNOFLAGS);
            session.createProducer(new ActiveMQQueue("open.tx.limit.xa")).send(session.createTextMessage("refused"));
            resource.end(xid, XAResource.TMSUCCESS);

            XAException error = assertThrows(XAException.class, () -> resource.prepare(xid));
            assertEquals(XAException.XA_RBOTHER, error.errorCode);
            assertTrue(error.getMessage(), error.getMessage().contains("maximum number of open transactions (0)"));
            // The transaction manager then rolls the branch back.
            resource.rollback(xid);
        }
        assertEquals(1, broker.getOpenTransactionLimitExceededCount());
        assertEquals(0, broker.getCurrentOpenTransactionCount());
    }

    @Test(timeout = 60000)
    public void testXaTransactionsCountOnlyTowardTheBrokerWideLimit() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenLocalTransactionsPerConnection(1);
        broker.setMaxOpenTransactions(4);
        OpenWireClient client = (OpenWireClient) newClient();

        // XA branches do not take the connection's local slot.
        for (int i = 0; i < 3; i++) {
            client.beginXa(i);
        }
        client.begin();
        assertEquals(1, connectorFor(protocol).getConnections().get(0)
                .lookupConnectionState(client.connection.getConnectionInfo().getConnectionId()).getOpenLocalTransactionCount());

        // A second local transaction is refused per connection, a fifth
        // transaction of any kind broker-wide.
        assertNextBeginRefused(client, 4);
        ResourceAllocationException refused = assertThrows(ResourceAllocationException.class, () -> client.beginXa(3));
        assertTrue(refused.getMessage(), refused.getMessage().contains("The broker has reached the maximum number of open transactions (4)"));
        assertEquals(4, broker.getCurrentOpenTransactionCount());
    }

    @Test(timeout = 60000)
    public void testCommitDoesNotReadTheSharedConnectionContext() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenLocalTransactionsPerConnection(1);
        clearContextAfterCommit = true;
        ProtocolClient client = newClient();

        client.commit(client.begin());
        assertEquals(0, broker.getCurrentOpenTransactionCount());
        // The connection's slot was released, so it can begin again.
        client.commit(client.begin());
    }

    @Test(timeout = 60000)
    public void testLocalRollbackCompletesOnceTheBrokerIsStopping() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        ProtocolClient client = newClient();
        client.begin();
        Transaction transaction = lastBegun.get();
        AtomicBoolean afterRollback = new AtomicBoolean();
        transaction.addSynchronization(new Synchronization() {
            @Override
            public void afterRollback() {
                afterRollback.set(true);
            }
        });

        // BrokerService.stop() puts an ErrorBroker behind the front of the broker
        // chain before it stops the rest, and connections that close after that
        // still roll back their transactions.
        MutableBrokerFilter front = (MutableBrokerFilter) broker.getBroker();
        Broker chain = front.getNext();
        front.setNext(new ErrorBroker("Broker has been stopped"));
        try {
            transaction.rollback();
        } finally {
            front.setNext(chain);
        }

        assertTrue("the rollback ran to the end", afterRollback.get());
        assertEquals(0, broker.getCurrentOpenTransactionCount());
    }

    @Test(timeout = 60000)
    public void testRollbackOnlyXaBranchReleasesBrokerWideSlotWhenPrepareFails() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenTransactions(1);
        TransactionBroker transactionBroker = (TransactionBroker) broker.getBroker().getAdaptor(TransactionBroker.class);
        var factory = new ActiveMQXAConnectionFactory("tcp://localhost:" + ports.get("tcp"));
        ActiveMQQueue queue = new ActiveMQQueue("open.tx.limit.xa.rollback.only");
        try (XAConnection connection = factory.createXAConnection()) {
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            MessageProducer producer = session.createProducer(queue);

            XATransactionId xid = xaTransactionId(3);
            resource.start(xid, XAResource.TMNOFLAGS);
            producer.send(session.createTextMessage("rolled back at prepare"));
            resource.end(xid, XAResource.TMSUCCESS);
            awaitOpenTransactionCount(1);
            transactionBroker.getTransaction(null, xid, false).setRollbackOnly(new JMSException("test rollback-only"));

            XAException prepareError = assertThrows(XAException.class, () -> resource.prepare(xid));
            assertEquals(XAException.XA_RBROLLBACK, prepareError.errorCode);
            // Rolled back without waiting for the connection to close.
            assertEquals(0, broker.getCurrentOpenTransactionCount());
            // A transaction manager that rolls back anyway is told the branch is unknown.
            XAException lateRollback = assertThrows(XAException.class, () -> resource.rollback(xid));
            assertEquals(XAException.XAER_NOTA, lateRollback.errorCode);

            // The slot is free for the next branch, which fails a one phase commit.
            XATransactionId next = xaTransactionId(4);
            resource.start(next, XAResource.TMNOFLAGS);
            producer.send(session.createTextMessage("rolled back at commit"));
            resource.end(next, XAResource.TMSUCCESS);
            awaitOpenTransactionCount(1);
            transactionBroker.getTransaction(null, next, false).setRollbackOnly(new JMSException("test rollback-only"));

            XAException commitError = assertThrows(XAException.class, () -> resource.commit(next, true));
            assertEquals(XAException.XA_RBROLLBACK, commitError.errorCode);
            assertEquals(0, broker.getCurrentOpenTransactionCount());
        }
        assertEquals(0, broker.getDestination(queue).getDestinationStatistics().getMessages().getCount());
    }

    private static XATransactionId xaTransactionId(int branch) {
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(1);
        xid.setGlobalTransactionId(new byte[] {(byte) branch, 3});
        xid.setBranchQualifier(new byte[] {(byte) branch});
        return xid;
    }

    @Test(timeout = 60000)
    public void testRollbackOnlyCommitFailureReleasesOpenTransactionSlot() throws Exception {
        assumeTrue(protocol.transactional());
        broker.setMaxOpenLocalTransactionsPerConnection(1);
        broker.setMaxOpenTransactions(1);
        ProtocolClient client = newClient();
        Object tx = client.begin();
        lastBegun.get().setRollbackOnly(new JMSException("test rollback-only"));

        // Neither client sends a rollback after a failed commit (STOMP and the
        // JMS client both drop the transaction), so the broker rolls it back.
        assertThrows(Exception.class, () -> client.commit(tx));
        assertEquals(0, broker.getCurrentOpenTransactionCount());
        // The per-connection slot is free as well.
        client.commit(client.begin());
    }

    @Test(timeout = 60000)
    public void testTransactedSessionContinuesAfterRollbackOnlyCommitAtLimit() throws Exception {
        assumeTrue(protocol instanceof OpenWireProtocol);
        broker.setMaxOpenLocalTransactionsPerConnection(1);
        broker.setMaxOpenTransactions(1);
        ActiveMQConnection connection = (ActiveMQConnection)
                new ActiveMQConnectionFactory("tcp://localhost:" + ports.get("tcp")).createConnection();
        try {
            connection.start();
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);

            // A transacted send is one way, so the broker reports its failure
            // asynchronously and marks the transaction rollback only.
            session.createProducer(new ActiveMQQueue(FAILING_QUEUE)).send(session.createTextMessage("refused"));
            assertThrows(JMSException.class, session::commit);
            awaitOpenTransactionCount(0);

            ActiveMQQueue queue = new ActiveMQQueue("open.tx.limit.after.rollback.only");
            session.createProducer(queue).send(session.createTextMessage("accepted"));
            session.commit();
            assertEquals(1, broker.getDestination(queue).getDestinationStatistics().getMessages().getCount());
            assertEquals("no begin was refused", 0, broker.getOpenTransactionLimitExceededCount());
        } finally {
            connection.close();
        }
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
        broker.setMaxOpenLocalTransactionsPerConnection(3);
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
        final List<Throwable> asyncErrors = new CopyOnWriteArrayList<>();

        OpenWireClient(String host, int port) {
            this.uri = "tcp://" + host + ":" + port;
        }

        @Override public void connect() throws Exception {
            connection = (ActiveMQConnection) new ActiveMQConnectionFactory(uri).createConnection();
            connection.setExceptionListener(asyncErrors::add);
            connection.start();
        }

        @Override public Object begin() throws Exception {
            ConnectionId connectionId = connection.getConnectionInfo().getConnectionId();
            LocalTransactionId xid = new LocalTransactionId(connectionId, ++nextTransactionId);
            connection.syncSendPacket(new TransactionInfo(connectionId, xid, TransactionInfo.BEGIN));
            return xid;
        }

        /** Sends BEGIN one way, as the JMS client does for a transacted session. */
        LocalTransactionId beginOneWay() throws Exception {
            ConnectionId connectionId = connection.getConnectionInfo().getConnectionId();
            LocalTransactionId xid = new LocalTransactionId(connectionId, ++nextTransactionId);
            connection.asyncSendPacket(new TransactionInfo(connectionId, xid, TransactionInfo.BEGIN));
            return xid;
        }

        /** Begins an XA branch with a request and reply. */
        XATransactionId beginXa(int branch) throws Exception {
            ConnectionId connectionId = connection.getConnectionInfo().getConnectionId();
            XATransactionId xid = new XATransactionId();
            xid.setFormatId(1);
            xid.setGlobalTransactionId(new byte[] {(byte) branch, 7});
            xid.setBranchQualifier(new byte[] {(byte) branch});
            connection.syncSendPacket(new TransactionInfo(connectionId, xid, TransactionInfo.BEGIN));
            return xid;
        }

        void rollback(LocalTransactionId xid) throws Exception {
            connection.syncSendPacket(new TransactionInfo(xid.getConnectionId(), xid, TransactionInfo.ROLLBACK));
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
            assertTrue(response.getHeaders().get(Stomp.Headers.Error.MESSAGE).contains("maximum number of open"));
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
