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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.jms.JMSException;

import org.apache.activemq.broker.jmx.BrokerMBeanSupport;
import org.apache.activemq.broker.jmx.ConnectorViewMBean;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.Command;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.transport.TransportFactory;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.experimental.categories.Category;

/**
 * A local transaction id carries the id of the connection that created it, and the stores
 * track the unfinished work of every connection by that id. A connection may therefore only
 * use local transactions that carry its own connection id. With the id of another connection
 * the stores would take the work of both for one transaction.
 *
 * Each test restarts the broker before it counts messages, so the count is what was stored.
 */
@Category(ParallelTest.class)
public class LocalTransactionConnectionIdTest extends BrokerRestartTestSupport {

    private static final ActiveMQQueue QUEUE = new ActiveMQQueue("LOCAL.TX");

    private StubConnection connection;
    private ConnectionInfo connectionInfo;
    private SessionInfo sessionInfo;
    private ProducerInfo producerInfo;

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        broker.setPersistent(true);
        broker.addConnector("tcp://localhost:0");
    }

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        connection = createConnection();
        connectionInfo = createConnectionInfo();
        connection.request(connectionInfo);
        sessionInfo = createSessionInfo(connectionInfo);
        connection.request(sessionInfo);
        producerInfo = createProducerInfo(sessionInfo);
        connection.request(producerInfo);
    }

    public void testRollbackOnOtherConnectionKeepsSend() throws Exception {
        var txid = begin();
        send(txid);

        boolean refused = beginAndFinishOnOtherConnection(txid, TransactionInfo.ROLLBACK);
        connection.request(createCommitTransaction1Phase(connectionInfo, txid));

        assertStoredMessages("the committed send is stored", 1);
        assertTrue("the begin on the other connection is refused", refused);
    }

    public void testCommitOnOtherConnectionDoesNotStoreSend() throws Exception {
        var txid = begin();
        send(txid);

        boolean refused = beginAndFinishOnOtherConnection(txid, TransactionInfo.COMMIT_ONE_PHASE);
        connection.request(createRollbackTransaction(connectionInfo, txid));

        assertStoredMessages("the rolled back send is not stored", 0);
        assertTrue("the begin on the other connection is refused", refused);
    }

    public void testRollbackOnOtherConnectionKeepsAck() throws Exception {
        send(null);
        var txid = begin();
        receiveAndAck(txid);

        boolean refused = beginAndFinishOnOtherConnection(txid, TransactionInfo.ROLLBACK);
        connection.request(createCommitTransaction1Phase(connectionInfo, txid));

        assertStoredMessages("the message with the committed ack is gone", 0);
        assertTrue("the begin on the other connection is refused", refused);
    }

    public void testCommitOnOtherConnectionDoesNotStoreAck() throws Exception {
        send(null);
        var txid = begin();
        receiveAndAck(txid);

        boolean refused = beginAndFinishOnOtherConnection(txid, TransactionInfo.COMMIT_ONE_PHASE);
        connection.request(createRollbackTransaction(connectionInfo, txid));

        assertStoredMessages("the message with the rolled back ack is kept", 1);
        assertTrue("the begin on the other connection is refused", refused);
    }

    /** Clients send the begin one way, so the refusal must not depend on the response. */
    public void testOneWayBeginIsRefused() throws Exception {
        var txid = begin();
        send(txid);

        var other = createConnection();
        var otherInfo = createConnectionInfo();
        other.request(otherInfo);
        other.send(createBeginTransaction(otherInfo, txid));
        boolean refused = isRefused(other, createRollbackTransaction(otherInfo, txid));
        connection.request(createCommitTransaction1Phase(connectionInfo, txid));

        assertStoredMessages("the committed send is stored", 1);
        assertTrue("the transaction was not begun on the other connection", refused);
    }

    public void testTransactionIdWithoutConnectionIdIsRefused() throws Exception {
        var txid = new LocalTransactionId();
        txid.setValue(1);
        assertBeginIsInvalid(connection, connectionInfo, txid);
    }

    /** Numbers below the int range are for the transactions that the broker begins on the connection. */
    public void testNumberReservedForTheBrokerIsRefused() throws Exception {
        for (long number : new long[] {Integer.MIN_VALUE - 1L, Integer.MIN_VALUE - 2L, Long.MIN_VALUE}) {
            assertBeginIsInvalid(connection, connectionInfo, new LocalTransactionId(connectionInfo.getConnectionId(), number));
        }
        assertTrue(new ConnectionContext(connectionInfo).nextInternalTransactionId().getValue() < Integer.MIN_VALUE);
    }

    /**
     * A client keeps its connection id when the broker restarts. The numbers of the broker start
     * at another place each time, so an id is not used again for another transaction.
     */
    public void testNumbersOfTheBrokerStartAtAnotherPlaceEachTime() {
        long first = ConnectionContext.newInternalTransactionSequence().get();
        long second = ConnectionContext.newInternalTransactionSequence().get();
        assertTrue("both start at " + first, first != second);
        for (long start : new long[] {first, second}) {
            assertTrue("below the int range: " + start, start < Integer.MIN_VALUE);
            assertTrue("with room to count down: " + start, start >= Long.MIN_VALUE / 2);
        }
    }

    /** A client that counts in an int, as the .NET client does, gets to negative numbers and to zero again. */
    public void testNumbersOfAnIntCounterAreAccepted() throws Exception {
        int[] numbers = {Integer.MAX_VALUE, Integer.MIN_VALUE, -1, 0, 1};
        for (int number : numbers) {
            var txid = new LocalTransactionId(connectionInfo.getConnectionId(), number);
            connection.request(createBeginTransaction(connectionInfo, txid));
            send(txid);
            connection.request(createCommitTransaction1Phase(connectionInfo, txid));
        }
        assertStoredMessages("every transaction is committed", numbers.length);
    }

    /** Every command that names a transaction is checked, not only the begin. */
    public void testOtherCommandsWithIdOfOtherConnectionAreRefused() throws Exception {
        var txid = begin();
        send(txid);
        var other = createConnection();
        var otherInfo = createConnectionInfo();
        other.request(otherInfo);
        var otherSession = createSessionInfo(otherInfo);
        other.request(otherSession);
        var otherProducer = createProducerInfo(otherSession);
        other.request(otherProducer);

        for (byte type : new byte[] {TransactionInfo.PREPARE, TransactionInfo.COMMIT_ONE_PHASE, TransactionInfo.COMMIT_TWO_PHASE,
                TransactionInfo.ROLLBACK, TransactionInfo.FORGET}) {
            assertInvalid(other, new TransactionInfo(otherInfo.getConnectionId(), txid, type));
        }
        var message = createMessage(otherProducer, QUEUE);
        message.setTransactionId(txid);
        assertInvalid(other, message);
        var consumerInfo = createConsumerInfo(otherSession, QUEUE);
        var ack = createAck(consumerInfo, message, 1, MessageAck.STANDARD_ACK_TYPE);
        ack.setTransactionId(txid);
        assertInvalid(other, ack);

        // a producer of a connection that is not there gets the error for that
        var unknown = createMessage(createProducerInfo(createSessionInfo(createConnectionInfo())), QUEUE);
        unknown.setTransactionId(txid);
        try {
            other.request(unknown);
            fail("should be refused");
        } catch (Exception e) {
            assertTrue(e.getMessage(), e.getMessage().contains("had not been registered"));
        }

        connection.request(createCommitTransaction1Phase(connectionInfo, txid));
        assertStoredMessages("the committed send is stored", 1);
    }

    /** A transport can have more than one connection, as the one of a proxy does. */
    public void testUnknownConnectionOnATransportWithTwoConnections() throws Exception {
        connection.request(createConnectionInfo());
        var txid = begin();

        var message = createMessage(createProducerInfo(createSessionInfo(createConnectionInfo())), QUEUE);
        message.setTransactionId(txid);
        assertNotRegistered(message);
        var consumerInfo = createConsumerInfo(createSessionInfo(createConnectionInfo()), QUEUE);
        var ack = createAck(consumerInfo, message, 1, MessageAck.STANDARD_ACK_TYPE);
        ack.setTransactionId(txid);
        assertNotRegistered(ack);

        // the connections of the transport work as before
        send(txid);
        connection.request(createCommitTransaction1Phase(connectionInfo, txid));
        assertStoredMessages("the committed send is stored", 1);
    }

    private void assertNotRegistered(Command command) {
        try {
            connection.request(command);
            fail("should fail: " + command);
        } catch (Exception e) {
            assertTrue(String.valueOf(e.getMessage()), e.getMessage() != null && e.getMessage().contains("had not been registered"));
        }
    }

    /** An id that nobody uses gets the same error as the id of another connection. */
    public void testErrorIsTheSameForEveryInvalidId() throws Exception {
        var open = begin();
        var neverBegun = createLocalTransaction(sessionInfo);

        var other = createConnection();
        var otherInfo = createConnectionInfo();
        other.request(otherInfo);
        String openMessage = assertBeginIsInvalid(other, otherInfo, open);
        String neverBegunMessage = assertBeginIsInvalid(other, otherInfo, neverBegun);

        assertEquals("same answer for an open and an unknown transaction", neverBegunMessage, openMessage);
        assertFalse(openMessage, openMessage.contains(open.getTransactionKey()));
        assertFalse(openMessage, openMessage.contains(connectionInfo.getConnectionId().getValue()));
    }

    /** A refused begin leaves the connection usable. */
    public void testConnectionIsUsableAfterRefusedBegin() throws Exception {
        var other = createConnection();
        var otherInfo = createConnectionInfo();
        other.request(otherInfo);
        var otherTxid = createLocalTransaction(createSessionInfo(otherInfo));
        assertTrue(isRefused(connection, createBeginTransaction(connectionInfo, otherTxid)));

        var txid = begin();
        send(txid);
        connection.request(createCommitTransaction1Phase(connectionInfo, txid));
        assertStoredMessages("the committed send is stored", 1);
    }

    /** A client can repeat a refused begin at will, so only the first one on a connection is a warning. */
    public void testRefusalIsWarnedOncePerConnection() throws Exception {
        var txid = begin();
        var bob = createConnection();
        var bobInfo = createConnectionInfo();
        bobInfo.setUserName("bob");
        bobInfo.setClientId("bob-client");
        bob.request(bobInfo);

        var warnings = captureWarnings(() -> {
            bob.send(createBeginTransaction(bobInfo, txid));
            assertBeginIsInvalid(bob, bobInfo, txid);
            assertBeginIsInvalid(bob, bobInfo, txid);
        });

        assertEquals("one warning, got: " + warnings, 1, warnings.size());
        for (String detail : List.of(txid.getTransactionKey(), bobInfo.getConnectionId().getValue(), "bob-client",
                "user: bob", "vm://")) {
            assertTrue(detail + " missing in: " + warnings, warnings.get(0).contains(detail));
        }

        var other = createConnection();
        var otherInfo = createConnectionInfo();
        other.request(otherInfo);
        assertEquals("each connection gets its own warning", 1,
                captureWarnings(() -> assertBeginIsInvalid(other, otherInfo, txid)).size());
    }

    /** The warning stays one line of a limited length, whatever id the client has. */
    public void testLongIdWithLineBreaksInTheWarning() throws Exception {
        var longId = new ConnectionId("long id\r\na second line\u2028and a third" + "x".repeat(100_000));
        var warnings = captureWarnings(
                () -> assertBeginIsInvalid(connection, connectionInfo, new LocalTransactionId(longId, 1)));

        assertEquals("one warning, got: " + warnings, 1, warnings.size());
        String warning = warnings.get(0);
        assertTrue(warning, warning.contains("long id"));
        assertEquals("no line breaks or control characters", 0, warning.codePoints()
                .filter(c -> Character.isISOControl(c) || c == 0x2028 || c == 0x2029).count());
        assertTrue("the warning is " + warning.length() + " characters long", warning.length() < 1000);
    }

    public void testRefusalsAreCounted() throws Exception {
        var connector = broker.getTransportConnectors().get(0);
        var connectorView = connectorView(connector);
        var adminView = broker.getAdminView();
        var txid = begin();

        refuseOverTcp(connector, txid, 2);
        refuseOverTcp(connector, txid, 1);
        assertEquals("the connector counts its connections", 3, connectorView.getInvalidTransactionIdCount());
        assertEquals("the broker counts its connectors", 3, adminView.getInvalidTransactionIdCount());
        assertEquals("not a transaction limit refusal", 0, adminView.getOpenTransactionLimitExceededCount());

        connectorView.resetStatistics();
        assertEquals(0, connectorView.getInvalidTransactionIdCount());
        assertEquals("the broker total is reset on its own", 3, adminView.getInvalidTransactionIdCount());
        adminView.resetStatistics();
        assertEquals(0, adminView.getInvalidTransactionIdCount());

        adminView.disableStatistics();
        refuseOverTcp(connector, txid, 1);
        assertEquals("the connector still counts", 1, connectorView.getInvalidTransactionIdCount());
        assertEquals("not counted while disabled", 0, adminView.getInvalidTransactionIdCount());
        adminView.enableStatistics();
        refuseOverTcp(connector, txid, 1);
        assertEquals(1, adminView.getInvalidTransactionIdCount());
    }

    public void testOwnTransactionsAreNotCounted() throws Exception {
        var connector = broker.getTransportConnectors().get(0);
        var tcp = new StubConnection(TransportFactory.connect(connector.getConnectUri()));
        try {
            var info = createConnectionInfo();
            tcp.request(info);
            var txid = createLocalTransaction(createSessionInfo(info));
            tcp.request(createBeginTransaction(info, txid));
            tcp.request(createCommitTransaction1Phase(info, txid));
        } finally {
            tcp.stop();
        }
        assertEquals(0, connectorView(connector).getInvalidTransactionIdCount());
        assertEquals(0, broker.getAdminView().getInvalidTransactionIdCount());
    }

    /** Begins with another connection's transaction id the given number of times on a new connection. */
    private void refuseOverTcp(TransportConnector connector, LocalTransactionId txid, int times) throws Exception {
        var tcp = new StubConnection(TransportFactory.connect(connector.getConnectUri()));
        try {
            var info = createConnectionInfo();
            tcp.request(info);
            for (int i = 0; i < times; i++) {
                assertBeginIsInvalid(tcp, info, txid);
            }
        } finally {
            tcp.stop();
        }
    }

    private ConnectorViewMBean connectorView(TransportConnector connector) throws Exception {
        var name = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName(), "clientConnectors",
                connector.getName());
        return (ConnectorViewMBean) broker.getManagementContext().newProxyInstance(name, ConnectorViewMBean.class, true);
    }

    private LocalTransactionId begin() throws Exception {
        var txid = createLocalTransaction(sessionInfo);
        connection.request(createBeginTransaction(connectionInfo, txid));
        return txid;
    }

    private void send(LocalTransactionId txid) throws Exception {
        var message = createMessage(producerInfo, QUEUE);
        message.setPersistent(true);
        message.setTransactionId(txid);
        connection.request(message);
    }

    private void receiveAndAck(LocalTransactionId txid) throws Exception {
        ConsumerInfo consumerInfo = createConsumerInfo(sessionInfo, QUEUE);
        connection.request(consumerInfo);
        var message = receiveMessage(connection);
        assertNotNull("message received", message);
        var ack = createAck(consumerInfo, message, 1, MessageAck.STANDARD_ACK_TYPE);
        ack.setTransactionId(txid);
        connection.request(ack);
    }

    /** Returns true if the begin was refused. The finish is sent either way. */
    private boolean beginAndFinishOnOtherConnection(LocalTransactionId txid, byte finish) throws Exception {
        var other = createConnection();
        var otherInfo = createConnectionInfo();
        other.request(otherInfo);
        boolean refused = isRefused(other, createBeginTransaction(otherInfo, txid));
        isRefused(other, new TransactionInfo(otherInfo.getConnectionId(), txid, finish));
        return refused;
    }

    /** Returns the message of the refusal. */
    private String assertBeginIsInvalid(StubConnection connection, ConnectionInfo info, LocalTransactionId txid) {
        return assertInvalid(connection, createBeginTransaction(info, txid));
    }

    /** Returns the message of the refusal. */
    private String assertInvalid(StubConnection connection, Command command) {
        try {
            connection.request(command);
        } catch (Exception e) {
            assertEquals("a plain JMSException is expected, got: " + e, JMSException.class, e.getClass());
            assertTrue("unexpected cause: " + e.getCause(), e.getCause() instanceof IllegalArgumentException);
            return e.getMessage();
        }
        fail("should be refused: " + command);
        return null;
    }

    private interface Requests {
        void run() throws Exception;
    }

    /** Returns the warnings that the broker side of the connections logs while the requests run. */
    private static List<String> captureWarnings(Requests requests) throws Exception {
        var warnings = new CopyOnWriteArrayList<String>();
        var appender = new AbstractAppender("captureWarnings", null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
                    warnings.add(event.getMessage().getFormattedMessage());
                }
            }
        };
        appender.start();
        var logger = (Logger) LogManager.getLogger(TransportConnection.class);
        logger.addAppender(appender);
        try {
            requests.run();
        } finally {
            logger.removeAppender(appender);
        }
        return warnings;
    }

    private static boolean isRefused(StubConnection connection, TransactionInfo info) {
        try {
            connection.request(info);
            return false;
        } catch (Exception expected) {
            return true;
        }
    }

    private void assertStoredMessages(String what, long expected) throws Exception {
        restartBroker();
        assertEquals(what, expected,
                broker.getDestination(QUEUE).getDestinationStatistics().getMessages().getCount());
    }
}
