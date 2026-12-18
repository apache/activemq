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
package org.apache.activemq.broker.virtual;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.ScheduledMessage;
import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerPluginSupport;
import org.apache.activemq.broker.BrokerRestartTestSupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.ProducerBrokerExchange;
import org.apache.activemq.broker.StubConnection;
import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.broker.inteceptor.MessageInterceptorRegistry;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.DestinationFilter;
import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualDestination;
import org.apache.activemq.broker.region.virtual.VirtualDestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualTopic;
import org.apache.activemq.broker.scheduler.SchedulerBroker;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.Command;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ExceptionResponse;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.Response;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.TransactionId;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.Wait;
import org.junit.experimental.categories.Category;

/**
 * With transactedSend, a virtual topic stores the copies for its queues in a local transaction
 * that the broker begins by itself. It is kept apart from the transactions of all clients, also
 * from those on the connection of the producer.
 */
@Category(ParallelTest.class)
public class VirtualTopicFanOutTransactionTest extends BrokerRestartTestSupport {

    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("VirtualTopic.Orders");
    private static final List<ActiveMQQueue> QUEUES = List.of(new ActiveMQQueue("Consumer.A.VirtualTopic.Orders"),
            new ActiveMQQueue("Consumer.B.VirtualTopic.Orders"));

    private StubConnection connection;
    // The broker side of the connection. A command given to it runs at the same time as the send
    // in progress, as on the HTTP tunnel, where each request has a thread. Other transports read
    // one command after the other.
    private TransportConnection producerConnection;
    private ConnectionInfo connectionInfo;
    private SessionInfo sessionInfo;
    private ProducerInfo producerInfo;

    // Set by a test that stops the fan out after the copies are stored and before the commit.
    private volatile CountDownLatch copiesStored;
    private volatile CountDownLatch commitFanOut = new CountDownLatch(1);
    private volatile TransactionId fanOutId;
    // Set by a test that looks at each copy as it is sent to its queue.
    private volatile boolean watchCopies;
    private final List<TransactionId> copyIds = Collections.synchronizedList(new ArrayList<>());
    private final List<Long> visibleAfterCopy = Collections.synchronizedList(new ArrayList<>());
    private long orders;
    private volatile Message sendWhenStopping;

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        broker.setPersistent(true);
        broker.setSchedulerSupport(true);
        broker.addConnector("tcp://localhost:0");
        var virtualTopic = new VirtualTopic();
        virtualTopic.setTransactedSend(true);
        var interceptor = new VirtualDestinationInterceptor();
        interceptor.setVirtualDestinations(new VirtualDestination[] {virtualTopic});
        broker.setDestinationInterceptors(new DestinationInterceptor[] {interceptor, new CopyWatcher()});
        broker.setPlugins(new BrokerPlugin[] {new BrokerPluginSupport() {
            @Override
            public void stop() throws Exception {
                var message = sendWhenStopping;
                if (message != null) {
                    sendWhenStopping = null;
                    var payload = new OpenWireFormat().marshal(message);
                    ((SchedulerBroker) getAdaptor(SchedulerBroker.class)).scheduledJob("job",
                            new ByteSequence(payload.data, payload.offset, payload.length));
                }
                super.stop();
            }

            @Override
            public void commitTransaction(ConnectionContext context, TransactionId xid, boolean onePhase) throws Exception {
                var stored = copiesStored;
                if (stored != null) {
                    copiesStored = null;
                    fanOutId = xid;
                    stored.countDown();
                    commitFanOut.await(30, TimeUnit.SECONDS);
                }
                super.commitTransaction(context, xid, onePhase);
            }
        }});
    }

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        var connector = broker.getTransportConnectors().get(0);
        connection = new StubConnection(TransportFactory.connect(connector.getConnectUri()));
        connectionInfo = createConnectionInfo();
        connection.request(connectionInfo);
        sessionInfo = createSessionInfo(connectionInfo);
        connection.request(sessionInfo);
        for (ActiveMQQueue queue : QUEUES) {
            // Creates the queue.
            var consumerInfo = createConsumerInfo(sessionInfo, queue);
            connection.request(consumerInfo);
            connection.request(consumerInfo.createRemoveCommand());
        }
        producerInfo = createProducerInfo(sessionInfo);
        connection.request(producerInfo);
        assertEquals(1, connector.getConnections().size());
        producerConnection = connector.getConnections().get(0);
    }

    @Override
    protected void tearDown() throws Exception {
        connection.stop();
        super.tearDown();
    }

    /** An application can set the connection id, so it can be the same text as a producer id. */
    public void testConnectionIdEqualToAProducerId() throws Exception {
        var message = createOrder();
        assertFanOutIsStored(message, () -> {
            var info = new ConnectionInfo(new ConnectionId(producerInfo.getProducerId().toString()));
            rollbackOnNewConnection(info,
                    new LocalTransactionId(info.getConnectionId(), message.getMessageId().getProducerSequenceId()));
        });
        restartBroker();
        assertStored(1);
    }

    /** The id of the fan out is not accepted on another connection. */
    public void testFanOutIsKeptApartFromOtherConnections() throws Exception {
        assertFanOutIsStored(createOrder(), () -> {
            rollbackOnNewConnection(createConnectionInfo(), fanOutId);
            // As the connection that the id names, if that is not open.
            var owner = ((LocalTransactionId) fanOutId).getConnectionId();
            if (!owner.equals(connectionInfo.getConnectionId())) {
                rollbackOnNewConnection(new ConnectionInfo(owner), fanOutId);
            }
        });
        restartBroker();
        assertStored(1);
    }

    /** The connection of the producer is the one that the id names, but the transaction is not the client's. */
    public void testFanOutIsKeptApartFromTransactionsOfItsConnection() throws Exception {
        for (byte type : new byte[] {TransactionInfo.BEGIN, TransactionInfo.PREPARE, TransactionInfo.COMMIT_ONE_PHASE,
                TransactionInfo.COMMIT_TWO_PHASE, TransactionInfo.ROLLBACK, TransactionInfo.FORGET}) {
            commitFanOut = new CountDownLatch(1);
            assertFanOutIsStored(createOrder(), () ->
                    assertRefused(new TransactionInfo(connectionInfo.getConnectionId(), fanOutId, type)));
        }
        restartBroker();
        assertStored(orders);
    }

    public void testFanOutIsKeptApartFromSendsOfItsConnection() throws Exception {
        var queue = new ActiveMQQueue("OTHER");
        assertFanOutIsStored(createOrder(), () -> {
            var message = createMessage(producerInfo, queue);
            message.setPersistent(true);
            message.setTransactionId(fanOutId);
            message.setProducerId(producerInfo.getProducerId());
            assertRefused(message);
            // One way, the refusal must not mark the transaction rollback only.
            var oneWay = createMessage(producerInfo, queue);
            oneWay.setPersistent(true);
            oneWay.setTransactionId(fanOutId);
            oneWay.setProducerId(producerInfo.getProducerId());
            assertNull(producerConnection.service(oneWay));
        });
        restartBroker();
        assertStored(1);
        assertEquals("nothing was sent in the transaction", 0, messages(queue));
    }

    public void testFanOutIsKeptApartFromAcksOfItsConnection() throws Exception {
        var queue = new ActiveMQQueue("OTHER");
        var message = createMessage(producerInfo, queue);
        message.setPersistent(true);
        connection.request(message);
        var consumerInfo = createConsumerInfo(sessionInfo, queue);
        connection.request(consumerInfo);
        var received = receiveMessage(connection);
        assertNotNull(received);

        assertFanOutIsStored(createOrder(), () -> {
            var ack = createAck(consumerInfo, received, 1, MessageAck.STANDARD_ACK_TYPE);
            ack.setTransactionId(fanOutId);
            assertRefused(ack);
            var oneWay = createAck(consumerInfo, received, 1, MessageAck.STANDARD_ACK_TYPE);
            oneWay.setTransactionId(fanOutId);
            assertNull(producerConnection.service(oneWay));
        });
        restartBroker();
        assertStored(1);
        assertEquals("the message was not acknowledged", 1, messages(queue));
    }

    /** The numbers that the next fan outs get are reserved as well. */
    public void testNextIdsAreReserved() throws Exception {
        assertFanOutIsStored(createOrder(), () -> {
        });
        long last = ((LocalTransactionId) fanOutId).getValue();
        for (long number = last - 1; number > last - 20; number--) {
            assertRefused(createBeginTransaction(connectionInfo, new LocalTransactionId(connectionInfo.getConnectionId(), number)));
        }
        connection.request(createOrder());
        assertStored(2);
    }

    /** The producer's connection can have a transaction open with any number that a client uses. */
    public void testFanOutDoesNotClashWithTransactionsOfTheClient() throws Exception {
        var message = createOrder();
        long sequence = message.getMessageId().getProducerSequenceId();
        for (long number = 0; number <= sequence + 5; number++) {
            connection.request(createBeginTransaction(connectionInfo,
                    new LocalTransactionId(connectionInfo.getConnectionId(), number)));
        }
        var queue = new ActiveMQQueue("OTHER");
        var inTransaction = createMessage(producerInfo, queue);
        inTransaction.setPersistent(true);
        var txid = new LocalTransactionId(connectionInfo.getConnectionId(), sequence);
        inTransaction.setTransactionId(txid);
        connection.request(inTransaction);

        connection.request(message);
        connection.request(createRollbackTransaction(connectionInfo, txid));

        restartBroker();
        assertStored(1);
        assertEquals("the client has rolled back", 0, messages(queue));
    }

    /** The broker sends scheduled messages itself, without the connection of a client. */
    public void testScheduledMessageIsFannedOut() throws Exception {
        var message = createOrder();
        message.setProperty(ScheduledMessage.AMQ_SCHEDULED_DELAY, 100L);
        connection.request(message);

        assertTrue("stored: " + messages(QUEUES.get(0)) + " " + messages(QUEUES.get(1)), Wait.waitFor(
                () -> messages(QUEUES.get(0)) == 1 && messages(QUEUES.get(1)) == 1, 10000, 50));
        restartBroker();
        assertStored(1);
    }

    /** A copy that is stored on its own is there before the next one, copies in one transaction appear together. */
    public void testScheduledMessageIsFannedOutInOneTransaction() throws Exception {
        watchCopies = true;
        var message = createOrder();
        message.setProperty(ScheduledMessage.AMQ_SCHEDULED_DELAY, 100L);
        connection.request(message);

        assertTrue("stored", Wait.waitFor(() -> messages(QUEUES.get(0)) == 1 && messages(QUEUES.get(1)) == 1, 10000, 50));
        assertCopiesInOneTransaction();
        restartBroker();
        assertStored(1);
    }

    /** Other messages that the broker sends itself, here for a message interceptor, have no connection either. */
    public void testMessageOfTheBrokerIsFannedOutInOneTransaction() throws Exception {
        watchCopies = true;
        var registry = MessageInterceptorRegistry.getInstance().get(broker);
        registry.injectMessage(null, createOrder());

        assertStored(1);
        assertCopiesInOneTransaction();
        restartBroker();
        assertStored(1);
    }

    /**
     * While the broker stops, a send fails as soon as a copy is in its queue. The scheduler removes
     * the message anyway, so without a transaction only one of the queues would have it.
     */
    public void testScheduledMessageIsStoredWhileTheBrokerStops() throws Exception {
        // the topic is there already
        connection.request(createOrder());
        sendWhenStopping = createOrder();
        restartBroker();
        assertNull("sent while stopping", sendWhenStopping);
        assertStored(2);
    }

    /** The copies for a connection are the reference for the tests above. */
    public void testMessageOfAClientIsFannedOutInOneTransaction() throws Exception {
        watchCopies = true;
        connection.request(createOrder());

        assertStored(1);
        assertCopiesInOneTransaction();
    }

    private void assertCopiesInOneTransaction() {
        assertEquals("copies: " + copyIds, 2, copyIds.size());
        assertNotNull("the copies are in a transaction", copyIds.get(0));
        assertEquals("the same transaction", copyIds.get(0), copyIds.get(1));
        assertEquals("messages in the queues after each copy", List.of(0L, 0L), visibleAfterCopy);
    }

    /** Gives the command to the connection of the producer without waiting for a send in progress. */
    private void assertRefused(Command command) {
        command.setResponseRequired(true);
        Response response = producerConnection.service(command);
        assertTrue("should be refused: " + command, response.isException());
        assertEquals("Invalid transaction id.", ((ExceptionResponse) response).getException().getMessage());
    }

    private interface Commands {
        void run() throws Exception;
    }

    private void assertFanOutIsStored(Message message, Commands commands) throws Exception {
        var stored = new CountDownLatch(1);
        copiesStored = stored;
        var executor = Executors.newSingleThreadExecutor();
        try {
            var send = executor.submit(() -> connection.request(message));
            assertTrue("the fan out uses a transaction", stored.await(10, TimeUnit.SECONDS));
            commands.run();
            commitFanOut.countDown();
            send.get(10, TimeUnit.SECONDS);
        } finally {
            commitFanOut.countDown();
            executor.shutdownNow();
        }
        assertStored(++orders);
    }

    private void rollbackOnNewConnection(ConnectionInfo info, TransactionId txid) throws Exception {
        var other = createConnection();
        info.setClientId(info.getConnectionId().getValue());
        other.request(info);
        for (byte type : new byte[] {TransactionInfo.BEGIN, TransactionInfo.ROLLBACK}) {
            try {
                other.request(new TransactionInfo(info.getConnectionId(), txid, type));
            } catch (Exception refused) {
                // What counts is what is stored in the end.
            }
        }
    }

    /** Notes the transaction of each copy and how many messages the queues show right after it was sent. */
    private final class CopyWatcher implements DestinationInterceptor {
        @Override
        public Destination intercept(Destination destination) {
            if (!QUEUES.contains(destination.getActiveMQDestination())) {
                return destination;
            }
            return new DestinationFilter(destination) {
                @Override
                public void send(ProducerBrokerExchange context, Message message) throws Exception {
                    super.send(context, message);
                    if (watchCopies) {
                        copyIds.add(message.getTransactionId());
                        visibleAfterCopy.add(messages(QUEUES.get(0)) + messages(QUEUES.get(1)));
                    }
                }
            };
        }

        @Override
        public void remove(Destination destination) {
        }

        @Override
        public void create(Broker broker, ConnectionContext context, ActiveMQDestination destination) {
        }
    }

    private Message createOrder() {
        var message = createMessage(producerInfo, TOPIC);
        message.setPersistent(true);
        return message;
    }

    private void assertStored(long expected) throws Exception {
        for (ActiveMQQueue queue : QUEUES) {
            assertEquals(queue.getPhysicalName(), expected, messages(queue));
        }
    }

    private long messages(ActiveMQQueue queue) throws Exception {
        return broker.getDestination(queue).getDestinationStatistics().getMessages().getCount();
    }
}
