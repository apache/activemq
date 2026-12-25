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

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerRestartTestSupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.ProducerBrokerExchange;
import org.apache.activemq.broker.StubConnection;
import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.DestinationFilter;
import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualDestination;
import org.apache.activemq.broker.region.virtual.VirtualDestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualTopic;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.Command;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.Response;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.usage.MemoryUsage;
import org.apache.activemq.util.Wait;
import org.junit.experimental.categories.Category;

/**
 * The connection of a producer can run another command while a virtual topic with transactedSend
 * copies a message to its queues: on the HTTP tunnel each request has a thread. The command uses
 * the context of the connection, and must not change the transaction of the copies.
 */
@Category(ParallelTest.class)
public class VirtualTopicFanOutContextTest extends BrokerRestartTestSupport {

    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("VirtualTopic.Orders");
    private static final ActiveMQQueue OTHER = new ActiveMQQueue("OTHER");
    private static final List<ActiveMQQueue> QUEUES = List.of(new ActiveMQQueue("Consumer.A.VirtualTopic.Orders"),
            new ActiveMQQueue("Consumer.B.VirtualTopic.Orders"));

    private StubConnection connection;
    // The broker side of the connection. A command given to it does not wait for the one before.
    private TransportConnection brokerConnection;
    private ConnectionInfo connectionInfo;
    private SessionInfo sessionInfo;
    private ProducerInfo producerInfo;
    private final ExecutorService executor = Executors.newCachedThreadPool();

    // Runs once, between the copies for the two queues.
    private volatile Runnable betweenCopies;
    // The other command counts down the first when it is in progress, and waits for the second.
    private final CountDownLatch inProgress = new CountDownLatch(1);
    private final CountDownLatch goOn = new CountDownLatch(1);
    private volatile boolean holdSend;

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        broker.setPersistent(true);
        broker.addConnector("tcp://localhost:0");
        var virtualTopic = new VirtualTopic();
        virtualTopic.setTransactedSend(true);
        var interceptor = new VirtualDestinationInterceptor();
        interceptor.setVirtualDestinations(new VirtualDestination[] {virtualTopic});
        broker.setDestinationInterceptors(new DestinationInterceptor[] {interceptor, new SendHook()});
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
        brokerConnection = connector.getConnections().get(0);
    }

    @Override
    protected void tearDown() throws Exception {
        goOn.countDown();
        connection.stop();
        super.tearDown();
        executor.shutdownNow();
    }

    public void testSendDuringFanOut() throws Exception {
        holdSend = true;
        assertAccepted(fanOutDuring(createMessage(OTHER, null)));

        assertDelivered(OTHER, 1);
        restartBroker();
        assertStored(1, 1);
    }

    /**
     * With a transaction of the client only the copies and the rollback are checked. The two
     * commands of the client still share a context, and the one that ends first can take the
     * transaction from the other.
     */
    public void testTransactedSendDuringFanOut() throws Exception {
        var txid = begin();
        holdSend = true;
        fanOutDuring(createMessage(OTHER, txid));

        assertEquals("not committed", 0, messages(OTHER));
        connection.request(createRollbackTransaction(connectionInfo, txid));
        assertDelivered(OTHER, 0);
        restartBroker();
        assertStored(1, 0);
    }

    public void testAcknowledgeDuringFanOut() throws Exception {
        assertAccepted(fanOutDuring(createHeldAck(null)));

        assertEquals("acknowledged", 0, messages(OTHER));
        restartBroker();
        assertStored(1, 0);
    }

    /** See testTransactedSendDuringFanOut. */
    public void testTransactedAcknowledgeDuringFanOut() throws Exception {
        var txid = begin();
        fanOutDuring(createHeldAck(txid));

        assertEquals("not committed", 1, messages(OTHER));
        connection.request(createRollbackTransaction(connectionInfo, txid));
        restartBroker();
        assertStored(1, 1);
    }

    /** A queue that is full answers when it has space, so the connection must not answer before that. */
    public void testReplyWaitsForSpace() throws Exception {
        var memory = fillQueue();
        var order = createMessage(TOPIC, null);
        order.setResponseRequired(true);
        assertNull("no reply yet", brokerConnection.service(order));
        memory.setLimit(1024 * 1024);

        var next = createMessage(OTHER, null);
        next.setResponseRequired(true);
        var reply = brokerConnection.service(next);
        assertNotNull("the next command has its reply", reply);
        assertAccepted(reply);
    }

    /** A one way send waits in the broker for space, but not longer than the connection is there. */
    public void testWaitForSpaceEndsWithTheConnection() throws Exception {
        var memory = fillQueue();
        try {
            var order = createMessage(TOPIC, null);
            order.setResponseRequired(false);
            var send = executor.submit(() -> brokerConnection.service(order));
            var statistics = broker.getDestination(QUEUES.get(1)).getDestinationStatistics();
            assertTrue("waits for space", Wait.waitFor(() -> statistics.getBlockedSends().getCount() > 0, 10000, 50));
            assertFalse(send.isDone());

            connection.stop();
            send.get(10, TimeUnit.SECONDS);
        } finally {
            memory.setLimit(1024 * 1024);
        }
    }

    private MemoryUsage fillQueue() throws Exception {
        connection.request(createMessage(TOPIC, null));
        var memory = broker.getDestination(QUEUES.get(1)).getMemoryUsage();
        memory.setLimit(1);
        assertTrue("full", memory.isFull());
        return memory;
    }

    /**
     * Sends a message to the topic. The other command starts after the copy for one queue, and is
     * still in progress when the other queue gets its copy and the copies are committed.
     *
     * @return the reply to the other command
     */
    private Response fanOutDuring(Command other) throws Exception {
        other.setResponseRequired(true);
        var result = new Future<?>[1];
        betweenCopies = () -> {
            result[0] = executor.submit(() -> brokerConnection.service(other));
            await(inProgress);
        };
        var order = createMessage(TOPIC, null);
        order.setResponseRequired(true);
        assertAccepted(brokerConnection.service(order));
        assertNull("the other command was started", betweenCopies);
        goOn.countDown();
        var reply = (Response) result[0].get(10, TimeUnit.SECONDS);

        for (ActiveMQQueue queue : QUEUES) {
            assertDelivered(queue, 1);
        }
        return reply;
    }

    private static void assertAccepted(Response reply) {
        assertFalse("reply: " + reply, reply.isException());
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The queue has the messages now, not only after a restart. */
    private void assertDelivered(ActiveMQQueue queue, int expected) throws Exception {
        assertEquals(queue.getPhysicalName(), expected, messages(queue));
        var consumer = createConnection();
        var info = createConnectionInfo();
        consumer.request(info);
        var session = createSessionInfo(info);
        consumer.request(session);
        consumer.request(createConsumerInfo(session, queue));
        for (int i = 0; i < expected; i++) {
            assertNotNull("delivered from " + queue.getPhysicalName(), receiveMessage(consumer));
        }
        assertNoMessagesLeft(consumer);
        consumer.request(closeConnectionInfo(info));
    }

    private void assertStored(long copies, long others) throws Exception {
        for (ActiveMQQueue queue : QUEUES) {
            assertEquals(queue.getPhysicalName(), copies, messages(queue));
        }
        assertEquals(OTHER.getPhysicalName(), others, messages(OTHER));
    }

    private long messages(ActiveMQQueue queue) throws Exception {
        return broker.getDestination(queue).getDestinationStatistics().getMessages().getCount();
    }

    private LocalTransactionId begin() throws Exception {
        var txid = createLocalTransaction(sessionInfo);
        connection.request(createBeginTransaction(connectionInfo, txid));
        return txid;
    }

    private Message createMessage(ActiveMQDestination destination, LocalTransactionId txid) {
        var message = createMessage(producerInfo, destination);
        message.setPersistent(true);
        message.setProducerId(producerInfo.getProducerId());
        message.setTransactionId(txid);
        return message;
    }

    /** An acknowledgement for a message in the other queue that stops while the subscription handles it. */
    private MessageAck createHeldAck(LocalTransactionId txid) throws Exception {
        connection.request(createMessage(OTHER, null));
        ConsumerInfo consumerInfo = createConsumerInfo(sessionInfo, OTHER);
        connection.request(consumerInfo);
        var received = receiveMessage(connection);
        assertNotNull(received);
        var ack = new MessageAck(received, MessageAck.STANDARD_ACK_TYPE, 1) {
            @Override
            public boolean isStandardAck() {
                hold();
                return super.isStandardAck();
            }
        };
        ack.setConsumerId(consumerInfo.getConsumerId());
        ack.setTransactionId(txid);
        return ack;
    }

    private void hold() {
        inProgress.countDown();
        await(goOn);
    }

    private final class SendHook implements DestinationInterceptor {
        @Override
        public Destination intercept(Destination destination) {
            var queue = destination.getActiveMQDestination();
            if (!queue.equals(OTHER) && !QUEUES.contains(queue)) {
                return destination;
            }
            return new DestinationFilter(destination) {
                @Override
                public void send(ProducerBrokerExchange context, Message message) throws Exception {
                    if (queue.equals(OTHER) && holdSend) {
                        holdSend = false;
                        hold();
                    }
                    super.send(context, message);
                    var command = betweenCopies;
                    if (command != null && !queue.equals(OTHER)) {
                        betweenCopies = null;
                        command.run();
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
}
