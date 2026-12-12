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
package org.apache.activemq.usecases;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.Topic;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerPluginSupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.MessageReference;
import org.apache.activemq.broker.region.SharedTopicSubscription;
import org.apache.activemq.broker.region.Subscription;
import org.apache.activemq.broker.region.cursors.VMPendingMessageCursor;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * Consumers on different connections that create, or leave, the same shared
 * subscription while something else is happening to it.
 */
@Category(ParallelTest.class)
public class SharedSubscriptionConcurrencyTest {

    private static final int WAIT_TIMEOUT = 10_000;
    private static final int WAIT_INTERVAL = 10;
    private static final int MESSAGE_COUNT = 10;
    private static final String BROKER_NAME = "shared-concurrency-test";
    private static final String TOPIC_NAME = "test.shared.concurrent";
    private static final String SUBSCRIPTION_NAME = "concurrentSub";

    private final List<Thread> addingAConsumer = new CopyOnWriteArrayList<>();
    private final List<Thread> removingAConsumer = new CopyOnWriteArrayList<>();
    private final AtomicInteger creatingTheTopic = new AtomicInteger();
    private BrokerService broker;
    private ActiveMQConnectionFactory factory;
    private Connection connection1;
    private Connection connection2;

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setBrokerName(BROKER_NAME);
        broker.setPlugins(new BrokerPlugin[] { new BrokerPluginSupport() {
            @Override
            public Subscription addConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
                if (info.isShared()) {
                    addingAConsumer.add(Thread.currentThread());
                }
                return super.addConsumer(context, info);
            }

            @Override
            public void removeConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
                if (info.isShared()) {
                    removingAConsumer.add(Thread.currentThread());
                }
                super.removeConsumer(context, info);
            }

            @Override
            public Destination addDestination(ConnectionContext context, ActiveMQDestination destination,
                    boolean createIfTemporary) throws Exception {
                if (TOPIC_NAME.equals(destination.getPhysicalName())) {
                    holdForTheOtherConsumer();
                }
                return super.addDestination(context, destination, createIfTemporary);
            }
        } });
        broker.start();
        broker.waitUntilStarted();

        factory = new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false");
        connection1 = factory.createConnection();
        connection1.start();
        connection2 = factory.createConnection();
        connection2.start();
    }

    @After
    public void tearDown() throws Exception {
        if (connection1 != null) {
            connection1.close();
        }
        if (connection2 != null) {
            connection2.close();
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test
    public void testSharedDurableCreatedTogetherIsOneSubscription() throws Exception {
        assertCreatedTogetherIsOneSubscription(true);
    }

    @Test
    public void testSharedNonDurableCreatedTogetherIsOneSubscription() throws Exception {
        assertCreatedTogetherIsOneSubscription(false);
    }

    // A message is on its way to a consumer that closes at that moment, and
    // the other consumer has no room. The message waits for the other consumer.
    @Test
    public void testMessageOnItsWayToAClosingConsumerIsKept() throws Exception {
        ((ActiveMQConnection) connection1).getPrefetchPolicy().setAll(1);
        Session session1 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Session session2 = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session1.createTopic("test.shared.concurrent.close");
        MessageConsumer staying = session1.createSharedConsumer(topic, SUBSCRIPTION_NAME);
        MessageConsumer closing = session2.createSharedConsumer(topic, SUBSCRIPTION_NAME);

        final var subscription = (SharedTopicSubscription) broker.getDestination((ActiveMQDestination) topic)
                .getConsumers().get(0);
        var cursor = new HeldCursor();
        cursor.start();
        subscription.setPending(cursor);

        var executor = Executors.newSingleThreadExecutor();
        try (Connection sender = factory.createConnection();
                Session session = sender.createSession(false, Session.AUTO_ACKNOWLEDGE);
                MessageProducer producer = session.createProducer(topic)) {
            producer.send(session.createTextMessage("first"));
            assertTrue("the first message fills the consumer that stays", Wait.waitFor(
                    () -> subscription.getDispatchedQueueSize() == 1, WAIT_TIMEOUT, WAIT_INTERVAL));

            cursor.hold = true;
            var sent = executor.submit(() -> {
                producer.send(session.createTextMessage("second"));
                return null;
            });
            assertTrue("the second message is being dispatched",
                    cursor.reached.await(WAIT_TIMEOUT, TimeUnit.MILLISECONDS));

            closing.close();
            assertTrue("the close has gone as far as it can", Wait.waitFor(
                    () -> removingAConsumer.stream().anyMatch(thread -> thread.getState() == Thread.State.BLOCKED),
                    WAIT_TIMEOUT, WAIT_INTERVAL));
            cursor.release.countDown();
            sent.get(WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
        } finally {
            executor.shutdownNow();
        }
        assertTrue("the consumer has left", Wait.waitFor(
                () -> subscription.getConsumerCount() == 1, WAIT_TIMEOUT, WAIT_INTERVAL));

        assertNotNull("the first message", staying.receive(WAIT_TIMEOUT));
        assertNotNull("the message that was on its way to the consumer that closed", staying.receive(5000));
    }

    private void assertCreatedTogetherIsOneSubscription(boolean durable) throws Exception {
        Session session1 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Session session2 = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session1.createTopic(TOPIC_NAME);
        var received = new ConcurrentLinkedQueue<Message>();

        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> createConsumer(session1, topic, durable));
            var second = executor.submit(() -> createConsumer(session2, topic, durable));
            first.get(WAIT_TIMEOUT, TimeUnit.MILLISECONDS).setMessageListener(received::add);
            second.get(WAIT_TIMEOUT, TimeUnit.MILLISECONDS).setMessageListener(received::add);
        } finally {
            executor.shutdownNow();
        }

        try (Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
                MessageProducer producer = session.createProducer(topic)) {
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                producer.send(session.createTextMessage("msg-" + i));
            }
        }

        final var subscriptions = broker.getDestination((ActiveMQDestination) topic).getConsumers();
        assertTrue("every message is delivered and acknowledged", Wait.waitFor(
                () -> received.size() >= MESSAGE_COUNT && subscriptions.stream().allMatch(
                        subscription -> subscription.getPendingQueueSize() == 0
                                && subscription.getDispatchedQueueSize() == 0),
                WAIT_TIMEOUT, WAIT_INTERVAL));
        assertEquals("each message is delivered once", MESSAGE_COUNT, received.size());
        assertEquals("the consumers are on one subscription", 1, subscriptions.size());
    }

    private static MessageConsumer createConsumer(Session session, Topic topic, boolean durable)
            throws JMSException {
        return durable ? session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME)
                : session.createSharedConsumer(topic, SUBSCRIPTION_NAME);
    }

    // The first consumer is held where it is about to create the topic. By
    // then it has found no subscription to join. It goes on once the other
    // consumer is at the same point, or is kept waiting by the broker.
    private void holdForTheOtherConsumer() throws Exception {
        if (creatingTheTopic.incrementAndGet() > 1) {
            return;
        }
        final Thread self = Thread.currentThread();
        Wait.waitFor(() -> creatingTheTopic.get() > 1 || addingAConsumer.stream().anyMatch(
                thread -> thread != self && (thread.getState() == Thread.State.BLOCKED
                        || thread.getState() == Thread.State.WAITING)), WAIT_TIMEOUT, WAIT_INTERVAL);
    }

    /**
     * Holds one dispatch where it has checked that a consumer has room and
     * has not yet picked the consumer.
     */
    private static final class HeldCursor extends VMPendingMessageCursor {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private volatile boolean hold;

        HeldCursor() {
            super(false);
        }

        // not synchronized, so the cursor is not locked while the dispatch is held
        @Override
        public MessageReference next() {
            if (hold) {
                hold = false;
                reached.countDown();
                try {
                    release.await(WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.next();
        }
    }
}
