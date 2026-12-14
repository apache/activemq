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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.Topic;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.ActiveMQPrefetchPolicy;
import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerPluginSupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConsumerBrokerExchange;
import org.apache.activemq.broker.region.PrefetchSubscription;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ConsumerControl;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * How many messages a consumer can hold without settling them, in a
 * transaction or with CLIENT_ACKNOWLEDGE, on shared and unshared
 * subscriptions.
 */
@Category(ParallelTest.class)
public class SharedSubscriptionPrefetchTest {

    private static final int WAIT_TIMEOUT = 10_000;
    private static final int WAIT_INTERVAL = 10;
    private static final int PREFETCH = 10;
    private static final int MESSAGE_COUNT = 30;
    private static final int TIME_TO_LIVE = 500;
    private static final int POLICY_PREFETCH = 5;
    private static final String BROKER_NAME = "shared-prefetch-test";
    private static final String SUBSCRIPTION_NAME = "prefetchSub";

    private enum SubscriptionType {
        UNSHARED_DURABLE, SHARED_DURABLE, SHARED_NON_DURABLE
    }

    private final AtomicInteger deliveredAcked = new AtomicInteger();
    private BrokerService broker;
    private ActiveMQConnection connection;

    @After
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test
    public void testUnsharedDurableConsumerHoldsMoreThanItsPrefetchInATransaction() throws Exception {
        assertHeldUnsettled(SubscriptionType.UNSHARED_DURABLE, Session.SESSION_TRANSACTED, true, MESSAGE_COUNT);
    }

    @Test
    public void testUnsharedDurableConsumerHoldsMoreThanItsPrefetchWithClientAck() throws Exception {
        assertHeldUnsettled(SubscriptionType.UNSHARED_DURABLE, Session.CLIENT_ACKNOWLEDGE, true, MESSAGE_COUNT);
    }

    @Test
    public void testUnsharedDurableConsumerStopsAtItsPrefetchWithoutThePrefetchExtension() throws Exception {
        assertHeldUnsettled(SubscriptionType.UNSHARED_DURABLE, Session.SESSION_TRANSACTED, false, PREFETCH);
    }

    @Test
    public void testSharedDurableConsumerStopsAtItsPrefetchInATransaction() throws Exception {
        assertHeldUnsettled(SubscriptionType.SHARED_DURABLE, Session.SESSION_TRANSACTED, true, PREFETCH);
    }

    @Test
    public void testSharedDurableConsumerStopsAtItsPrefetchWithClientAck() throws Exception {
        assertHeldUnsettled(SubscriptionType.SHARED_DURABLE, Session.CLIENT_ACKNOWLEDGE, true, PREFETCH);
    }

    @Test
    public void testSharedNonDurableConsumerStopsAtItsPrefetchInATransaction() throws Exception {
        assertHeldUnsettled(SubscriptionType.SHARED_NON_DURABLE, Session.SESSION_TRANSACTED, true, PREFETCH);
    }

    @Test
    public void testSharedNonDurableConsumerStopsAtItsPrefetchWithClientAck() throws Exception {
        assertHeldUnsettled(SubscriptionType.SHARED_NON_DURABLE, Session.CLIENT_ACKNOWLEDGE, true, PREFETCH);
    }

    @Test
    public void testSharedDurableConsumerGetsItsNextPrefetchAfterACommit() throws Exception {
        assertSettlingReleasesThePrefetch(Session.SESSION_TRANSACTED);
    }

    @Test
    public void testSharedDurableConsumerGetsItsNextPrefetchAfterAClientAck() throws Exception {
        assertSettlingReleasesThePrefetch(Session.CLIENT_ACKNOWLEDGE);
    }

    @Test
    public void testSharedDurableConsumerHasItsPrefetchBackAfterExpiredMessages() throws Exception {
        assertPrefetchIsBackAfterExpiredMessages(SubscriptionType.SHARED_DURABLE);
    }

    @Test
    public void testSharedNonDurableConsumerHasItsPrefetchBackAfterExpiredMessages() throws Exception {
        assertPrefetchIsBackAfterExpiredMessages(SubscriptionType.SHARED_NON_DURABLE);
    }

    @Test
    public void testSharedDurablePrefetchChangeIsForTheConsumerItNames() throws Exception {
        assertPrefetchChangeIsForTheConsumerItNames(SubscriptionType.SHARED_DURABLE);
    }

    @Test
    public void testSharedNonDurablePrefetchChangeIsForTheConsumerItNames() throws Exception {
        assertPrefetchChangeIsForTheConsumerItNames(SubscriptionType.SHARED_NON_DURABLE);
    }

    @Test
    public void testPolicyPrefetchIsForEachSharedDurableConsumer() throws Exception {
        assertPolicyPrefetchIsForEachConsumer(SubscriptionType.SHARED_DURABLE);
    }

    @Test
    public void testPolicyPrefetchIsForEachSharedNonDurableConsumer() throws Exception {
        assertPolicyPrefetchIsForEachConsumer(SubscriptionType.SHARED_NON_DURABLE);
    }

    @Test
    public void testSharedConsumerWithAPrefetchOfItsOwnKeepsItUnderAPolicy() throws Exception {
        start(policyWithPrefetch(POLICY_PREFETCH));
        connection.getPrefetchPolicy().setAll(PREFETCH);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.prefetch");
        createConsumer(session, topic, SubscriptionType.SHARED_DURABLE);

        send(topic, MESSAGE_COUNT);
        assertEquals(PREFETCH, subscription(topic).getDispatchedQueueSize());
    }

    @Test
    public void testSharedDurableConsumerPullsUnderAPolicyPrefetchOfZero() throws Exception {
        assertPullsUnderAPolicyPrefetchOfZero(SubscriptionType.SHARED_DURABLE);
    }

    @Test
    public void testSharedNonDurableConsumerPullsUnderAPolicyPrefetchOfZero() throws Exception {
        assertPullsUnderAPolicyPrefetchOfZero(SubscriptionType.SHARED_NON_DURABLE);
    }

    // A prefetch changed back to the client's default is the policy's again.
    @Test
    public void testSharedConsumerPrefetchChangedToTheDefaultIsThePolicyPrefetch() throws Exception {
        start(policyWithPrefetch(POLICY_PREFETCH));
        connection.getPrefetchPolicy().setAll(PREFETCH);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.prefetch");
        MessageConsumer consumer = createConsumer(session, topic, SubscriptionType.SHARED_NON_DURABLE);

        var control = new ConsumerControl();
        control.setConsumerId(((ActiveMQMessageConsumer) consumer).getConsumerId());
        control.setDestination((ActiveMQDestination) topic);
        control.setPrefetch(ActiveMQPrefetchPolicy.DEFAULT_TOPIC_PREFETCH);
        connection.syncSendPacket(control);

        send(topic, MESSAGE_COUNT);
        assertEquals(POLICY_PREFETCH, subscription(topic).getDispatchedQueueSize());
    }

    @Test
    public void testSharedDurableConsumerWithRoomGetsWhatTheFullOneCannotTake() throws Exception {
        start(true);
        Session holdingSession = connection.createSession(true, Session.SESSION_TRANSACTED);
        Session settlingSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = holdingSession.createTopic("test.shared.prefetch");
        MessageConsumer holding = holdingSession.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
        MessageConsumer settling = settlingSession.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
        final var subscription = subscription(topic);
        send(topic, MESSAGE_COUNT);

        receive(holding, PREFETCH);
        receive(settling, MESSAGE_COUNT - PREFETCH);

        assertTrue("only the unsettled messages are left", Wait.waitFor(() -> subscription.getPendingQueueSize() == 0
                && subscription.getDispatchedQueueSize() == PREFETCH, WAIT_TIMEOUT, WAIT_INTERVAL));
        assertNull(holding.receiveNoWait());
    }

    private void assertHeldUnsettled(SubscriptionType type, int ackMode, boolean usePrefetchExtension, int expected)
            throws Exception {
        start(usePrefetchExtension);
        Session session = connection.createSession(ackMode == Session.SESSION_TRANSACTED, ackMode);
        Topic topic = session.createTopic("test.shared.prefetch");
        MessageConsumer consumer = createConsumer(session, topic, type);
        final var subscription = subscription(topic);
        send(topic, MESSAGE_COUNT);

        assertEquals("messages held without settling", expected, receiveUnsettled(consumer, subscription));
        assertEquals("messages left on the broker", MESSAGE_COUNT - expected, subscription.getPendingQueueSize());
        // a shared subscription counts the delivered acks too, without dispatching more for them
        assertEquals("prefetch extension", usePrefetchExtension ? expected : 0,
                subscription.getPrefetchExtension().get());
    }

    // A consumer that comes with the client's default prefetch is given the
    // prefetch of the destination policy. That goes for each consumer of a
    // shared subscription.
    private void assertPolicyPrefetchIsForEachConsumer(SubscriptionType type) throws Exception {
        start(policyWithPrefetch(POLICY_PREFETCH));
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.prefetch");
        createConsumer(session, topic, type);
        createConsumer(connection.createSession(false, Session.AUTO_ACKNOWLEDGE), topic, type);

        // nothing is received, so each consumer holds its prefetch
        send(topic, MESSAGE_COUNT);
        assertEquals("messages with the two consumers", 2 * POLICY_PREFETCH,
                subscription(topic).getDispatchedQueueSize());
    }

    // A policy prefetch of zero makes the consumer pull its messages, which
    // the broker has to tell it.
    private void assertPullsUnderAPolicyPrefetchOfZero(SubscriptionType type) throws Exception {
        start(policyWithPrefetch(0));
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.prefetch");
        MessageConsumer consumer = createConsumer(session, topic, type);

        send(topic, PREFETCH);
        assertEquals("nothing is sent to a consumer that has not pulled", 0,
                subscription(topic).getDispatchedQueueSize());
        receive(consumer, PREFETCH);
    }

    private static PolicyEntry policyWithPrefetch(int prefetch) {
        var policy = new PolicyEntry();
        policy.setTopicPrefetch(prefetch);
        policy.setDurableTopicPrefetch(prefetch);
        return policy;
    }

    // The consumer the subscription was created with keeps its prefetch when
    // the prefetch of another consumer is changed.
    private void assertPrefetchChangeIsForTheConsumerItNames(SubscriptionType type) throws Exception {
        final int lower = 4;
        final int changed = 6;
        start(true);
        Session firstSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = firstSession.createTopic("test.shared.prefetch");
        createConsumer(firstSession, topic, type);
        connection.getPrefetchPolicy().setAll(lower);
        MessageConsumer second = createConsumer(connection.createSession(false, Session.AUTO_ACKNOWLEDGE), topic, type);
        final var subscription = subscription(topic);

        var control = new ConsumerControl();
        control.setConsumerId(((ActiveMQMessageConsumer) second).getConsumerId());
        control.setDestination((ActiveMQDestination) topic);
        control.setPrefetch(changed);
        connection.syncSendPacket(control);

        // nothing is received, so each consumer holds its prefetch
        send(topic, MESSAGE_COUNT);
        assertEquals("messages with the two consumers", PREFETCH + changed, subscription.getDispatchedQueueSize());
    }

    // A message that has expired by the time the client hands it to the
    // application is dropped there, and the broker is told with an expired ack.
    private void assertPrefetchIsBackAfterExpiredMessages(SubscriptionType type) throws Exception {
        start(true);
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.prefetch");
        MessageConsumer consumer = createConsumer(session, topic, type);
        final var subscription = subscription(topic);

        // a whole prefetch of messages that expire while they wait in the consumer
        send(topic, PREFETCH, TIME_TO_LIVE);
        final long expired = System.currentTimeMillis() + TIME_TO_LIVE;
        assertTrue(Wait.waitFor(() -> System.currentTimeMillis() > expired, WAIT_TIMEOUT, WAIT_INTERVAL));

        send(topic, PREFETCH);
        receive(consumer, PREFETCH);

        send(topic, PREFETCH);
        assertTrue("the whole prefetch is free again", Wait.waitFor(
                () -> subscription.getDispatchedQueueSize() == PREFETCH, WAIT_TIMEOUT, WAIT_INTERVAL));
    }

    private void assertSettlingReleasesThePrefetch(int ackMode) throws Exception {
        start(true);
        Session session = connection.createSession(ackMode == Session.SESSION_TRANSACTED, ackMode);
        Topic topic = session.createTopic("test.shared.prefetch");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
        final var subscription = subscription(topic);
        send(topic, MESSAGE_COUNT);

        for (int round = 0; round < MESSAGE_COUNT / PREFETCH; round++) {
            assertEquals("round " + round, PREFETCH, receiveUnsettled(consumer, subscription));
            if (session.getTransacted()) {
                session.commit();
            } else {
                ((ActiveMQSession) session).acknowledge();
            }
        }
        assertTrue("nothing is left to deliver", Wait.waitFor(() -> subscription.getPendingQueueSize() == 0
                && subscription.getDispatchedQueueSize() == 0, WAIT_TIMEOUT, WAIT_INTERVAL));
    }

    /**
     * Receives without settling until the broker, having been told of every
     * message the consumer took, has dispatched nothing more.
     */
    private int receiveUnsettled(MessageConsumer consumer, PrefetchSubscription subscription) throws Exception {
        final int deliveredAckedBefore = deliveredAcked.get();
        int held = 0;
        while (true) {
            // the client sends a delivered ack for every half prefetch it hands to the application
            final int toldOf = held - held % (PREFETCH / 2);
            assertTrue("delivered acks for " + toldOf + " messages", Wait.waitFor(
                    () -> deliveredAcked.get() - deliveredAckedBefore >= toldOf, WAIT_TIMEOUT, WAIT_INTERVAL));
            if (subscription.getDispatchedQueueSize() == held) {
                assertNull(consumer.receiveNoWait());
                return held;
            }
            assertNotNull("message " + held, consumer.receive(WAIT_TIMEOUT));
            held++;
        }
    }

    private static void receive(MessageConsumer consumer, int count) throws JMSException {
        for (int i = 0; i < count; i++) {
            assertNotNull("message " + i, consumer.receive(WAIT_TIMEOUT));
        }
    }

    private void start(boolean usePrefetchExtension) throws Exception {
        PolicyEntry policy = null;
        if (!usePrefetchExtension) {
            policy = new PolicyEntry();
            policy.setUsePrefetchExtension(false);
        }
        start(policy);
        connection.getPrefetchPolicy().setAll(PREFETCH);
    }

    // the connection is left with the client's default prefetch
    private void start(PolicyEntry policy) throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setBrokerName(BROKER_NAME);
        if (policy != null) {
            var policyMap = new PolicyMap();
            policyMap.setDefaultEntry(policy);
            broker.setDestinationPolicy(policyMap);
        }
        // counted once the broker has acted on the ack
        broker.setPlugins(new BrokerPlugin[] { new BrokerPluginSupport() {
            @Override
            public void acknowledge(ConsumerBrokerExchange consumerExchange, MessageAck ack) throws Exception {
                super.acknowledge(consumerExchange, ack);
                if (ack.isDeliveredAck()) {
                    deliveredAcked.addAndGet(ack.getMessageCount());
                }
            }
        } });
        broker.start();
        broker.waitUntilStarted();

        connection = (ActiveMQConnection) new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false")
                .createConnection();
        connection.setClientID("prefetch-client");
        connection.setSendAcksAsync(false);
        connection.start();
    }

    private static MessageConsumer createConsumer(Session session, Topic topic, SubscriptionType type)
            throws JMSException {
        switch (type) {
            case UNSHARED_DURABLE:
                return session.createDurableSubscriber(topic, SUBSCRIPTION_NAME);
            case SHARED_DURABLE:
                return session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
            default:
                return session.createSharedConsumer(topic, SUBSCRIPTION_NAME);
        }
    }

    private PrefetchSubscription subscription(Topic topic) throws Exception {
        return (PrefetchSubscription) broker.getDestination((ActiveMQDestination) topic).getConsumers().get(0);
    }

    private void send(Topic topic, int count) throws JMSException {
        send(topic, count, 0);
    }

    private void send(Topic topic, int count, long timeToLive) throws JMSException {
        try (Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                MessageProducer producer = session.createProducer(topic)) {
            producer.setTimeToLive(timeToLive);
            for (int i = 0; i < count; i++) {
                producer.send(session.createTextMessage("msg-" + i));
            }
        }
    }
}
