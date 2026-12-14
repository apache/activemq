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
package org.apache.activemq.broker.region;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.broker.region.policy.StorePendingDurableSubscriberMessageStoragePolicy;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQTopic;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * A consumer of a shared subscription whose attach fails leaves the
 * subscription as it was before the attach.
 */
public class SharedSubscriptionFailedAttachTest {

    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("test.shared.attach.topic");
    private static final String SUBSCRIPTION = "shared-attach-sub";

    private final FailingTopicStoreAdapter store = new FailingTopicStoreAdapter();
    private final AtomicBoolean topicRefusesConsumers = new AtomicBoolean();

    private BrokerService brokerService;
    private TopicRegion topicRegion;

    @Before
    public void setUp() throws Exception {
        // without the cursor cache a durable subscription reads its messages from the store
        var cursor = new StorePendingDurableSubscriberMessageStoragePolicy();
        cursor.setUseCache(false);
        var entry = new PolicyEntry();
        entry.setPendingDurableSubscriberPolicy(cursor);
        var policies = new PolicyMap();
        policies.setDefaultEntry(entry);

        brokerService = new BrokerService();
        brokerService.setBrokerName("shared-attach-test");
        brokerService.setPersistent(false);
        brokerService.setPersistenceAdapter(store);
        brokerService.setDestinationPolicy(policies);
        brokerService.setUseJmx(false);
        brokerService.setAdvisorySupport(false);
        brokerService.setDestinationFactory(new DestinationFactoryImpl(brokerService,
                brokerService.getTaskRunnerFactory(), brokerService.getPersistenceAdapter()) {
            @Override
            public Destination createDestination(ConnectionContext context, ActiveMQDestination destination,
                    DestinationStatistics destinationStatistics) throws Exception {
                return new DestinationFilter(super.createDestination(context, destination, destinationStatistics)) {
                    @Override
                    public void addSubscription(ConnectionContext context, Subscription sub) throws Exception {
                        super.addSubscription(context, sub);
                        if (topicRefusesConsumers.get()) {
                            throw new IllegalStateException("the topic refuses the consumer");
                        }
                    }
                };
            }
        });
        brokerService.start();
        brokerService.waitUntilStarted();
        topicRegion = (TopicRegion) ((RegionBroker) brokerService.getRegionBroker()).getTopicRegion();
    }

    @After
    public void tearDown() throws Exception {
        store.recover();
        topicRefusesConsumers.set(false);
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testSharedDurableCreatedAfterFailedCreateGetsItsMessages() throws Exception {
        failDurableAttach(FailingTopicStoreAdapter.EVERY_CALL);
        assertTrue(topicRegion.getDurableSubscriptions().isEmpty());

        attachDurable(0);
        publish(3);
        assertEquals(3, attachDurable(3));

        unsubscribe();
        assertTrue(topicRegion.getDurableSubscriptions().isEmpty());
    }

    @Test(timeout = 60000)
    public void testSharedDurableFailedReattachLeavesSubscriptionInactive() throws Exception {
        attachDurable(0);
        publish(3);
        failDurableAttach(FailingTopicStoreAdapter.RECOVER_NEXT_MESSAGES);

        assertFalse(sharedDurable().isActive());
        assertEquals(0, sharedDurable().getConsumerCount());
        assertEquals(3, attachDurable(3));

        unsubscribe();
        assertTrue(topicRegion.getDurableSubscriptions().isEmpty());
    }

    @Test(timeout = 60000)
    public void testSharedDurableFailedJoinLeavesNoConsumer() throws Exception {
        // the first consumer holds one message at a time, the next ones stay in the store
        try (var connection = createConnection(1)) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            var consumer = session.createSharedDurableConsumer(TOPIC, SUBSCRIPTION);
            publish(3);

            failDurableAttach(FailingTopicStoreAdapter.RECOVER_NEXT_MESSAGES);

            assertEquals(1, sharedDurable().getConsumerCount());
            assertEquals(3, receive(consumer, 3));
        }
    }

    @Test(timeout = 60000)
    public void testSharedNonDurableCreatedAfterFailedCreateGetsMessages() throws Exception {
        topicRefusesConsumers.set(true);
        try (var connection = createConnection(10)) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class, () -> session.createSharedConsumer(TOPIC, SUBSCRIPTION));
        } finally {
            topicRefusesConsumers.set(false);
        }

        try (var connection = createConnection(10)) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            var consumer = session.createSharedConsumer(TOPIC, SUBSCRIPTION);
            publish(3);
            assertEquals(3, receive(consumer, 3));
        }
    }

    private SharedDurableTopicSubscription sharedDurable() {
        return (SharedDurableTopicSubscription) topicRegion.getDurableSubscriptions().values().iterator().next();
    }

    private void failDurableAttach(String storeCall) throws Exception {
        store.fail(storeCall);
        try (var connection = createConnection(10)) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class, () -> session.createSharedDurableConsumer(TOPIC, SUBSCRIPTION));
        } finally {
            store.recover();
        }
    }

    // the close of the connection is synchronous, so the broker has removed the consumer on return
    private int attachDurable(int expected) throws Exception {
        try (var connection = createConnection(10)) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            return receive(session.createSharedDurableConsumer(TOPIC, SUBSCRIPTION), expected);
        }
    }

    private int receive(MessageConsumer consumer, int expected) throws Exception {
        int received = 0;
        while (received < expected && consumer.receive(2000) != null) {
            received++;
        }
        return received;
    }

    private void unsubscribe() throws Exception {
        try (var connection = createConnection(10)) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).unsubscribe(SUBSCRIPTION);
        }
    }

    private void publish(int count) throws Exception {
        try (var connection = createConnection(10)) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            var producer = session.createProducer(TOPIC);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            for (int i = 0; i < count; i++) {
                producer.send(session.createTextMessage("message " + i));
            }
        }
    }

    private Connection createConnection(int prefetch) throws Exception {
        var factory = new ActiveMQConnectionFactory(
                "vm://shared-attach-test?create=false&jms.prefetchPolicy.all=" + prefetch);
        factory.setWatchTopicAdvisories(false);
        var connection = factory.createConnection();
        connection.start();
        return connection;
    }
}
