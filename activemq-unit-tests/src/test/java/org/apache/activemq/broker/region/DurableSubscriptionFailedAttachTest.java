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

import java.util.Arrays;
import java.util.Collection;

import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.broker.region.policy.StorePendingDurableSubscriberMessageStoragePolicy;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.util.SubscriptionKey;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A durable consumer whose attach fails on a store error leaves the
 * subscription as it was before the attach.
 */
@RunWith(Parameterized.class)
public class DurableSubscriptionFailedAttachTest {

    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("test.attach.topic");
    private static final String CLIENT_ID = "attach-client";
    private static final String SUBSCRIPTION = "attach-sub";

    @Parameterized.Parameters(name = "keepDurableSubsActive({0})")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][]{{Boolean.TRUE}, {Boolean.FALSE}});
    }

    private final boolean keepDurableSubsActive;
    private final FailingTopicStoreAdapter store = new FailingTopicStoreAdapter();

    private BrokerService brokerService;
    private TopicRegion topicRegion;

    public DurableSubscriptionFailedAttachTest(boolean keepDurableSubsActive) {
        this.keepDurableSubsActive = keepDurableSubsActive;
    }

    @Before
    public void setUp() throws Exception {
        brokerService = new BrokerService();
        brokerService.setBrokerName("attach-test");
        brokerService.setPersistent(false);
        brokerService.setPersistenceAdapter(store);
        brokerService.setKeepDurableSubsActive(keepDurableSubsActive);
        if (keepDurableSubsActive) {
            // a subscription that is kept active has its messages in memory, without
            // the cursor cache it reads them from the store when a consumer attaches
            brokerService.setDestinationPolicy(withoutCursorCache());
        }
        brokerService.setUseJmx(false);
        brokerService.setAdvisorySupport(false);
        brokerService.start();
        brokerService.waitUntilStarted();
        topicRegion = (TopicRegion) ((RegionBroker) brokerService.getRegionBroker()).getTopicRegion();
    }

    @After
    public void tearDown() throws Exception {
        store.recover();
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testCreateFailedByTheStoreLeavesNoSubscription() throws Exception {
        failAttach(FailingTopicStoreAdapter.EVERY_CALL);

        assertNoSubscriptionLeft();
    }

    @Test(timeout = 60000)
    public void testCreateFailedWhileStoringLeavesNoSubscription() throws Exception {
        failAttach(FailingTopicStoreAdapter.ADD_SUBSCRIPTION);

        assertNoSubscriptionLeft();
    }

    @Test(timeout = 60000)
    public void testSubscriptionCreatedAfterFailedCreateGetsItsMessages() throws Exception {
        failAttach(FailingTopicStoreAdapter.EVERY_CALL);

        attach(0);
        publish(3);
        assertEquals(3, attach(3));

        unsubscribe();
        assertNoSubscriptionLeft();
    }

    @Test(timeout = 60000)
    public void testFailedReattachLeavesSubscriptionInactive() throws Exception {
        attach(0);
        publish(3);
        failAttach(FailingTopicStoreAdapter.RECOVER_NEXT_MESSAGES);

        assertFalse(topicRegion.getDurableSubscriptions()
                .get(new SubscriptionKey(CLIENT_ID, SUBSCRIPTION)).isActive());
        assertEquals(3, attach(3));
        unsubscribe();
        assertTrue(topicRegion.getDurableSubscriptions().isEmpty());
    }

    private PolicyMap withoutCursorCache() {
        var cursor = new StorePendingDurableSubscriberMessageStoragePolicy();
        cursor.setUseCache(false);
        var entry = new PolicyEntry();
        entry.setPendingDurableSubscriberPolicy(cursor);
        var policies = new PolicyMap();
        policies.setDefaultEntry(entry);
        return policies;
    }

    private void assertNoSubscriptionLeft() throws Exception {
        assertTrue(topicRegion.getDurableSubscriptions().isEmpty());
        assertTrue(topicRegion.getSubscriptions().isEmpty());
        assertEquals(0, guardCount());
        assertEquals(0, consumerCount());
    }

    private void failAttach(String storeCall) throws Exception {
        store.fail(storeCall);
        try (var connection = createConnection()) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class, () -> session.createDurableSubscriber(TOPIC, SUBSCRIPTION));
        } finally {
            store.recover();
        }
    }

    // the close of the connection is synchronous, so the broker has removed the consumer on return
    private int attach(int expected) throws Exception {
        try (var connection = createConnection()) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            var consumer = session.createDurableSubscriber(TOPIC, SUBSCRIPTION);
            int received = 0;
            while (received < expected && consumer.receive(2000) != null) {
                received++;
            }
            return received;
        }
    }

    private void unsubscribe() throws Exception {
        try (var connection = createConnection()) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).unsubscribe(SUBSCRIPTION);
        }
    }

    private void publish(int count) throws Exception {
        try (var connection = createConnectionFactory().createConnection()) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            var producer = session.createProducer(TOPIC);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            for (int i = 0; i < count; i++) {
                producer.send(session.createTextMessage("message " + i));
            }
        }
    }

    private Connection createConnection() throws Exception {
        var connection = createConnectionFactory().createConnection();
        connection.setClientID(CLIENT_ID);
        connection.start();
        return connection;
    }

    private ActiveMQConnectionFactory createConnectionFactory() {
        var factory = new ActiveMQConnectionFactory("vm://attach-test?create=false");
        factory.setWatchTopicAdvisories(false);
        return factory;
    }

    private int guardCount() {
        final var guards = topicRegion.consumerChangeMutexMap;
        synchronized (guards) {
            return guards.size();
        }
    }

    private long consumerCount() throws Exception {
        return brokerService.getDestination(TOPIC).getDestinationStatistics().getConsumers().getCount();
    }
}
