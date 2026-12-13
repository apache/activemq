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

import java.util.Arrays;
import java.util.Collection;

import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.policy.FilePendingDurableSubscriberMessageStoragePolicy;
import org.apache.activemq.broker.region.policy.PendingDurableSubscriberMessageStoragePolicy;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.broker.region.policy.StorePendingDurableSubscriberMessageStoragePolicy;
import org.apache.activemq.broker.region.policy.VMPendingDurableSubscriberMessageStoragePolicy;
import org.apache.activemq.command.ActiveMQTopic;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A durable subscription with a cursor from the destination policy gets its
 * messages, also when the broker does not keep durable subscriptions active.
 */
@RunWith(Parameterized.class)
public class DurableSubscriptionCursorPolicyTest {

    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("test.cursor.policy.topic");
    private static final String SUBSCRIPTION = "cursor-policy-sub";

    @Parameterized.Parameters(name = "{0}, keepDurableSubsActive({2})")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][]{
            {"storeCursor", new StorePendingDurableSubscriberMessageStoragePolicy(), Boolean.FALSE},
            {"vmCursor", new VMPendingDurableSubscriberMessageStoragePolicy(), Boolean.FALSE},
            {"fileCursor", new FilePendingDurableSubscriberMessageStoragePolicy(), Boolean.FALSE},
            {"storeCursor", new StorePendingDurableSubscriberMessageStoragePolicy(), Boolean.TRUE},
            {"vmCursor", new VMPendingDurableSubscriberMessageStoragePolicy(), Boolean.TRUE},
            {"fileCursor", new FilePendingDurableSubscriberMessageStoragePolicy(), Boolean.TRUE}});
    }

    private final PendingDurableSubscriberMessageStoragePolicy cursorPolicy;
    private final boolean keepDurableSubsActive;

    private BrokerService brokerService;

    public DurableSubscriptionCursorPolicyTest(String name, PendingDurableSubscriberMessageStoragePolicy cursorPolicy,
            boolean keepDurableSubsActive) {
        this.cursorPolicy = cursorPolicy;
        this.keepDurableSubsActive = keepDurableSubsActive;
    }

    @Before
    public void setUp() throws Exception {
        var entry = new PolicyEntry();
        entry.setPendingDurableSubscriberPolicy(cursorPolicy);
        var policies = new PolicyMap();
        policies.setDefaultEntry(entry);

        brokerService = new BrokerService();
        brokerService.setBrokerName("cursor-policy-test");
        brokerService.setPersistent(false);
        brokerService.setDestinationPolicy(policies);
        brokerService.setKeepDurableSubsActive(keepDurableSubsActive);
        brokerService.setUseJmx(false);
        brokerService.setAdvisorySupport(false);
        brokerService.start();
        brokerService.waitUntilStarted();
    }

    @After
    public void tearDown() throws Exception {
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testMessagesSentWhileAttachedAreDelivered() throws Exception {
        try (var connection = createConnection()) {
            var consumer = createSubscriber(connection);
            publish(3);
            assertEquals(3, receive(consumer, 3));
        }
    }

    @Test(timeout = 60000)
    public void testMessagesSentWhileDetachedAreDelivered() throws Exception {
        try (var connection = createConnection()) {
            createSubscriber(connection);
        }
        publish(3);

        try (var connection = createConnection()) {
            assertEquals(3, receive(createSubscriber(connection), 3));
        }
    }

    @Test(timeout = 60000)
    public void testMessagesAreDeliveredOverSeveralReattaches() throws Exception {
        try (var connection = createConnection()) {
            createSubscriber(connection);
        }
        for (int round = 0; round < 3; round++) {
            publish(2);
            try (var connection = createConnection()) {
                var consumer = createSubscriber(connection);
                assertEquals(2, receive(consumer, 2));
                publish(1);
                assertEquals(1, receive(consumer, 1));
            }
        }
    }

    private MessageConsumer createSubscriber(Connection connection) throws Exception {
        return connection.createSession(false, Session.AUTO_ACKNOWLEDGE).createDurableSubscriber(TOPIC, SUBSCRIPTION);
    }

    private int receive(MessageConsumer consumer, int expected) throws Exception {
        int received = 0;
        while (received < expected && consumer.receive(2000) != null) {
            received++;
        }
        return received;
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
        connection.setClientID("cursor-policy-client");
        connection.start();
        return connection;
    }

    private ActiveMQConnectionFactory createConnectionFactory() {
        var factory = new ActiveMQConnectionFactory("vm://cursor-policy-test?create=false");
        factory.setWatchTopicAdvisories(false);
        return factory;
    }
}
