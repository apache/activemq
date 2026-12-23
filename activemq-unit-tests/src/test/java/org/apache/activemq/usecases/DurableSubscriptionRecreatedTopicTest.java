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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.store.kahadb.KahaDBPersistenceAdapter;
import org.apache.activemq.test.annotations.ParallelTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A durable subscription stays registered when one of its topics is removed. When the topic is
 * created again, the subscription has to receive the messages that are sent to the new topic.
 */
@RunWith(Parameterized.class)
@Category(ParallelTest.class)
public class DurableSubscriptionRecreatedTopicTest {

    private static final String BROKER_NAME = "recreated-topic";
    private static final String CLIENT_ID = "client";
    private static final String SUBSCRIPTION = "subscription";
    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("recreated.one");
    private static final ActiveMQTopic OTHER_TOPIC = new ActiveMQTopic("recreated.two");
    private static final ActiveMQTopic WILDCARD = new ActiveMQTopic("recreated.>");

    @Parameterized.Parameters(name = "keepDurableSubsActive={0}")
    public static List<Object> parameters() {
        return Arrays.asList(true, false);
    }

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final boolean keepDurableSubsActive;
    private BrokerService broker;
    private ActiveMQConnectionFactory factory;

    public DurableSubscriptionRecreatedTopicTest(boolean keepDurableSubsActive) {
        this.keepDurableSubsActive = keepDurableSubsActive;
    }

    @Before
    public void startBroker() throws Exception {
        broker = new BrokerService();
        broker.setBrokerName(BROKER_NAME);
        broker.setKeepDurableSubsActive(keepDurableSubsActive);
        broker.setAdvisorySupport(false);
        broker.getManagementContext().setCreateConnector(false);
        KahaDBPersistenceAdapter adapter = new KahaDBPersistenceAdapter();
        adapter.setDirectory(temporaryFolder.getRoot());
        broker.setPersistenceAdapter(adapter);
        broker.start();
        broker.waitUntilStarted();
        factory = new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false");
        factory.setWatchTopicAdvisories(false);
    }

    @After
    public void stopBroker() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    private void restartBroker() throws Exception {
        stopBroker();
        startBroker();
    }

    @Test(timeout = 60000)
    public void testReturningSubscriber() throws Exception {
        subscribeAndReceive(TOPIC, TOPIC);
        send(TOPIC, "sent to the removed topic");
        removeTopic(TOPIC);

        assertReturningSubscriberReceives(TOPIC);
    }

    /** After a restart the subscription is known from the store only, until its client connects. */
    @Test(timeout = 60000)
    public void testReturningSubscriberAfterBrokerRestart() throws Exception {
        subscribeAndReceive(TOPIC, TOPIC);
        send(TOPIC, "sent to the removed topic");
        restartBroker();
        removeTopic(TOPIC);

        assertReturningSubscriberReceives(TOPIC);
    }

    @Test(timeout = 60000)
    public void testReturningWildcardSubscriber() throws Exception {
        subscribeAndReceive(WILDCARD, TOPIC, OTHER_TOPIC);
        send(TOPIC, "sent to the removed topic");
        send(OTHER_TOPIC, "kept");
        removeTopic(TOPIC);

        try (Connection connection = connect()) {
            MessageConsumer consumer = subscribe(connection, WILDCARD);
            assertEquals("the other topic keeps its messages", "kept", receive(consumer));
            send(TOPIC, "new topic");
            assertEquals("new topic", receive(consumer));
            send(OTHER_TOPIC, "other topic");
            assertEquals("other topic", receive(consumer));
            assertNull(consumer.receiveNoWait());
        }
        assertKeepsMessagesWhileOffline(WILDCARD, TOPIC);
    }

    @Test(timeout = 60000)
    public void testConnectedWildcardSubscriber() throws Exception {
        try (Connection connection = connect()) {
            MessageConsumer consumer = subscribe(connection, WILDCARD);
            send(TOPIC, "first");
            assertEquals("first", receive(consumer));
            removeTopic(TOPIC);

            send(TOPIC, "new topic");
            assertEquals("new topic", receive(consumer));
            assertEquals("consumers of the new topic", 1, consumerCount(TOPIC));
        }
        assertKeepsMessagesWhileOffline(WILDCARD, TOPIC);
    }

    /** A wildcard subscriber does not create topics, so a removed one must not come back with it. */
    @Test(timeout = 60000)
    public void testReturningSubscriberDoesNotRestoreTheTopic() throws Exception {
        subscribeAndReceive(WILDCARD, TOPIC, OTHER_TOPIC);
        removeTopic(TOPIC);
        subscribeAndReceive(WILDCARD, OTHER_TOPIC);

        assertEquals(Collections.singletonList(OTHER_TOPIC), topics());
        restartBroker();
        assertEquals("after a restart", Collections.singletonList(OTHER_TOPIC), topics());
    }

    @Test(timeout = 60000)
    public void testUnsubscribe() throws Exception {
        subscribeAndReceive(TOPIC, TOPIC);
        removeTopic(TOPIC);
        subscribeAndReceive(TOPIC, TOPIC);

        try (Connection connection = connect()) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).unsubscribe(SUBSCRIPTION);
        }
        assertEquals("consumers of the new topic", 0, consumerCount(TOPIC));
        assertEquals(0, broker.getAdminView().getInactiveDurableTopicSubscribers().length);
        restartBroker();
        assertEquals("after a restart", 0, broker.getAdminView().getInactiveDurableTopicSubscribers().length);
    }

    private void assertReturningSubscriberReceives(ActiveMQTopic topic) throws Exception {
        if (keepDurableSubsActive) {
            // Otherwise an offline subscription keeps nothing from a topic that is created before
            // its client is back, whether the topic existed before or not.
            send(topic, "sent while offline");
        }
        try (Connection connection = connect()) {
            MessageConsumer consumer = subscribe(connection, topic);
            if (keepDurableSubsActive) {
                assertEquals("sent while offline", receive(consumer));
            }
            send(topic, "new topic");
            assertEquals("new topic", receive(consumer));
            assertNull(consumer.receiveNoWait());
            assertEquals("consumers of the new topic", 1, consumerCount(topic));
            assertEquals(1, broker.getAdminView().getDurableTopicSubscribers().length);
            assertEquals(0, broker.getAdminView().getInactiveDurableTopicSubscribers().length);
        }
        assertKeepsMessagesWhileOffline(topic, topic);
    }

    /** The subscription is stored with the new topic, so it also survives a restart. */
    private void assertKeepsMessagesWhileOffline(ActiveMQTopic subscribed, ActiveMQTopic topic) throws Exception {
        send(topic, "before the restart");
        restartBroker();
        send(topic, "after the restart");
        try (Connection connection = connect()) {
            MessageConsumer consumer = subscribe(connection, subscribed);
            assertEquals("before the restart", receive(consumer));
            assertEquals("after the restart", receive(consumer));
            assertNull(consumer.receiveNoWait());
        }
    }

    private void subscribeAndReceive(ActiveMQTopic subscribed, ActiveMQTopic... topics) throws Exception {
        try (Connection connection = connect()) {
            MessageConsumer consumer = subscribe(connection, subscribed);
            for (ActiveMQTopic topic : topics) {
                send(topic, "first");
                assertEquals("first", receive(consumer));
            }
        }
    }

    private Connection connect() throws Exception {
        Connection connection = factory.createConnection();
        connection.setClientID(CLIENT_ID);
        connection.start();
        return connection;
    }

    private static MessageConsumer subscribe(Connection connection, ActiveMQTopic topic) throws Exception {
        return connection.createSession(false, Session.AUTO_ACKNOWLEDGE).createDurableSubscriber(topic, SUBSCRIPTION);
    }

    private static String receive(MessageConsumer consumer) throws Exception {
        Message message = consumer.receive(3000);
        return message == null ? null : ((TextMessage) message).getText();
    }

    private void send(ActiveMQTopic topic, String text) throws Exception {
        try (Connection connection = factory.createConnection()) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(topic);
            producer.send(session.createTextMessage(text));
        }
    }

    private void removeTopic(ActiveMQTopic topic) throws Exception {
        broker.getAdminView().removeTopic(topic.getPhysicalName());
        assertTrue("removed", !topics().contains(topic));
    }

    private List<ActiveMQDestination> topics() throws Exception {
        List<ActiveMQDestination> topics = new ArrayList<>();
        for (ActiveMQDestination destination : broker.getRegionBroker().getDestinations()) {
            if (destination.isTopic()) {
                topics.add(destination);
            }
        }
        return topics;
    }

    private long consumerCount(ActiveMQTopic topic) throws Exception {
        return broker.getDestination(topic).getDestinationStatistics().getConsumers().getCount();
    }
}
