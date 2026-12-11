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
package org.apache.activemq.store.kahadb;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;

import java.util.Arrays;
import java.util.Collection;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.security.AuthenticationUser;
import org.apache.activemq.security.AuthorizationEntry;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.DefaultAuthorizationMap;
import org.apache.activemq.security.SimpleAuthenticationPlugin;
import org.apache.activemq.store.TopicMessageStore;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.rules.TemporaryFolder;

@RunWith(Parameterized.class)
public class DurableSubscriptionIdentityTest {

    @Parameterized.Parameters(name = "recoverIndex={0}, reverseIdentities={1}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] {
            {false, false}, {false, true}, {true, false}, {true, true}
        });
    }

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final boolean recoverIndex;
    private final String user1ClientId;
    private final String user1Subscription;
    private final String user2ClientId;
    private final String user2Subscription;
    private final ActiveMQTopic user1Topic = new ActiveMQTopic("user1.topic");
    private final ActiveMQTopic user2Topic = new ActiveMQTopic("user2.topic");
    private BrokerService broker;
    private KahaDBPersistenceAdapter adapter;
    private ActiveMQConnectionFactory factory;

    public DurableSubscriptionIdentityTest(boolean recoverIndex, boolean reverseIdentities) {
        this.recoverIndex = recoverIndex;
        user1ClientId = reverseIdentities ? "alpha" : "alpha:beta";
        user1Subscription = reverseIdentities ? "beta:gamma" : "gamma";
        user2ClientId = reverseIdentities ? "alpha:beta" : "alpha";
        user2Subscription = reverseIdentities ? "gamma" : "beta:gamma";
    }

    @After
    public void stopBroker() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testUnsubscribePreservesCollidingSubscriptionAcrossRecovery() throws Exception {
        startBroker(false);
        createSubscription("user1", user1ClientId, user1Topic, user1Subscription);
        createSubscription("user2", user2ClientId, user2Topic, user2Subscription);
        try (Connection connection = connect("user1", user1ClientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(user1Topic)) {
                producer.send(session.createTextMessage("retained"));
            }
        }

        // Load the original colon-keyed records from the existing index or journal.
        restartBroker();
        TopicMessageStore user1Store = adapter.createTopicMessageStore(user1Topic);
        assertThrows(IllegalArgumentException.class,
            () -> user1Store.deleteSubscription(user2ClientId, user2Subscription));
        user1Store.deleteSubscription("absent", "subscription");
        try (Connection connection = connect("user2", user2ClientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try {
                session.createConsumer(user1Topic);
                fail("User2 must not have read access to user1's topic");
            } catch (JMSSecurityException expected) {
            }
            var e = assertThrows(JMSException.class, () -> session.unsubscribe(user2Subscription));
            assertEquals("Stored durable subscription identity does not match deletion request",
                    e.getMessage());
        }

        assertSubscription(user1Store.lookupSubscription(user1ClientId, user1Subscription));
        assertEquals(1, user1Store.getMessageCount(user1ClientId, user1Subscription));
        TopicMessageStore user2Store = adapter.createTopicMessageStore(user2Topic);
        user2Store.deleteSubscription(user2ClientId, user2Subscription);
        assertNull(user2Store.lookupSubscription(user2ClientId, user2Subscription));

        // A rejected deletion must not be replayed after a restart or index rebuild.
        restartBroker();
        TopicMessageStore recoveredUser1Store = adapter.createTopicMessageStore(user1Topic);
        assertSubscription(recoveredUser1Store.lookupSubscription(user1ClientId, user1Subscription));
        assertEquals(1, recoveredUser1Store.getMessageCount(user1ClientId, user1Subscription));
        try (Connection connection = connect("user1", user1ClientId)) {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (MessageConsumer consumer = session.createDurableSubscriber(user1Topic, user1Subscription)) {
                TextMessage message = (TextMessage) consumer.receive(5000);
                assertNotNull("User1's pending message must survive", message);
                assertEquals("retained", message.getText());
            }
            session.unsubscribe(user1Subscription);
        }
        assertNull(recoveredUser1Store.lookupSubscription(user1ClientId, user1Subscription));
        restartBroker();
        assertNull(adapter.createTopicMessageStore(user1Topic)
            .lookupSubscription(user1ClientId, user1Subscription));
    }

    @Test(timeout = 30000)
    public void testTemporaryStoreRejectsCollidingAndAbsentDeletion() throws Exception {
        TempKahaDBStore store = new TempKahaDBStore();
        store.setDirectory(temporaryFolder.newFolder("temp-store"));
        store.start();
        try {
            TopicMessageStore topicStore = store.createTopicMessageStore(user1Topic);
            SubscriptionInfo info = new SubscriptionInfo();
            info.setClientId(user1ClientId);
            info.setSubscriptionName(user1Subscription);
            info.setDestination(user1Topic);
            topicStore.addSubscription(info, false);

            assertThrows(IllegalArgumentException.class,
                () -> topicStore.deleteSubscription(user2ClientId, user2Subscription));
            topicStore.deleteSubscription("absent", "subscription");
            assertSubscription(topicStore.lookupSubscription(user1ClientId, user1Subscription));
            topicStore.deleteSubscription(user1ClientId, user1Subscription);
            assertNull(topicStore.lookupSubscription(user1ClientId, user1Subscription));
            topicStore.deleteSubscription(user1ClientId, user1Subscription);
            assertNull(topicStore.lookupSubscription(user1ClientId, user1Subscription));
        } finally {
            store.stop();
        }
    }

    private void assertSubscription(SubscriptionInfo info) {
        assertNotNull(info);
        assertEquals(user1ClientId, info.getClientId());
        assertEquals(user1Subscription, info.getSubscriptionName());
    }

    private Connection connect(String user, String clientId) throws Exception {
        Connection connection = factory.createConnection(user, "password");
        connection.setClientID(clientId);
        return connection;
    }

    private void createSubscription(String user, String clientId, ActiveMQTopic topic, String name) throws Exception {
        try (Connection connection = connect(user, clientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createDurableSubscriber(topic, name).close();
        }
    }

    private void restartBroker() throws Exception {
        stopBroker();
        startBroker(recoverIndex);
    }

    private void startBroker(boolean forceRecoverIndex) throws Exception {
        broker = new BrokerService();
        broker.setBrokerName("subscription-identity");
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        adapter = new KahaDBPersistenceAdapter();
        adapter.setDirectory(temporaryFolder.getRoot());
        adapter.setCheckpointInterval(0);
        adapter.setCleanupInterval(0);
        adapter.setForceRecoverIndex(forceRecoverIndex);
        adapter.setEnableSubscriptionStatistics(true);
        broker.setPersistenceAdapter(adapter);
        broker.setPlugins(new BrokerPlugin[] {
            new SimpleAuthenticationPlugin(Arrays.asList(
                new AuthenticationUser("user1", "password", "user1"),
                new AuthenticationUser("user2", "password", "user2"))),
            new AuthorizationPlugin(new DefaultAuthorizationMap(Arrays.asList(
                authorization(user1Topic, "user1"), authorization(user2Topic, "user2"))))
        });
        broker.start();
        broker.waitUntilStarted();
        factory = new ActiveMQConnectionFactory("vm://subscription-identity?create=false");
        factory.setWatchTopicAdvisories(false);
    }

    private AuthorizationEntry authorization(ActiveMQTopic topic, String role) throws Exception {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setDestination(topic);
        entry.setRead(role);
        entry.setWrite(role);
        entry.setAdmin(role);
        return entry;
    }
}
