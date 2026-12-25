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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.Arrays;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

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
import org.apache.activemq.broker.region.AbstractRegion;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.security.AuthenticationUser;
import org.apache.activemq.security.AuthorizationBroker;
import org.apache.activemq.security.AuthorizationEntry;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.DefaultAuthorizationMap;
import org.apache.activemq.security.SimpleAuthenticationPlugin;
import org.apache.activemq.store.DurableSubscriptionConflictException;
import org.apache.activemq.store.MessageRecoveryListener;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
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
    private final boolean keepDurableSubsActive;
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
        keepDurableSubsActive = reverseIdentities;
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
            // User1's record under the same key is not part of user2's subscription.
            session.unsubscribe(user2Subscription);
        }

        assertSubscription(user1Store.lookupSubscription(user1ClientId, user1Subscription));
        assertEquals(1, user1Store.getMessageCount(user1ClientId, user1Subscription));
        TopicMessageStore user2Store = adapter.createTopicMessageStore(user2Topic);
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
    public void testConflictingAttachmentCannotRecoverStoredMessages() throws Exception {
        ActiveMQTopic shared = new ActiveMQTopic("shared.topic");
        startBroker(false, keepDurableSubsActive);
        createSubscription("user1", user1ClientId, shared, user1Subscription);
        send("user1", user1ClientId, shared, "pending");
        stopBroker();
        startBroker(recoverIndex, keepDurableSubsActive);

        var topic = ((RegionBroker) broker.getRegionBroker()).getTopicRegion().getDestinationMap().get(shared);
        var consumers = topic.getDestinationStatistics().getConsumers();
        long originalConsumerCount = consumers.getCount();
        try (Connection connection = connect("user2", user2ClientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class, () -> session.createDurableSubscriber(shared, user2Subscription));
            assertEquals("Rejected attachment must not change the topic's consumer count",
                    originalConsumerCount, consumers.getCount());
            // A failed attempt must not register a phantom durable with a different destination.
            session.createDurableSubscriber(user2Topic, user2Subscription).close();
        }

        TopicMessageStore store = adapter.createTopicMessageStore(shared);
        SubscriptionInfo conflict = new SubscriptionInfo(user2ClientId, user2Subscription);
        conflict.setDestination(shared);
        assertThrows(DurableSubscriptionConflictException.class, () -> store.addSubscription(conflict, false));
        MessageRecoveryListener listener = mock(MessageRecoveryListener.class);
        assertThrows(DurableSubscriptionConflictException.class,
                () -> store.recoverSubscription(user2ClientId, user2Subscription, listener));
        assertThrows(DurableSubscriptionConflictException.class,
                () -> store.recoverNextMessages(user2ClientId, user2Subscription, 1, listener));
        verifyNoInteractions(listener);

        stopBroker();
        startBroker(recoverIndex, keepDurableSubsActive);
        try (Connection connection = connect("user1", user1ClientId)) {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (MessageConsumer consumer = session.createDurableSubscriber(shared, user1Subscription)) {
                TextMessage message = (TextMessage) consumer.receive(5000);
                assertNotNull("Original durable must retain its backlog", message);
                assertEquals("pending", message.getText());
            }
        }
    }

    @Test(timeout = 30000)
    public void testConflictingWildcardDoesNotBlockTopicCreation() throws Exception {
        ActiveMQTopic shared = new ActiveMQTopic("shared.topic");
        ActiveMQTopic other = new ActiveMQTopic("shared.other");
        startBroker(false, true);
        var skippedMatchWarned = new AtomicBoolean();
        var logger = (Logger) LogManager.getLogger(AbstractRegion.class);
        var appender = new AbstractAppender(getClass().getSimpleName(), null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                String message = event.getMessage().getFormattedMessage();
                if (event.getLevel() == Level.WARN && message.startsWith("Skipping durable subscription")
                        && message.contains("clientId " + user2ClientId + " and subscriptionName " + user2Subscription)
                        && message.contains(shared.getQualifiedName())) {
                    skippedMatchWarned.set(true);
                }
            }
        };
        appender.start();
        logger.addAppender(appender);
        try (Connection connection = connect("user2", user2ClientId)) {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (MessageConsumer consumer = session.createDurableSubscriber(new ActiveMQTopic("shared.>"),
                    user2Subscription)) {
                // Seed a stored subscription before the concrete topic is registered in the region.
                SubscriptionInfo original = new SubscriptionInfo(user1ClientId, user1Subscription);
                original.setDestination(shared);
                original.setSubscribedDestination(shared);
                adapter.createTopicMessageStore(shared).addSubscription(original, false);
                send("user1", user1ClientId, shared, "original");
                try (MessageProducer producer = session.createProducer(other)) {
                    producer.send(session.createTextMessage("wildcard"));
                }
                TextMessage received = (TextMessage) consumer.receive(5000);
                assertNotNull("Wildcard should still receive from non-conflicting topics", received);
                assertEquals("wildcard", received.getText());
                assertEquals(1, adapter.createTopicMessageStore(shared)
                        .getMessageCount(user1ClientId, user1Subscription));
                assertTrue("The skipped match should identify the durable and topic at WARN",
                        skippedMatchWarned.get());
            }
        } finally {
            logger.removeAppender(appender);
            appender.stop();
        }
    }

    @Test(timeout = 30000)
    public void testWildcardReconnectRetriesSkippedTopicWithCurrentReadAcl() throws Exception {
        var shared = new ActiveMQTopic("shared.retry");
        var wildcard = new ActiveMQTopic("shared.>");
        startBroker(false, keepDurableSubsActive);
        // Keep the topic store in use as the conflicting durable is removed.
        createSubscription("user1", user1ClientId, shared, "retained");
        createSubscription("user1", user1ClientId, shared, user1Subscription);
        createSubscription("user2", user2ClientId, wildcard, user2Subscription);

        // End the conflict without removing the topic from the broker.
        try (var connection = connect("user1", user1ClientId); var session = connection.createSession()) {
            session.unsubscribe(user1Subscription);
        }

        var authorization = (AuthorizationBroker) broker.getBroker().getAdaptor(AuthorizationBroker.class);
        var originalMap = authorization.getAuthorizationMap();
        var restrictedRead = authorization(shared, "user1").getReadACLs();
        authorization.setAuthorizationMap(new DefaultAuthorizationMap(Arrays.asList(authorization(wildcard, "user1,user2"))) {
            @Override
            public Set<Object> getReadACLs(ActiveMQDestination destination) {
                // Continue admitting the pattern itself, but revoke read access on this concrete topic.
                return shared.equals(destination) ? restrictedRead : super.getReadACLs(destination);
            }
        });
        createSubscription("user2", user2ClientId, wildcard, user2Subscription);
        assertNull("A reconnect must not attach to a skipped topic without read access",
                adapter.createTopicMessageStore(shared).lookupSubscription(user2ClientId, user2Subscription));

        authorization.setAuthorizationMap(originalMap);
        createSubscription("user2", user2ClientId, wildcard, user2Subscription);
        var sharedStore = adapter.createTopicMessageStore(shared);
        assertNotNull("Authorized reconnect must restore the durable record on the skipped topic",
                sharedStore.lookupSubscription(user2ClientId, user2Subscription));
        send("user1", user1ClientId, shared, "after retry");
        assertEquals(1, sharedStore.getMessageCount(user2ClientId, user2Subscription));
        try (var connection = connect("user2", user2ClientId); var session = connection.createSession();
             var consumer = session.createDurableConsumer(wildcard, user2Subscription)) {
            connection.start();
            var message = consumer.receive(5000);
            assertNotNull("The retried durable match must receive persistent messages", message);
            assertEquals("after retry", message.getBody(String.class));
        }
    }

    private void send(String user, String clientId, ActiveMQTopic topic, String text) throws Exception {
        try (Connection connection = connect(user, clientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(topic)) {
                producer.send(session.createTextMessage(text));
            }
        }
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
        startBroker(forceRecoverIndex, true);
    }

    private void startBroker(boolean forceRecoverIndex, boolean keepDurableSubsActive) throws Exception {
        broker = new BrokerService();
        broker.setKeepDurableSubsActive(keepDurableSubsActive);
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
                authorization(user1Topic, "user1"), authorization(user2Topic, "user2"),
                authorization(new ActiveMQTopic("shared.>"), "user1,user2"))))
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
