/*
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
package org.apache.activemq.security;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.JMSSecurityException;
import jakarta.jms.TextMessage;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.AbstractRegion;
import org.apache.activemq.broker.region.DestinationFilter;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.Topic;
import org.apache.activemq.broker.region.TopicRegion;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.util.SubscriptionKey;
import org.apache.activemq.util.Wait;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class LiveDurableTopicAuthorizationTest {
    private static final ActiveMQTopic PATTERN = new ActiveMQTopic("events.*");
    private static final ActiveMQTopic READABLE = new ActiveMQTopic("events.readable");
    private static final ActiveMQTopic RESTRICTED = new ActiveMQTopic("events.restricted");
    private static final String CLIENT_ID = "durable-client";
    private static final String SUBSCRIPTION = "durable";

    @Parameterized.Parameters(name = "keepDurableSubsActive={0}")
    public static Object[] keepActiveModes() {
        return new Object[] {true, false};
    }

    private final boolean keepActive;
    private BrokerService broker;
    private ActiveMQConnectionFactory factory;

    public LiveDurableTopicAuthorizationTest(boolean keepActive) {
        this.keepActive = keepActive;
    }

    @Before
    public void startBroker() throws Exception {
        broker = new BrokerService();
        broker.setBrokerName(getClass().getSimpleName() + "-" + keepActive);
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.setKeepDurableSubsActive(keepActive);
        broker.setPlugins(new BrokerPlugin[] {
            new SimpleAuthenticationPlugin(List.of(new AuthenticationUser("admin", "password", "admin"),
                    new AuthenticationUser("reader", "password", "reader"),
                    new AuthenticationUser("writer", "password", "writer"))),
            new AuthorizationPlugin(authorizationMap("reader"))
        });
        broker.start();
        broker.waitUntilStarted();
        factory = new ActiveMQConnectionFactory(broker.getVmConnectorURI());
        factory.setWatchTopicAdvisories(false);
        factory.setAlwaysSyncSend(true);
    }

    @After
    public void stopBroker() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
    }

    @Test(timeout = 15_000)
    public void newTopicsUseTheLiveSubscriberReadAcl() throws Exception {
        try (var connection = factory.createConnection("reader", "password")) {
            connection.setClientID(CLIENT_ID);
            connection.start();
            try (var session = connection.createSession();
                 var consumer = session.createDurableConsumer(PATTERN, SUBSCRIPTION)) {
                publish("admin", RESTRICTED);
                var restricted = broker.getRegionBroker().getDestinationMap(RESTRICTED).get(RESTRICTED);
                assertNotNull("Topic creation must succeed even when the subscriber is denied", restricted);
                assertTrue("The denied wildcard consumer must not be attached", restricted.getConsumers().isEmpty());

                publish("writer", READABLE);
                var message = (TextMessage) consumer.receive(2_000);
                assertNotNull("An authorized subscriber must receive from the new topic", message);
                assertEquals(READABLE, message.getJMSDestination());
            }
        }
    }

    @Test(timeout = 15_000)
    public void writerWithoutAdminPermissionCannotCreateTopic() throws Exception {
        var acl = entry(READABLE, "reader", "writer");
        acl.setAdmin("admin");
        var authorization = (AuthorizationBroker) broker.getBroker().getAdaptor(AuthorizationBroker.class);
        authorization.setAuthorizationMap(new DefaultAuthorizationMap(List.of(acl)));

        try (var connection = factory.createConnection("writer", "password");
             var session = connection.createSession(); var producer = session.createProducer(null)) {
            var denied = assertThrows(JMSSecurityException.class,
                    () -> producer.send(READABLE, session.createTextMessage("before creation")));
            assertTrue(denied.getMessage().contains("not authorized to create"));
            assertNull(broker.getRegionBroker().getDestinationMap(READABLE).get(READABLE));

            broker.getDestination(READABLE);
            producer.send(READABLE, session.createTextMessage("after creation"));
        }
    }

    @Test(timeout = 15_000)
    public void exactTopicDenialSkipsDurableInFirstPass() throws Exception {
        assertExactTopicDenial(false);
    }

    @Test(timeout = 15_000)
    public void exactTopicDenialSkipsDurableWhenFirstPassMissesIt() throws Exception {
        assertExactTopicDenial(true);
    }

    private void assertExactTopicDenial(boolean skipFirstPass) throws Exception {
        var key = new SubscriptionKey(CLIENT_ID, SUBSCRIPTION);
        var warnings = new AtomicInteger();
        var logger = (Logger) LogManager.getLogger(AbstractRegion.class);
        var appender = new AbstractAppender(getClass().getSimpleName(), null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                String message = event.getMessage().getFormattedMessage();
                if (event.getLevel() == Level.WARN && message.contains(key.toString())
                        && message.contains("User reader is not authorized to read from: " + READABLE)) {
                    warnings.incrementAndGet();
                }
            }
        };
        appender.start();
        logger.addAppender(appender);
        try (var connection = factory.createConnection("reader", "password")) {
            broker.getDestination(READABLE);
            connection.setClientID(CLIENT_ID);
            connection.start();
            try (var session = connection.createSession()) {
                try (var consumer = session.createDurableConsumer(READABLE, SUBSCRIPTION)) {
                    var root = broker.getBroker();
                    var regionBroker = (RegionBroker) root.getAdaptor(RegionBroker.class);
                    var topicRegion = (TopicRegion) regionBroker.getTopicRegion();
                    var durable = topicRegion.getDurableSubscription(key);
                    root.removeDestination(broker.getAdminConnectionContext(), READABLE, -1);
                    var authorization = (AuthorizationBroker) root.getAdaptor(AuthorizationBroker.class);
                    authorization.setAuthorizationMap(authorizationMap("admin"));

                    var subscriptions = topicRegion.getSubscriptions();
                    var consumerId = durable.getConsumerInfo().getConsumerId();
                    if (skipFirstPass) {
                        // Exercise TopicRegion's fallback without removing the durable itself.
                        subscriptions.remove(consumerId);
                    }
                    try {
                        assertTrue("The exact-topic durable must still be online", durable.isActive());
                        broker.getDestination(READABLE);
                        var recreated = regionBroker.getDestinationMap(READABLE).get(READABLE);
                        assertNotNull("The topic must be registered despite the denial", recreated);
                        assertTrue("The denied exact-topic durable must not attach", recreated.getConsumers().isEmpty());
                        assertEquals("The denial should be warned once", 1, warnings.get());
                    } finally {
                        if (skipFirstPass) {
                            subscriptions.put(consumerId, durable);
                        }
                    }
                }
                assertThrows(JMSSecurityException.class, () -> session.createDurableConsumer(READABLE, SUBSCRIPTION));
            }
        } finally {
            logger.removeAppender(appender);
            appender.stop();
        }
    }

    @Test(timeout = 15_000)
    public void writerWithoutReadPermissionCanRecreateTopicWithOfflineDurable() throws Exception {
        assertOfflineDurableDoesNotBlockCreation(false);
    }

    @Test(timeout = 15_000)
    public void writerWithoutReadPermissionCanRecreateTopicWithOfflineDurableInFallback() throws Exception {
        assertOfflineDurableDoesNotBlockCreation(true);
    }

    private void assertOfflineDurableDoesNotBlockCreation(boolean skipFirstPass) throws Exception {
        broker.getDestination(READABLE);
        var key = new SubscriptionKey(CLIENT_ID, SUBSCRIPTION);
        var root = broker.getBroker();
        var regionBroker = (RegionBroker) root.getAdaptor(RegionBroker.class);
        var topicRegion = (TopicRegion) regionBroker.getTopicRegion();
        try (var connection = factory.createConnection("reader", "password")) {
            connection.setClientID(CLIENT_ID);
            try (var session = connection.createSession()) {
                session.createDurableConsumer(READABLE, SUBSCRIPTION).close();
                var durable = topicRegion.getDurableSubscription(key);
                assertTrue("The broker must process the durable close before recreating the topic",
                        Wait.waitFor(() -> durable.getOfflineTimestamp() != -1, 5_000, 10));
                root.removeDestination(broker.getAdminConnectionContext(), READABLE, -1);
                var authorization = (AuthorizationBroker) root.getAdaptor(AuthorizationBroker.class);
                authorization.setAuthorizationMap(authorizationMap("admin"));

                var subscriptions = topicRegion.getSubscriptions();
                var consumerId = durable.getConsumerInfo().getConsumerId();
                if (skipFirstPass) {
                    subscriptions.remove(consumerId);
                }
                try {
                    publish("writer", READABLE);
                    var recreated = regionBroker.getDestinationMap(READABLE).get(READABLE);
                    assertNotNull("A creator with write and admin permissions does not need read access", recreated);
                    var topic = ((DestinationFilter) recreated).getAdaptor(Topic.class);
                    assertNull("The denied offline durable must not attach", topic.getDurableTopicSubs().get(key));
                    assertThrows(JMSSecurityException.class, () -> session.createDurableConsumer(READABLE, SUBSCRIPTION));
                } finally {
                    if (skipFirstPass) {
                        subscriptions.put(consumerId, durable);
                    }
                }
            }
        }
    }

    @Test(timeout = 15_000)
    public void deniedNonDurableSubscriberDoesNotBlockTopicCreation() throws Exception {
        broker.getDestination(READABLE);
        try (var connection = factory.createConnection("reader", "password");
             var session = connection.createSession(); var consumer = session.createConsumer(READABLE)) {
            var root = broker.getBroker();
            root.removeDestination(broker.getAdminConnectionContext(), READABLE, -1);
            var authorization = (AuthorizationBroker) root.getAdaptor(AuthorizationBroker.class);
            authorization.setAuthorizationMap(authorizationMap("admin"));

            publish("writer", READABLE);
            var recreated = broker.getRegionBroker().getDestinationMap(READABLE).get(READABLE);
            assertNotNull("Topic creation must succeed despite the subscriber's read denial", recreated);
            assertTrue("The denied subscriber must not attach", recreated.getConsumers().isEmpty());
        }
    }

    private void publish(String user, ActiveMQTopic topic) throws Exception {
        try (var connection = factory.createConnection(user, "password");
             var session = connection.createSession(); var producer = session.createProducer(topic)) {
            producer.send(session.createTextMessage(topic.getPhysicalName()));
        }
    }

    private static DefaultAuthorizationMap authorizationMap(String readableRole) throws Exception {
        return new DefaultAuthorizationMap(List.of(entry(READABLE, readableRole, "writer"),
                entry(RESTRICTED, "admin", "admin")));
    }

    private static AuthorizationEntry entry(ActiveMQTopic topic, String reader, String writer) throws Exception {
        var entry = new AuthorizationEntry();
        entry.setDestination(topic);
        entry.setRead(reader);
        entry.setWrite(writer);
        entry.setAdmin(writer);
        return entry;
    }
}
