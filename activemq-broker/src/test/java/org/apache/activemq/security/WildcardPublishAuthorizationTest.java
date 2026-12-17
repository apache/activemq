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

import java.util.List;
import java.util.Set;

import javax.jms.Connection;
import javax.jms.Destination;
import javax.jms.JMSSecurityException;
import javax.jms.Session;
import javax.jms.TextMessage;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.filter.DestinationMap;
import org.apache.activemq.jaas.GroupPrincipal;
import org.junit.After;
import org.junit.Test;

public class WildcardPublishAuthorizationTest {
    private BrokerService broker;
    private ActiveMQConnectionFactory factory;

    private static List<AuthorizationEntry> entries() throws Exception {
        return List.of(
                entry(ActiveMQDestination.QUEUE_TYPE, ">", "operators"),
                entry(ActiveMQDestination.QUEUE_TYPE, "orders.eu.>", "europe"),
                entry(ActiveMQDestination.QUEUE_TYPE, "orders.us.>", "america"),
                entry(ActiveMQDestination.QUEUE_TYPE, "orders.eu.audit", "auditors"),
                entry(ActiveMQDestination.TOPIC_TYPE, ">", "operators"),
                entry(ActiveMQDestination.TOPIC_TYPE, "orders.eu.>", "europe"),
                entry(ActiveMQDestination.TOPIC_TYPE, "VirtualTopic.eu.>", "europe"),
                entry(ActiveMQDestination.QUEUE_TYPE, "updates.*", "europe"),
                entry(ActiveMQDestination.QUEUE_TYPE, "updates.*.*.>", "extended"));
    }

    private void startBroker() throws Exception {
        startBroker(new DefaultAuthorizationMap(List.copyOf(entries())));
    }

    private void startBroker(AuthorizationMap map) throws Exception {
        SimpleAuthenticationPlugin authentication = new SimpleAuthenticationPlugin(List.of(
                new AuthenticationUser("writer", "password", "europe,extended"),
                new AuthenticationUser("regional-writer", "password", "europe,america"),
                new AuthenticationUser("operator", "password", "operators")));

        broker = new BrokerService();
        broker.setBrokerName("wildcard-publish-authorization");
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.setPlugins(new BrokerPlugin[] {new AuthorizationPlugin(map), authentication});
        broker.start();
        broker.waitUntilStarted();

        factory = new ActiveMQConnectionFactory("vm://wildcard-publish-authorization?create=false");
        factory.setWatchTopicAdvisories(false);
        factory.setAlwaysSyncSend(true);
    }

    @After
    public void tearDown() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test
    public void standaloneCustomMapKeepsItsWildcardRulesAndCanRefuseAComposite() throws Exception {
        startBroker(new AuthorizationMap() {
            private final Set<?> writers = Set.of(new GroupPrincipal("europe"));

            @Override
            public Set<?> getWriteACLs(ActiveMQDestination destination) {
                switch (destination.getPhysicalName()) {
                    case "custom.*.jobs":
                    case "custom.*.audit":
                    case "custom.log":
                    case "custom.*.audit,custom.log":
                        return writers;
                    default:
                        return Set.of();
                }
            }

            @Override
            public Set<?> getAdminACLs(ActiveMQDestination destination) {
                return writers;
            }

            @Override
            public Set<?> getReadACLs(ActiveMQDestination destination) {
                return writers;
            }

            @Override
            public Set<?> getTempDestinationAdminACLs() {
                return Set.of();
            }

            @Override
            public Set<?> getTempDestinationReadACLs() {
                return Set.of();
            }

            @Override
            public Set<?> getTempDestinationWriteACLs() {
                return Set.of();
            }
        });

        assertQueueDelivery("writer", "custom.*.jobs", "custom.eu.jobs");
        assertQueueDelivery("writer", "custom.*.audit,custom.log", "custom.eu.audit");
        try (Connection connection = factory.createConnection("writer", "password")) {
            Session session = connection.createSession();
            var composite = session.createQueue("custom.*.jobs,custom.log");
            assertThrows(JMSSecurityException.class, () -> session.createProducer(composite));
        }
    }

    @Test
    public void builtInSubclassKeepsItsRestrictionsAndInheritsWildcardCoverage() throws Exception {
        startBroker(new DefaultAuthorizationMap(List.copyOf(entries())) {
            @Override
            public Set<Object> getWriteACLs(ActiveMQDestination destination) {
                return "orders.eu.*".equals(destination.getPhysicalName()) ? Set.of() : super.getWriteACLs(destination);
            }
        });

        try (Connection connection = factory.createConnection("writer", "password")) {
            Session session = connection.createSession();
            var producer = session.createProducer(null);
            for (String name : List.of("orders.*.ready", "orders.eu.*")) {
                var queue = session.createQueue(name);
                assertThrows(JMSSecurityException.class, () -> session.createProducer(queue));
                assertThrows(JMSSecurityException.class, () -> producer.send(queue, session.createMessage()));
            }
        }
        assertQueueDelivery("writer", "orders.eu.>", "orders.eu.jobs");
    }

    @Test
    public void rejectsPublishBeyondWriteGrants() throws Exception {
        startBroker();
        try (Connection connection = factory.createConnection("writer", "password")) {
            Session session = connection.createSession();
            var producer = session.createProducer(null);
            for (String name : List.of("orders.*.ready", "orders.eu.ready,orders.*.ready", "orders.>")) {
                var destination = session.createQueue(name);
                assertThrows(JMSSecurityException.class, () -> session.createProducer(destination));
                assertThrows(JMSSecurityException.class, () -> producer.send(destination, session.createMessage()));
            }
        }
    }

    @Test
    public void simpleMapRequiresOneCoveringWriteGrant() throws Exception {
        startSimpleMapBroker();

        assertQueueDelivery("writer", "orders.eu.*", "orders.eu.ready");
        assertQueueDelivery("writer", "public.*", "public.ready");
        try (Connection connection = factory.createConnection("writer", "password")) {
            Session session = connection.createSession();
            var producer = session.createProducer(null);
            var destination = session.createQueue("orders.*.ready");
            assertThrows(JMSSecurityException.class, () -> producer.send(destination, session.createMessage()));
        }
    }

    @Test
    public void simpleMapRequiresWritePermissionOnEveryConcreteCompositeChild() throws Exception {
        startSimpleMapBroker();
        try (Connection restricted = factory.createConnection("writer", "password");
             Connection regional = factory.createConnection("regional-writer", "password")) {
            regional.start();
            Session writerSession = restricted.createSession();
            Session regionalSession = regional.createSession();
            var eu = regionalSession.createConsumer(regionalSession.createQueue("orders.eu.ready"));
            var us = regionalSession.createConsumer(regionalSession.createQueue("orders.us.ready"));
            var composite = writerSession.createQueue("orders.eu.ready,orders.us.ready");
            var anonymous = writerSession.createProducer(null);

            assertThrows(JMSSecurityException.class, () -> writerSession.createProducer(composite));
            assertThrows(JMSSecurityException.class, () -> anonymous.send(composite, writerSession.createTextMessage("denied")));
            assertNull(eu.receive(200));
            assertNull(us.receive(200));

            // The producer has a different grant for each child, not a common role.
            var producer = regionalSession.createProducer(composite);
            producer.send(regionalSession.createTextMessage("allowed"));
            for (var consumer : List.of(eu, us)) {
                TextMessage message = (TextMessage) consumer.receive(2000);
                assertNotNull(message);
                assertEquals("allowed", message.getText());
            }
        }
    }

    private void startSimpleMapBroker() throws Exception {
        DestinationMap acls = new DestinationMap();
        acls.put(new ActiveMQQueue("orders.eu.>"), new GroupPrincipal("europe"));
        acls.put(new ActiveMQQueue("orders.us.>"), new GroupPrincipal("america"));
        acls.put(new ActiveMQQueue("public.>"),
                DefaultAuthorizationMap.createGroupPrincipal("*", DefaultAuthorizationMap.DEFAULT_GROUP_CLASS));
        startBroker(new SimpleAuthorizationMap(acls, acls, acls));
    }

    @Test
    public void wildcardCompositeStillRequiresACommonRole() throws Exception {
        startBroker();
        try (Connection connection = factory.createConnection("regional-writer", "password")) {
            Session session = connection.createSession();
            var producer = session.createProducer(null);
            var europe = session.createQueue("orders.eu.>");
            var america = session.createQueue("orders.us.ready");
            var composite = session.createQueue("orders.eu.>,orders.us.ready");

            producer.send(europe, session.createMessage());
            producer.send(america, session.createMessage());
            assertThrows(JMSSecurityException.class, () -> session.createProducer(composite));
            assertThrows(JMSSecurityException.class, () -> producer.send(composite, session.createMessage()));
        }

        assertQueueDelivery("operator", "orders.eu.>,orders.us.audit", "orders.us.audit");
    }

    @Test
    public void coveredQueuePatternsDeliverToLaterConcreteSubscribers() throws Exception {
        startBroker();
        assertQueueDelivery("writer", "orders.eu.>", "orders.eu.audit");
        assertQueueDelivery("writer", "orders.eu.*", "orders.eu.ready");
        assertQueueDelivery("operator", "orders.*.ready", "orders.us.ready");
    }

    @Test
    public void splitGrantsDoNotAuthorizeABroaderPublish() throws Exception {
        startBroker();
        try (Connection connection = factory.createConnection("writer", "password")) {
            Session session = connection.createSession();
            var destination = session.createQueue("updates.*.>");
            var producer = session.createProducer(null);
            assertThrows(JMSSecurityException.class, () -> session.createProducer(destination));
            assertThrows(JMSSecurityException.class, () -> producer.send(destination, session.createMessage()));
        }

        assertQueueDelivery("writer", "updates.*", "updates.eu");
        assertQueueDelivery("writer", "updates.*.*.>", "updates.eu.ready");
    }

    @Test
    public void coveredTopicPatternStillDeliversToMatchingSubscriber() throws Exception {
        startBroker();
        try (Connection connection = factory.createConnection("writer", "password")) {
            connection.start();
            Session session = connection.createSession();
            var producer = session.createProducer(session.createTopic("orders.eu.>"));
            producer.send(session.createTextMessage("before subscription"));
            var consumer = session.createConsumer(session.createTopic("orders.eu.ready"));
            producer.send(session.createTextMessage("after subscription"));
            TextMessage message = (TextMessage) consumer.receive(2000);
            assertNotNull(message);
            assertEquals("after subscription", message.getText());
        }
    }

    /** The consumers are there first: a wildcard subscriber of the topic, and the queue of a virtual topic. */
    @Test
    public void topicPublishBeyondWriteGrantsReachesNoConsumer() throws Exception {
        startBroker();
        assertTopicPublish("orders.*.ready", false, session -> session.createTopic("orders.us.>"));
        assertTopicPublish("orders.eu.*", true, session -> session.createTopic("orders.eu.>"));
        assertTopicPublish("VirtualTopic.*.ready", false, session -> session.createQueue("Consumer.app.VirtualTopic.us.ready"));
        assertTopicPublish("VirtualTopic.eu.*", true, session -> session.createQueue("Consumer.app.VirtualTopic.eu.ready"));
    }

    private void assertTopicPublish(String pattern, boolean allowed, ConsumerDestination consumerDestination) throws Exception {
        try (Connection consumerConnection = factory.createConnection("operator", "password");
             Connection connection = factory.createConnection("writer", "password")) {
            consumerConnection.start();
            Session consumerSession = consumerConnection.createSession();
            var consumer = consumerSession.createConsumer(consumerDestination.create(consumerSession));
            Session session = connection.createSession();
            var producer = session.createProducer(null);
            var topic = session.createTopic(pattern);
            if (allowed) {
                producer.send(topic, session.createMessage());
                assertNotNull(pattern, consumer.receive(2000));
            } else {
                assertThrows(JMSSecurityException.class, () -> producer.send(topic, session.createMessage()));
                assertNull(pattern, consumer.receive(200));
            }
        }
    }

    private interface ConsumerDestination {
        Destination create(Session session) throws Exception;
    }

    private void assertQueueDelivery(String user, String pattern, String concrete) throws Exception {
        try (Connection connection = factory.createConnection(user, "password")) {
            connection.start();
            Session session = connection.createSession();
            var producer = session.createProducer(session.createQueue(pattern));
            producer.send(session.createTextMessage(concrete));
            var consumer = session.createConsumer(session.createQueue(concrete));
            TextMessage message = (TextMessage) consumer.receive(2000);
            assertNotNull(message);
            assertEquals(concrete, message.getText());
        }
    }

    private static AuthorizationEntry entry(byte type, String pattern, String role) throws Exception {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setDestination(ActiveMQDestination.createDestination(pattern, type));
        entry.setAdmin(role);
        entry.setRead(role);
        entry.setWrite(role);
        return entry;
    }
}
