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
package org.apache.activemq.security;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;

import javax.jms.Connection;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.JMSSecurityException;
import javax.jms.MessageConsumer;
import javax.jms.Session;
import javax.jms.TemporaryQueue;
import javax.jms.TextMessage;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTempQueue;
import org.apache.activemq.command.ActiveMQTempTopic;
import org.apache.activemq.command.ActiveMQTopic;
import org.junit.After;
import org.junit.Test;

/** Sends to composites on a running broker, see {@link CompositeWriteAuthorizationModelTest} for many combinations. */
public class CompositeWriteAuthorizationTest {

    private BrokerService broker;
    private ActiveMQConnectionFactory factory;

    private void startBroker(AuthorizationMap map) throws Exception {
        broker = new BrokerService();
        broker.setBrokerName("composite-write-authorization");
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setPlugins(new BrokerPlugin[] {new AuthorizationPlugin(map), new SimpleAuthenticationPlugin(List.of(
                new AuthenticationUser("user", "password", "users"),
                new AuthenticationUser("accountant", "password", "users,accounting")))});
        broker.start();
        broker.waitUntilStarted();

        factory = new ActiveMQConnectionFactory("vm://composite-write-authorization?create=false");
        factory.setAlwaysSyncSend(true);
        // With the advisories the client itself refuses a temporary destination that it does not know.
        factory.setWatchTopicAdvisories(false);
    }

    @After
    public void tearDown() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    private static DefaultAuthorizationMap authorizationMap(String temporaryWriters) throws Exception {
        TempDestinationAuthorizationEntry temporary = new TempDestinationAuthorizationEntry();
        temporary.setRead("*");
        temporary.setAdmin("*");
        temporary.setWrite(temporaryWriters);
        DefaultAuthorizationMap map = new DefaultAuthorizationMap(List.of(
                entry(new ActiveMQQueue("payments"), "accounting"),
                entry(new ActiveMQTopic("payments"), "accounting"),
                entry(new ActiveMQQueue("public.>"), "users,accounting"),
                entry(new ActiveMQTopic("ActiveMQ.Advisory.>"), "*")));
        map.setTempDestinationAuthorizationEntry(temporary);
        return map;
    }

    private static AuthorizationEntry entry(ActiveMQDestination destination, String roles) throws Exception {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setDestination(destination);
        entry.setRead(roles);
        entry.setWrite(roles);
        entry.setAdmin(roles);
        return entry;
    }

    @Test
    public void temporaryCompositeReachesOnlyDestinationsThatTheUserCanWriteTo() throws Exception {
        // The legacy composite ACL intersection also requires a common role across its children.
        startBroker(authorizationMap("users,accounting"));
        assertTemporaryCompositeReachesOnlyDestinationsThatTheUserCanWriteTo();
    }

    @Test
    public void temporaryCompositeWithACustomMapReachesOnlyDestinationsThatTheUserCanWriteTo() throws Exception {
        startBroker(new CompositeWriteAuthorizationModelTest.DelegatingAuthorizationMap(authorizationMap("users,accounting")));
        assertTemporaryCompositeReachesOnlyDestinationsThatTheUserCanWriteTo();
    }

    private void assertTemporaryCompositeReachesOnlyDestinationsThatTheUserCanWriteTo() throws Exception {
        try (Connection accountant = factory.createConnection("accountant", "password")) {
            accountant.start();
            Session session = accountant.createSession();
            MessageConsumer payments = session.createConsumer(session.createQueue("payments"));
            MessageConsumer paymentsTopic = session.createConsumer(session.createTopic("payments"));
            MessageConsumer publicQueue = session.createConsumer(session.createQueue("public.notes"));

            for (String name : List.of("queue://payments,", "queue://payments,queue://public.notes", "topic://payments,")) {
                assertRefused(new ActiveMQTempQueue(name));
                assertRefused(new ActiveMQTempTopic(name));
            }
            assertNull(payments.receive(200));
            assertNull(paymentsTopic.receive(200));
            assertNull(publicQueue.receive(200));

            send("accountant", new ActiveMQTempQueue("queue://payments,queue://public.notes"));
            assertReceived(payments);
            assertReceived(publicQueue);
            send("user", new ActiveMQTempQueue("queue://public.notes,"));
            assertReceived(publicQueue);
        }
    }

    @Test
    public void compositeReachesATemporaryQueueOnlyWithItsWritePermission() throws Exception {
        startBroker(authorizationMapWithDefaultEntry());
        assertCompositeReachesATemporaryQueueOnlyWithItsWritePermission();
    }

    @Test
    public void compositeWithACustomMapReachesATemporaryQueueOnlyWithItsWritePermission() throws Exception {
        startBroker(new CompositeWriteAuthorizationModelTest.DelegatingAuthorizationMap(authorizationMapWithDefaultEntry()));
        assertCompositeReachesATemporaryQueueOnlyWithItsWritePermission();
    }

    private static DefaultAuthorizationMap authorizationMapWithDefaultEntry() throws Exception {
        DefaultAuthorizationMap map = authorizationMap("accounting");
        map.setDefaultEntry(entry(new ActiveMQQueue(">"), "users"));
        return map;
    }

    private void assertCompositeReachesATemporaryQueueOnlyWithItsWritePermission() throws Exception {
        try (Connection accountant = factory.createConnection("accountant", "password")) {
            accountant.start();
            Session session = accountant.createSession();
            TemporaryQueue replies = session.createTemporaryQueue();
            MessageConsumer consumer = session.createConsumer(replies);

            String name = "temp-queue://" + replies.getQueueName();
            for (String composite : List.of(name + ",", name + ",queue://public.notes")) {
                assertRefused(new ActiveMQQueue(composite));
                assertRefused(new ActiveMQTopic(composite));
                assertRefused(new ActiveMQTempQueue(composite));
            }
            assertNull(consumer.receive(200));

            send("accountant", new ActiveMQQueue(name + ","));
            assertReceived(consumer);
        }
    }

    private void assertRefused(Destination destination) throws Exception {
        try (Connection connection = factory.createConnection("user", "password")) {
            assertNotAuthorized(assertThrows(JMSSecurityException.class, () -> connection.createSession().createProducer(destination)));
            Session session = connection.createSession();
            assertNotAuthorized(assertThrows(JMSSecurityException.class,
                    () -> session.createProducer(null).send(destination, session.createTextMessage("refused"))));
            // a first refusal is not remembered as allowed
            assertNotAuthorized(assertThrows(JMSSecurityException.class,
                    () -> session.createProducer(null).send(destination, session.createTextMessage("refused"))));
            Session transacted = connection.createSession(true, Session.SESSION_TRANSACTED);
            assertNotAuthorized(assertThrows(JMSSecurityException.class,
                    () -> transacted.createProducer(null).send(destination, transacted.createTextMessage("refused"))));
            transacted.commit();
        }
    }

    private static void assertNotAuthorized(JMSException refused) {
        assertTrue(refused.getMessage(), refused.getMessage().startsWith("User user is not authorized to write to: "));
    }

    private void send(String user, Destination destination) throws Exception {
        try (Connection connection = factory.createConnection(user, "password")) {
            Session session = connection.createSession();
            session.createProducer(destination).send(session.createTextMessage("allowed"));
        }
    }

    private static void assertReceived(MessageConsumer consumer) throws Exception {
        TextMessage message = (TextMessage) consumer.receive(2000);
        assertNotNull(message);
        assertEquals("allowed", message.getText());
    }
}
