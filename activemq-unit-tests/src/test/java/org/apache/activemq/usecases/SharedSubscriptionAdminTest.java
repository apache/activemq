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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import javax.management.ObjectName;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.Topic;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.jmx.DurableSubscriptionViewMBean;
import org.apache.activemq.broker.region.DurableTopicSubscription;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.SharedDurableTopicSubscription;
import org.apache.activemq.broker.region.TopicRegion;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Test;

/**
 * The JMX operations an administrator uses to convert durable subscriptions
 * between shared and unshared, for example after moving to a broker that has
 * shared subscriptions or before moving back to one that does not.
 */
public class SharedSubscriptionAdminTest {

    private static final String BROKER_NAME = "shared-subscription-admin";
    private static final String TOPIC_NAME = "test.shared.admin";

    private BrokerService broker;
    private final List<Connection> connections = new ArrayList<>();

    @After
    public void tearDown() throws Exception {
        closeConnections();
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testUpgradeToSharedKeepsWaitingMessages() throws Exception {
        startBroker(false, true);
        final var session = connect("client-1");
        final var topic = session.createTopic(TOPIC_NAME);
        session.createDurableSubscriber(topic, "subA").close();
        send(session, topic, 3);
        assertFalse(inactiveSubscription("subA").isShared());

        inactiveSubscription("subA").upgradeToShared();

        assertTrue(inactiveSubscription("subA").isShared());
        assertTrue(durableSubscription("subA") instanceof SharedDurableTopicSubscription);

        // the consumers of the shared subscription share what was waiting for it
        final var first = session.createSharedDurableConsumer(topic, "subA");
        final var second = session.createSharedDurableConsumer(topic, "subA");
        assertEquals(3, receiveAll(first) + receiveAll(second));
    }

    @Test(timeout = 60000)
    public void testDowngradeToUnsharedKeepsWaitingMessages() throws Exception {
        startBroker(false, true);
        final var session = connect("client-1");
        final var topic = session.createTopic(TOPIC_NAME);
        session.createSharedDurableConsumer(topic, "subA").close();
        send(session, topic, 3);
        assertTrue(inactiveSubscription("subA").isShared());

        inactiveSubscription("subA").downgradeToUnshared();

        assertFalse(inactiveSubscription("subA").isShared());
        assertFalse(durableSubscription("subA") instanceof SharedDurableTopicSubscription);
        assertEquals(3, receiveAll(session.createDurableSubscriber(topic, "subA")));
    }

    // asking for the kind a subscription already has changes nothing
    @Test(timeout = 60000)
    public void testConversionToTheSameKindIsANoOp() throws Exception {
        startBroker(false, true);
        final var session = connect("client-1");
        final var topic = session.createTopic(TOPIC_NAME);
        session.createDurableSubscriber(topic, "subA").close();
        final var before = durableSubscription("subA");

        inactiveSubscription("subA").downgradeToUnshared();

        assertTrue(before == durableSubscription("subA"));
    }

    @Test(timeout = 60000)
    public void testConversionRefusedWhileConsumerAttached() throws Exception {
        startBroker(false, true);
        final var session = connect("client-1");
        final var topic = session.createTopic(TOPIC_NAME);
        final var unshared = session.createDurableSubscriber(topic, "subA");
        final var shared = session.createSharedDurableConsumer(topic, "subB");

        final var upgradeRefused = assertThrows(JMSException.class, () -> activeSubscription("subA").upgradeToShared());
        assertTrue(upgradeRefused.getMessage(), upgradeRefused.getMessage().contains("active consumer"));
        final var downgradeRefused = assertThrows(JMSException.class, () -> activeSubscription("subB").downgradeToUnshared());
        assertTrue(downgradeRefused.getMessage(), downgradeRefused.getMessage().contains("active consumer"));

        assertFalse(durableSubscription("subA") instanceof SharedDurableTopicSubscription);
        assertTrue(durableSubscription("subB") instanceof SharedDurableTopicSubscription);
        send(session, topic, 1);
        assertNotNull("the attached unshared subscriber still receives", unshared.receive(10000));
        assertNotNull("the attached shared consumer still receives", shared.receive(10000));
    }

    // As an unshared subscription it would belong to a client id the broker
    // generated, which no subscriber could ever reconnect with.
    @Test(timeout = 60000)
    public void testDowngradeRefusedWithoutClientId() throws Exception {
        startBroker(false, true);
        final var session = connect(null);
        final var topic = session.createTopic(TOPIC_NAME);
        session.createSharedDurableConsumer(topic, "subA").close();

        final var refused = assertThrows(JMSException.class, () -> inactiveSubscription("subA").downgradeToUnshared());
        assertTrue(refused.getMessage(), refused.getMessage().contains("does not belong to a client identifier"));
        assertTrue(durableSubscription("subA") instanceof SharedDurableTopicSubscription);

        // the subscription is untouched and a consumer can join it again
        send(session, topic, 2);
        assertEquals(2, receiveAll(session.createSharedDurableConsumer(topic, "subA")));
    }

    @Test(timeout = 60000)
    public void testDowngradeAllSharedDurableSubscribers() throws Exception {
        startBroker(false, true);
        final var session = connect("client-1");
        final var topic = session.createTopic(TOPIC_NAME);
        session.createSharedDurableConsumer(topic, "convertible").close();
        session.createDurableSubscriber(topic, "alreadyUnshared").close();
        final var attached = connect("client-2").createSharedDurableConsumer(topic, "inUse");
        connect(null).createSharedDurableConsumer(topic, "noClientId").close();
        send(session, topic, 2);

        final var report = Arrays.asList(broker.getAdminView().downgradeSharedDurableSubscribers());

        assertEquals("one line for each shared durable subscription: " + report, 3, report.size());
        assertEquals(1, report.stream().filter(line -> line.startsWith("converted ") && line.contains("convertible")).count());
        assertEquals(1, report.stream().filter(line -> line.startsWith("skipped ") && line.contains("inUse")
            && line.contains("active consumer")).count());
        assertEquals(1, report.stream().filter(line -> line.startsWith("skipped ") && line.contains("noClientId")
            && line.contains("client identifier")).count());

        assertFalse(durableSubscription("convertible") instanceof SharedDurableTopicSubscription);
        assertTrue(durableSubscription("inUse") instanceof SharedDurableTopicSubscription);
        assertTrue(durableSubscription("noClientId") instanceof SharedDurableTopicSubscription);
        assertEquals(2, receiveAll(session.createDurableSubscriber(topic, "convertible")));
        assertEquals(2, receiveAll(attached));
    }

    // An administrator converts while the broker runs, and the result has to
    // still be there after the restart that follows.
    @Test(timeout = 120000)
    public void testConversionsSurviveRestart() throws Exception {
        startBroker(true, true);
        var session = connect("client-1");
        final var topic = session.createTopic(TOPIC_NAME);
        session.createDurableSubscriber(topic, "subA").close();
        send(session, topic, 3);

        inactiveSubscription("subA").upgradeToShared();
        restartBroker();
        assertTrue(durableSubscription("subA") instanceof SharedDurableTopicSubscription);
        assertTrue(inactiveSubscription("subA").isShared());

        inactiveSubscription("subA").downgradeToUnshared();
        restartBroker();
        assertFalse(durableSubscription("subA") instanceof SharedDurableTopicSubscription);
        assertFalse(inactiveSubscription("subA").isShared());

        session = connect("client-1");
        assertEquals(3, receiveAll(session.createDurableSubscriber(topic, "subA")));
    }

    // A shared subscription that belongs to a client id is a different
    // subscription from one of the same name without a client id, and the
    // store has to remember which is which.
    @Test(timeout = 120000)
    public void testClientIdOfSharedSubscriptionSurvivesRestart() throws Exception {
        startBroker(true, true);
        var session = connect("client-1");
        final var topic = session.createTopic(TOPIC_NAME);
        session.createSharedDurableConsumer(topic, "subA").close();
        connect(null).createSharedDurableConsumer(topic, "subB").close();

        restartBroker();

        // still convertible, which a subscription without a client id is not
        inactiveSubscription("subA").downgradeToUnshared();
        inactiveSubscription("subA").upgradeToShared();
        final var refused = assertThrows(JMSException.class, () -> inactiveSubscription("subB").downgradeToUnshared());
        assertTrue(refused.getMessage(), refused.getMessage().contains("does not belong to a client identifier"));

        // a consumer without a client id does not join the subscription of client-1
        final var withoutClientId = connect(null).createSharedDurableConsumer(topic, "subA");
        session = connect("client-1");
        final var withClientId = session.createSharedDurableConsumer(topic, "subA");
        send(session, topic, 2);
        assertEquals(2, receiveAll(withClientId));
        assertEquals(2, receiveAll(withoutClientId));
    }

    private boolean firstStart = true;
    private boolean persistent;

    private void startBroker(boolean persistent, boolean deleteAll) throws Exception {
        this.persistent = persistent;
        broker = new BrokerService();
        broker.setBrokerName(BROKER_NAME);
        broker.setUseJmx(true);
        broker.setPersistent(persistent);
        if (persistent) {
            broker.setDataDirectory("target/test-data/" + BROKER_NAME);
            broker.setStoreOpenWireVersion(13);
            broker.setDeleteAllMessagesOnStartup(firstStart && deleteAll);
        }
        broker.start();
        broker.waitUntilStarted();
        firstStart = false;
    }

    private void restartBroker() throws Exception {
        closeConnections();
        broker.stop();
        broker.waitUntilStopped();
        startBroker(persistent, false);
    }

    private void closeConnections() {
        for (final var connection : connections) {
            try {
                connection.close();
            } catch (JMSException ignored) {
            }
        }
        connections.clear();
    }

    private Session connect(String clientId) throws Exception {
        final var factory = new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false");
        if (clientId != null) {
            factory.setClientID(clientId);
        }
        final var connection = factory.createConnection();
        connections.add(connection);
        connection.start();
        return connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
    }

    private DurableSubscriptionViewMBean inactiveSubscription(String name) throws Exception {
        return subscriptionMBean(name, false);
    }

    private DurableSubscriptionViewMBean activeSubscription(String name) throws Exception {
        return subscriptionMBean(name, true);
    }

    private DurableSubscriptionViewMBean subscriptionMBean(String name, boolean active) throws Exception {
        final var found = new DurableSubscriptionViewMBean[1];
        assertTrue((active ? "active" : "inactive") + " subscription MBean for " + name, Wait.waitFor(() -> {
            final ObjectName[] names = active
                ? broker.getAdminView().getDurableTopicSubscribers()
                : broker.getAdminView().getInactiveDurableTopicSubscribers();
            for (final ObjectName objectName : names) {
                final var view = (DurableSubscriptionViewMBean) broker.getManagementContext()
                    .newProxyInstance(objectName, DurableSubscriptionViewMBean.class, true);
                if (name.equals(view.getSubscriptionName())) {
                    found[0] = view;
                    return true;
                }
            }
            return false;
        }, 10000, 10));
        return found[0];
    }

    private DurableTopicSubscription durableSubscription(String name) {
        final var region = (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
        final var matches = region.getDurableSubscriptions().entrySet().stream()
            .filter(entry -> name.equals(entry.getKey().getSubscriptionName()))
            .map(entry -> entry.getValue())
            .toList();
        assertEquals("durable subscriptions named " + name, 1, matches.size());
        return matches.get(0);
    }

    private static void send(Session session, Topic topic, int count) throws JMSException {
        final var producer = session.createProducer(topic);
        for (int i = 0; i < count; i++) {
            producer.send(session.createTextMessage("msg-" + i));
        }
        producer.close();
    }

    private static int receiveAll(MessageConsumer consumer) throws JMSException {
        int received = 0;
        while (consumer.receive(1500) != null) {
            received++;
        }
        return received;
    }
}
