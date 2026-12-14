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

import static org.junit.Assert.*;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import javax.management.ObjectName;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQErrorCode;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.jmx.BrokerView;
import org.apache.activemq.broker.region.DurableTopicSubscription;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.SharedDurableTopicSubscription;
import org.apache.activemq.broker.region.TopicRegion;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.RemoveSubscriptionInfo;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.activemq.test.annotations.ParallelTest;

/**
 * End-to-end JMS integration tests for shared topic subscriptions.
 * Uses {@link ActiveMQConnectionFactory} (client) and
 * {@link BrokerService} (broker) to exercise the full stack.
 */
@Category(ParallelTest.class)
public class SharedSubscriptionJmsTest {

    private static final int WAIT_TIMEOUT = 10_000;
    private static final int WAIT_INTERVAL = 10;

    private BrokerService broker;
    private ActiveMQConnectionFactory factory;
    private Connection connection1;
    private Connection connection2;

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(true);
        broker.setBrokerName("shared-jms-test");
        broker.addConnector("vm://shared-jms-test");
        broker.start();
        broker.waitUntilStarted();

        factory = new ActiveMQConnectionFactory("vm://shared-jms-test");
    }

    @After
    public void tearDown() throws Exception {
        closeQuietly(connection1);
        closeQuietly(connection2);
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test
    public void testSharedDurableCreateAndReceive() throws Exception {
        connection1 = factory.createConnection();
        connection1.setClientID("client-1");
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.durable");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "durSub1");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Durable subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("hello-durable"));

        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message", msg);
        assertEquals("hello-durable", ((TextMessage) msg).getText());
    }

    @Test
    public void testSharedDurableMultipleConsumersRoundRobin() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        connection2 = factory.createConnection();
        connection2.start();

        Session session1 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Session session2 = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session1.createTopic("test.shared.roundrobin");

        int messageCount = 20;
        CountDownLatch latch = new CountDownLatch(messageCount);
        ConcurrentLinkedQueue<String> consumer1Msgs = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<String> consumer2Msgs = new ConcurrentLinkedQueue<>();

        MessageConsumer c1 = session1.createSharedDurableConsumer(topic, "rrSub");
        c1.setMessageListener(msg -> {
            try {
                consumer1Msgs.add(((TextMessage) msg).getText());
                latch.countDown();
            } catch (JMSException e) {
                throw new RuntimeException(e);
            }
        });

        MessageConsumer c2 = session2.createSharedDurableConsumer(topic, "rrSub");
        c2.setMessageListener(msg -> {
            try {
                consumer2Msgs.add(((TextMessage) msg).getText());
                latch.countDown();
            } catch (JMSException e) {
                throw new RuntimeException(e);
            }
        });

        BrokerView adminView = broker.getAdminView();
        assertTrue("Durable subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        Session producerSession = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageProducer producer = producerSession.createProducer(topic);
        for (int i = 0; i < messageCount; i++) {
            producer.send(producerSession.createTextMessage("msg-" + i));
        }

        assertTrue("All messages should be received",
                latch.await(WAIT_TIMEOUT, TimeUnit.MILLISECONDS));

        assertEquals("Total messages should match",
                messageCount, consumer1Msgs.size() + consumer2Msgs.size());
        assertFalse("Consumer 1 should receive some messages", consumer1Msgs.isEmpty());
        assertFalse("Consumer 2 should receive some messages", consumer2Msgs.isEmpty());

        Set<String> allReceived = new HashSet<>(consumer1Msgs);
        allReceived.addAll(consumer2Msgs);
        assertEquals("No duplicates — each message to exactly one consumer",
                messageCount, allReceived.size());
    }

    @Test
    public void testSharedDurableReconnectReceivesBuffered() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session1 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session1.createTopic("test.shared.reconnect");
        MessageConsumer consumer = session1.createSharedDurableConsumer(topic, "reconnSub");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        consumer.close();
        assertTrue("Subscriber should become inactive",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length == 0
                                && adminView.getInactiveDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session1.createProducer(topic);
        producer.send(session1.createTextMessage("buffered-msg"));

        connection2 = factory.createConnection();
        connection2.start();
        Session session2 = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic2 = session2.createTopic("test.shared.reconnect");
        MessageConsumer consumer2 = session2.createSharedDurableConsumer(topic2, "reconnSub");

        assertTrue("Subscriber should reactivate",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        Message msg = consumer2.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive buffered message after reconnect", msg);
        assertEquals("buffered-msg", ((TextMessage) msg).getText());
    }

    @Test
    public void testSharedDurableWithSelector() throws Exception {
        connection1 = factory.createConnection();
        connection1.setClientID("client-sel");
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.selector");
        MessageConsumer consumer = session.createSharedDurableConsumer(
                topic, "selSub", "color = 'red'");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);

        TextMessage red = session.createTextMessage("red-msg");
        red.setStringProperty("color", "red");
        producer.send(red);

        TextMessage blue = session.createTextMessage("blue-msg");
        blue.setStringProperty("color", "blue");
        producer.send(blue);

        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive red message", msg);
        assertEquals("red-msg", ((TextMessage) msg).getText());

        Message noMsg = consumer.receiveNoWait();
        assertNull("Should NOT receive blue message", noMsg);
    }

    @Test
    public void testSharedNonDurableCreateAndReceive() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.nondurable");
        MessageConsumer consumer = session.createSharedConsumer(topic, "nonDurSub1");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Topic subscriber should register",
                Wait.waitFor(() -> adminView.getTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("hello-nondurable"));

        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message", msg);
        assertEquals("hello-nondurable", ((TextMessage) msg).getText());
    }

    @Test
    public void testSharedNonDurableCleanupOnDisconnect() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        BrokerView adminView = broker.getAdminView();
        final int baselineCount = adminView.getTopicSubscribers().length;

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.cleanup");
        MessageConsumer consumer = session.createSharedConsumer(topic, "cleanupSub");

        assertTrue("Topic subscriber should register",
                Wait.waitFor(() -> adminView.getTopicSubscribers().length > baselineCount,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        consumer.close();
        assertTrue("Topic subscriber should be removed after close",
                Wait.waitFor(() -> adminView.getTopicSubscribers().length <= baselineCount,
                        WAIT_TIMEOUT, WAIT_INTERVAL));
    }

    @Test
    public void testSharedNonDurableMultipleConsumersRoundRobin() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        connection2 = factory.createConnection();
        connection2.start();

        Session session1 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Session session2 = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session1.createTopic("test.shared.nondurable.rr");

        int messageCount = 20;
        CountDownLatch latch = new CountDownLatch(messageCount);
        ConcurrentLinkedQueue<String> consumer1Msgs = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<String> consumer2Msgs = new ConcurrentLinkedQueue<>();

        MessageConsumer c1 = session1.createSharedConsumer(topic, "ndRRSub");
        c1.setMessageListener(msg -> {
            try {
                consumer1Msgs.add(((TextMessage) msg).getText());
                latch.countDown();
            } catch (JMSException e) {
                throw new RuntimeException(e);
            }
        });

        MessageConsumer c2 = session2.createSharedConsumer(topic, "ndRRSub");
        c2.setMessageListener(msg -> {
            try {
                consumer2Msgs.add(((TextMessage) msg).getText());
                latch.countDown();
            } catch (JMSException e) {
                throw new RuntimeException(e);
            }
        });

        BrokerView adminView = broker.getAdminView();
        assertTrue("Topic subscriber should register",
                Wait.waitFor(() -> adminView.getTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        Session producerSession = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageProducer producer = producerSession.createProducer(topic);
        for (int i = 0; i < messageCount; i++) {
            producer.send(producerSession.createTextMessage("nd-msg-" + i));
        }

        assertTrue("All messages should be received",
                latch.await(WAIT_TIMEOUT, TimeUnit.MILLISECONDS));

        assertEquals("Total messages should match",
                messageCount, consumer1Msgs.size() + consumer2Msgs.size());
        assertFalse("Consumer 1 should receive some messages", consumer1Msgs.isEmpty());
        assertFalse("Consumer 2 should receive some messages", consumer2Msgs.isEmpty());

        Set<String> allReceived = new HashSet<>(consumer1Msgs);
        allReceived.addAll(consumer2Msgs);
        assertEquals("No duplicates — each message to exactly one consumer",
                messageCount, allReceived.size());
    }

    @Test
    public void testSharedNonDurableWithSelector() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.nondurable.sel");
        MessageConsumer consumer = session.createSharedConsumer(
                topic, "ndSelSub", "color = 'green'");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Topic subscriber should register",
                Wait.waitFor(() -> adminView.getTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);

        TextMessage green = session.createTextMessage("green-msg");
        green.setStringProperty("color", "green");
        producer.send(green);

        TextMessage yellow = session.createTextMessage("yellow-msg");
        yellow.setStringProperty("color", "yellow");
        producer.send(yellow);

        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive green message", msg);
        assertEquals("green-msg", ((TextMessage) msg).getText());

        Message noMsg = consumer.receiveNoWait();
        assertNull("Should NOT receive yellow message", noMsg);
    }

    @Test
    public void testSharedNonDurableConsumerLeaveRebalance() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        connection2 = factory.createConnection();
        connection2.start();

        Session session1 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Session session2 = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session1.createTopic("test.shared.nondurable.rebalance");

        MessageConsumer c1 = session1.createSharedConsumer(topic, "rebalSub");
        MessageConsumer c2 = session2.createSharedConsumer(topic, "rebalSub");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Topic subscriber should register",
                Wait.waitFor(() -> adminView.getTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        c2.close();

        MessageProducer producer = session1.createProducer(topic);
        for (int i = 0; i < 5; i++) {
            producer.send(session1.createTextMessage("solo-" + i));
        }

        for (int i = 0; i < 5; i++) {
            Message msg = c1.receive(WAIT_TIMEOUT);
            assertNotNull("Remaining consumer should receive all messages, msg " + i, msg);
            assertEquals("solo-" + i, ((TextMessage) msg).getText());
        }
    }

    @Test(expected = JMSException.class)
    public void testSelectorMismatchOnJoinThrows() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        connection2 = factory.createConnection();
        connection2.start();

        Session session1 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session1.createTopic("test.shared.selmismatch");
        session1.createSharedDurableConsumer(topic, "selMisSub", "color = 'red'");

        BrokerView adminView = broker.getAdminView();
        assertTrue("First subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        Session session2 = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic2 = session2.createTopic("test.shared.selmismatch");
        session2.createSharedDurableConsumer(topic2, "selMisSub", "color = 'blue'");
    }

    @Test(expected = JMSException.class)
    public void testSharedToUnsharedTypeConflictThrows() throws Exception {
        connection1 = factory.createConnection();
        connection1.setClientID("client-conflict");
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conflict");
        session.createSharedDurableConsumer(topic, "conflictSub");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Shared subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        session.createDurableSubscriber(topic, "conflictSub");
    }

    @Test(expected = JMSException.class)
    public void testUnsharedToSharedTypeConflictThrows() throws Exception {
        connection1 = factory.createConnection();
        connection1.setClientID("client-conflict2");
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conflict2");
        session.createDurableSubscriber(topic, "conflictSub2");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Unshared subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        session.createSharedDurableConsumer(topic, "conflictSub2");
    }

    @Test
    public void testSharedDurableWithoutClientId() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.nocid");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "noCidSub");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Subscriber should register without clientId",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("no-cid-msg"));

        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message without clientId", msg);
        assertEquals("no-cid-msg", ((TextMessage) msg).getText());
    }

    @Test
    public void testSharedDurableUnsubscribeWhenInactive() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.unsub");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "unsubSub");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        consumer.close();
        assertTrue("Subscriber should become inactive",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length == 0
                                && adminView.getInactiveDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        session.unsubscribe("unsubSub");
        assertTrue("Inactive subscriber should be removed after unsubscribe",
                Wait.waitFor(() -> adminView.getInactiveDurableTopicSubscribers().length == 0,
                        WAIT_TIMEOUT, WAIT_INTERVAL));
    }

    @Test(expected = JMSException.class)
    public void testSharedDurableUnsubscribeWithActiveConsumerThrows() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.unsub.active");
        session.createSharedDurableConsumer(topic, "unsubActiveSub");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        session.unsubscribe("unsubActiveSub");
    }

    // A shared durable subscription without a client id is known by its name
    // alone. A subscription of the same name that belongs to the client id of
    // the connection is the one unsubscribe() removes.
    @Test
    public void testUnsubscribeRemovesTheUnsharedSubscriptionOfTheClientId() throws Exception {
        Topic topic = createInactiveSharedDurableWithoutClientId("sameNameSub");

        connection2 = factory.createConnection();
        connection2.setClientID("client-same-name");
        connection2.start();
        Session session = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        session.createDurableSubscriber(topic, "sameNameSub").close();

        session.unsubscribe("sameNameSub");

        assertTrue("the shared subscription is the one left",
                onlyDurableSubscription() instanceof SharedDurableTopicSubscription);
    }

    @Test
    public void testUnsubscribeRemovesTheSharedSubscriptionOfTheClientId() throws Exception {
        Topic topic = createInactiveSharedDurableWithoutClientId("sameNameSub");

        connection2 = factory.createConnection();
        connection2.setClientID("client-same-name");
        connection2.start();
        Session session = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);
        session.createSharedDurableConsumer(topic, "sameNameSub").close();

        session.unsubscribe("sameNameSub");

        assertNotEquals("the subscription without a client id is the one left",
                "client-same-name", onlyDurableSubscription().getSubscriptionKey().getClientId());
    }

    // A connection with a client id of its own has no subscription of the
    // name. It does not reach the one that belongs to no client id.
    @Test
    public void testUnsubscribeWithAClientIdLeavesTheSubscriptionWithoutOne() throws Exception {
        createInactiveSharedDurableWithoutClientId("otherNameSub");

        connection2 = factory.createConnection();
        connection2.setClientID("client-no-such-sub");
        connection2.start();
        Session session = connection2.createSession(false, Session.AUTO_ACKNOWLEDGE);

        assertThrows(JMSException.class, () -> session.unsubscribe("otherNameSub"));
        assertTrue("the shared subscription is still there",
                onlyDurableSubscription() instanceof SharedDurableTopicSubscription);
    }

    // As for an unshared durable subscription, the client id is the one of
    // the connection and not the one in the command.
    @Test
    public void testUnsubscribeUsesTheClientIdOfTheConnection() throws Exception {
        connection1 = factory.createConnection();
        connection1.setClientID("client-owner");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        session.createSharedDurableConsumer(session.createTopic("test.shared.unsub.owned"), "ownedSub").close();

        connection2 = factory.createConnection();
        connection2.setClientID("client-other");
        connection2.start();
        var remove = new RemoveSubscriptionInfo();
        remove.setConnectionId(((ActiveMQConnection) connection2).getConnectionInfo().getConnectionId());
        remove.setClientId("client-owner");
        remove.setSubscriptionName("ownedSub");

        assertThrows(JMSException.class, () -> ((ActiveMQConnection) connection2).syncSendPacket(remove));
        assertEquals("client-owner", onlyDurableSubscription().getSubscriptionKey().getClientId());
    }

    private Topic createInactiveSharedDurableWithoutClientId(String name) throws JMSException {
        connection1 = factory.createConnection();
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.unsub." + name);
        session.createSharedDurableConsumer(topic, name).close();
        return topic;
    }

    @Test
    public void testSharedDurableClientAcknowledge() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.CLIENT_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.clientack");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "clientAckSub");

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("ack-me"));

        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message with CLIENT_ACKNOWLEDGE", msg);
        assertEquals("ack-me", ((TextMessage) msg).getText());
        msg.acknowledge();
    }

    @Test
    public void testSharedDurableDupsOkAcknowledge() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.DUPS_OK_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.dupsok");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "dupsOkSub");

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("dup-ok-msg"));

        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message with DUPS_OK_ACKNOWLEDGE", msg);
        assertEquals("dup-ok-msg", ((TextMessage) msg).getText());
    }

    // An ack from one consumer of a shared subscription covers the messages
    // that consumer received, and none of the other consumers' messages.
    @Test
    public void testSharedDurableCommitLeavesTheOtherConsumersMessages() throws Exception {
        assertAckLeavesTheOtherConsumersMessages(true, Session.SESSION_TRANSACTED, false);
    }

    @Test
    public void testSharedNonDurableCommitLeavesTheOtherConsumersMessages() throws Exception {
        assertAckLeavesTheOtherConsumersMessages(false, Session.SESSION_TRANSACTED, false);
    }

    @Test
    public void testSharedDurableCommitAfterRollbackLeavesTheOtherConsumersMessages() throws Exception {
        assertAckLeavesTheOtherConsumersMessages(true, Session.SESSION_TRANSACTED, true);
    }

    @Test
    public void testSharedNonDurableCommitAfterRollbackLeavesTheOtherConsumersMessages() throws Exception {
        assertAckLeavesTheOtherConsumersMessages(false, Session.SESSION_TRANSACTED, true);
    }

    @Test
    public void testSharedDurableClientAckLeavesTheOtherConsumersMessages() throws Exception {
        assertAckLeavesTheOtherConsumersMessages(true, Session.CLIENT_ACKNOWLEDGE, false);
    }

    @Test
    public void testSharedNonDurableClientAckLeavesTheOtherConsumersMessages() throws Exception {
        assertAckLeavesTheOtherConsumersMessages(false, Session.CLIENT_ACKNOWLEDGE, false);
    }

    private void assertAckLeavesTheOtherConsumersMessages(boolean durable, int ackMode, boolean rollbackFirst)
            throws Exception {
        final boolean transacted = ackMode == Session.SESSION_TRANSACTED;
        connection1 = factory.createConnection();
        // an ack the broker refuses is then thrown from acknowledge()
        ((ActiveMQConnection) connection1).setSendAcksAsync(false);
        ((ActiveMQConnection) connection1).getRedeliveryPolicy().setInitialRedeliveryDelay(0);
        connection1.start();
        connection2 = factory.createConnection();
        connection2.start();

        Session session1 = connection1.createSession(transacted, ackMode);
        Session session2 = connection2.createSession(transacted, ackMode);
        Topic topic = session1.createTopic("test.shared.ackscope");
        MessageConsumer consumer1 = durable ? session1.createSharedDurableConsumer(topic, "ackScopeSub")
                : session1.createSharedConsumer(topic, "ackScopeSub");
        MessageConsumer consumer2 = durable ? session2.createSharedDurableConsumer(topic, "ackScopeSub")
                : session2.createSharedConsumer(topic, "ackScopeSub");

        sendMessages(connection1.createSession(false, Session.AUTO_ACKNOWLEDGE), topic, 10);

        Set<String> first = receiveAndSettle(session1, consumer1, 5, rollbackFirst);
        Set<String> second = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            Message message = consumer2.receive(WAIT_TIMEOUT);
            assertNotNull("message " + i + " for the second consumer", message);
            second.add(((TextMessage) message).getText());
        }
        assertEquals("each message went to one consumer", 10, first.size() + second.size());

        // the second consumer leaves without settling what it received
        connection2.close();
        assertEquals("the messages of the consumer that left", second,
                receiveAndSettle(session1, consumer1, 5, false));

        final var subscription = broker.getDestination((ActiveMQDestination) topic).getConsumers().get(0);
        assertTrue("nothing is left to deliver", Wait.waitFor(() -> subscription.getPendingQueueSize() == 0
                && subscription.getDispatchedQueueSize() == 0, WAIT_TIMEOUT, WAIT_INTERVAL));
    }

    private static Set<String> receiveAndSettle(Session session, MessageConsumer consumer, int count,
            boolean rollbackFirst) throws JMSException {
        Set<String> texts = new HashSet<>();
        Message last = null;
        for (int i = 0; i < count; i++) {
            last = consumer.receive(WAIT_TIMEOUT);
            assertNotNull("message " + i, last);
            texts.add(((TextMessage) last).getText());
        }
        if (rollbackFirst) {
            session.rollback();
            assertEquals("redelivered after the rollback", texts,
                    receiveAndSettle(session, consumer, count, false));
        } else if (session.getTransacted()) {
            session.commit();
        } else {
            last.acknowledge();
        }
        return texts;
    }

    @Test
    public void testConversionUnsharedToSharedWhenEnabled() throws Exception {
        broker.stop();
        broker.waitUntilStopped();

        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(true);
        broker.setBrokerName("shared-jms-conv1");
        broker.setTopicSubscriptionUpgradeEnabled(true);
        broker.addConnector("vm://shared-jms-conv1");
        broker.start();
        broker.waitUntilStarted();

        factory = new ActiveMQConnectionFactory("vm://shared-jms-conv1");

        connection1 = factory.createConnection();
        connection1.setClientID("client-conv1");
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv1");

        MessageConsumer unshared = session.createDurableSubscriber(topic, "convSub1");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Unshared subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        unshared.close();
        assertTrue("Subscriber should become inactive",
                Wait.waitFor(() -> adminView.getInactiveDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageConsumer shared = session.createSharedDurableConsumer(topic, "convSub1");

        assertTrue("Shared subscriber should register after conversion",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("converted-msg"));

        Message msg = shared.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message after unshared-to-shared conversion", msg);
        assertEquals("converted-msg", ((TextMessage) msg).getText());
    }

    @Test
    public void testConversionSharedToUnsharedWhenEnabled() throws Exception {
        broker.stop();
        broker.waitUntilStopped();

        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(true);
        broker.setBrokerName("shared-jms-conv2");
        broker.setTopicSubscriptionDowngradeEnabled(true);
        broker.addConnector("vm://shared-jms-conv2");
        broker.start();
        broker.waitUntilStarted();

        factory = new ActiveMQConnectionFactory("vm://shared-jms-conv2");

        connection1 = factory.createConnection();
        connection1.setClientID("client-conv2");
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv2");

        MessageConsumer shared = session.createSharedDurableConsumer(topic, "convSub2");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Shared subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        shared.close();
        assertTrue("Subscriber should become inactive",
                Wait.waitFor(() -> adminView.getInactiveDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageConsumer unshared = session.createDurableSubscriber(topic, "convSub2");

        assertTrue("Unshared subscriber should register after conversion",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("converted-msg-2"));

        Message msg = unshared.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message after shared-to-unshared conversion", msg);
        assertEquals("converted-msg-2", ((TextMessage) msg).getText());
    }

    // A subscription is never converted while a consumer is attached to it,
    // even with conversion switched on in both directions.
    @Test
    public void testUpgradeRefusedWhileUnsharedSubscriberAttached() throws Exception {
        startConversionBroker("shared-jms-conv3");

        connection1 = factory.createConnection();
        connection1.setClientID("client-conv3");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv3");
        MessageConsumer unshared = session.createDurableSubscriber(topic, "convSub3");

        try {
            session.createSharedDurableConsumer(topic, "convSub3");
            fail("an attached unshared subscriber must keep its subscription");
        } catch (JMSException expected) {
            assertEquals(ActiveMQErrorCode.SUBSCRIPTION_IN_USE, expected.getErrorCode());
        }

        session.createProducer(topic).send(session.createTextMessage("still-unshared"));
        Message msg = unshared.receive(WAIT_TIMEOUT);
        assertNotNull("the unshared subscriber still receives", msg);
        assertEquals("still-unshared", ((TextMessage) msg).getText());
    }

    @Test
    public void testDowngradeRefusedWhileSharedConsumerAttached() throws Exception {
        startConversionBroker("shared-jms-conv4");

        connection1 = factory.createConnection();
        connection1.setClientID("client-conv4");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv4");
        MessageConsumer shared = session.createSharedDurableConsumer(topic, "convSub4");

        try {
            session.createDurableSubscriber(topic, "convSub4");
            fail("an attached shared consumer must keep its subscription");
        } catch (JMSException expected) {
            assertEquals(ActiveMQErrorCode.SUBSCRIPTION_IN_USE, expected.getErrorCode());
        }

        session.createProducer(topic).send(session.createTextMessage("still-shared"));
        Message msg = shared.receive(WAIT_TIMEOUT);
        assertNotNull("the shared consumer still receives", msg);
        assertEquals("still-shared", ((TextMessage) msg).getText());
    }

    // The messages waiting for a subscription stay with it when it is converted.
    @Test
    public void testUpgradeKeepsBacklog() throws Exception {
        startConversionBroker("shared-jms-conv5");
        connection1 = factory.createConnection();
        connection1.setClientID("client-conv5");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv5");

        session.createDurableSubscriber(topic, "convSub5").close();
        sendMessages(session, topic, 3);

        MessageConsumer shared = session.createSharedDurableConsumer(topic, "convSub5");
        assertEquals(3, receiveAll(shared));
    }

    @Test
    public void testDowngradeKeepsBacklog() throws Exception {
        startConversionBroker("shared-jms-conv6");
        connection1 = factory.createConnection();
        connection1.setClientID("client-conv6");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv6");

        session.createSharedDurableConsumer(topic, "convSub6").close();
        sendMessages(session, topic, 3);

        MessageConsumer unshared = session.createDurableSubscriber(topic, "convSub6");
        assertEquals(3, receiveAll(unshared));
    }

    // The subscription a conversion replaces is taken down completely. It
    // must not go on holding the messages that were waiting for it.
    @Test
    public void testUpgradeReleasesTheReplacedSubscription() throws Exception {
        startConversionBroker("shared-jms-conv9");
        connection1 = factory.createConnection();
        connection1.setClientID("client-conv9");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv9");
        session.createDurableSubscriber(topic, "convSub9").close();
        sendMessages(session, topic, 3);

        MessageConsumer shared = session.createSharedDurableConsumer(topic, "convSub9");
        assertEquals(3, receiveAll(shared));

        assertNothingHeldFor(topic);
    }

    @Test
    public void testDowngradeReleasesTheReplacedSubscription() throws Exception {
        startConversionBroker("shared-jms-conv10");
        connection1 = factory.createConnection();
        connection1.setClientID("client-conv10");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv10");
        session.createSharedDurableConsumer(topic, "convSub10").close();
        sendMessages(session, topic, 3);

        MessageConsumer unshared = session.createDurableSubscriber(topic, "convSub10");
        assertEquals(3, receiveAll(unshared));

        assertNothingHeldFor(topic);
    }

    private void assertNothingHeldFor(Topic topic) throws Exception {
        final var destination = broker.getDestination((ActiveMQDestination) topic);
        assertTrue("memory still in use for consumed messages: " + destination.getMemoryUsage().getUsage(),
                Wait.waitFor(() -> destination.getMemoryUsage().getUsage() == 0, WAIT_TIMEOUT, WAIT_INTERVAL));
        assertEquals("one subscription on the topic", 1, destination.getConsumers().size());
    }

    // A conversion is recorded in the store, so the subscription keeps its new
    // kind and its messages across a broker restart, with the switches off again.
    @Test
    public void testUpgradeIsRecordedInTheStore() throws Exception {
        final String brokerName = "shared-jms-conv7";
        startPersistentConversionBroker(brokerName, true, true, false);
        connection1 = factory.createConnection();
        connection1.setClientID("client-conv7");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv7");
        session.createDurableSubscriber(topic, "convSub7").close();
        sendMessages(session, topic, 3);
        session.createSharedDurableConsumer(topic, "convSub7").close();
        connection1.close();

        startPersistentConversionBroker(brokerName, false, false, false);
        assertTrue("restored as a shared subscription",
                onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        connection1 = factory.createConnection();
        connection1.setClientID("client-conv7");
        connection1.start();
        session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageConsumer shared = session.createSharedDurableConsumer(topic, "convSub7");
        assertEquals(3, receiveAll(shared));
    }

    @Test
    public void testDowngradeIsRecordedInTheStore() throws Exception {
        final String brokerName = "shared-jms-conv8";
        startPersistentConversionBroker(brokerName, true, false, true);
        connection1 = factory.createConnection();
        connection1.setClientID("client-conv8");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.conv8");
        session.createSharedDurableConsumer(topic, "convSub8").close();
        sendMessages(session, topic, 3);
        session.createDurableSubscriber(topic, "convSub8").close();
        connection1.close();

        startPersistentConversionBroker(brokerName, false, false, false);
        assertFalse("restored as an unshared subscription",
                onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        connection1 = factory.createConnection();
        connection1.setClientID("client-conv8");
        connection1.start();
        session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageConsumer unshared = session.createDurableSubscriber(topic, "convSub8");
        assertEquals(3, receiveAll(unshared));
    }

    private void startPersistentConversionBroker(String brokerName, boolean deleteOnStartup, boolean upgrade,
            boolean downgrade) throws Exception {
        broker.stop();
        broker.waitUntilStopped();

        broker = new BrokerService();
        broker.setPersistent(true);
        broker.setUseJmx(false);
        broker.setBrokerName(brokerName);
        broker.setDataDirectory("target/test-data/" + brokerName);
        broker.setStoreOpenWireVersion(13);
        broker.setDeleteAllMessagesOnStartup(deleteOnStartup);
        broker.setTopicSubscriptionUpgradeEnabled(upgrade);
        broker.setTopicSubscriptionDowngradeEnabled(downgrade);
        broker.addConnector("vm://" + brokerName);
        broker.start();
        broker.waitUntilStarted();
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);
    }

    private DurableTopicSubscription onlyDurableSubscription() {
        TopicRegion region = (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
        assertEquals(1, region.getDurableSubscriptions().size());
        return region.getDurableSubscriptions().values().iterator().next();
    }

    private static void sendMessages(Session session, Topic topic, int count) throws JMSException {
        MessageProducer producer = session.createProducer(topic);
        for (int i = 0; i < count; i++) {
            producer.send(session.createTextMessage("msg-" + i));
        }
        producer.close();
    }

    private static int receiveAll(MessageConsumer consumer) throws JMSException {
        int received = 0;
        while (consumer.receive(2000) != null) {
            received++;
        }
        return received;
    }

    private void startConversionBroker(String brokerName) throws Exception {
        broker.stop();
        broker.waitUntilStopped();

        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setBrokerName(brokerName);
        broker.setTopicSubscriptionUpgradeEnabled(true);
        broker.setTopicSubscriptionDowngradeEnabled(true);
        broker.addConnector("vm://" + brokerName);
        broker.start();
        broker.waitUntilStarted();
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);
    }

    @Test
    public void testSharedDurablePersistsAcrossRestart() throws Exception {
        broker.stop();
        broker.waitUntilStopped();

        String brokerName = "shared-persist-test";
        broker = createPersistentBroker(brokerName, true);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);

        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.persist");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "persistSub");

        BrokerView adminView = broker.getAdminView();
        assertTrue("Subscriber should register",
                Wait.waitFor(() -> adminView.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("before-restart"));
        Message msg1 = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message before restart", msg1);

        consumer.close();
        assertTrue("Subscriber should become inactive",
                Wait.waitFor(() -> adminView.getInactiveDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        producer.send(session.createTextMessage("buffered-across-restart"));

        connection1.close();
        connection1 = null;
        broker.stop();
        broker.waitUntilStopped();

        // Restart broker — preserve data
        broker = createPersistentBroker(brokerName, false);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);

        BrokerView adminView2 = broker.getAdminView();
        assertTrue("Subscription should be restored as inactive after restart",
                Wait.waitFor(() -> adminView2.getInactiveDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        connection1 = factory.createConnection();
        connection1.start();
        Session session2 = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic2 = session2.createTopic("test.shared.persist");
        MessageConsumer consumer2 = session2.createSharedDurableConsumer(topic2, "persistSub");

        assertTrue("Subscriber should reactivate after restart",
                Wait.waitFor(() -> adminView2.getDurableTopicSubscribers().length >= 1,
                        WAIT_TIMEOUT, WAIT_INTERVAL));

        Message buffered = consumer2.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive buffered message after restart", buffered);
        assertEquals("buffered-across-restart", ((TextMessage) buffered).getText());
    }

    // Each connection that brings a shared durable subscription back has a
    // client id of its own. The subscription keeps one MBean through all of them.
    @Test
    public void testSharedDurableKeepsOneMBeanAcrossConnections() throws Exception {
        BrokerView adminView = broker.getAdminView();
        for (int i = 0; i < 3; i++) {
            try (Connection connection = factory.createConnection()) {
                connection.start();
                Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                session.createSharedDurableConsumer(session.createTopic("test.shared.mbeans"), "mbeanSub");
                assertTrue("active while connection " + i + " is attached", Wait.waitFor(
                        () -> adminView.getDurableTopicSubscribers().length == 1
                                && adminView.getInactiveDurableTopicSubscribers().length == 0,
                        WAIT_TIMEOUT, WAIT_INTERVAL));
            }
            assertTrue("inactive once connection " + i + " has gone", Wait.waitFor(
                    () -> adminView.getDurableTopicSubscribers().length == 0
                            && adminView.getInactiveDurableTopicSubscribers().length == 1,
                    WAIT_TIMEOUT, WAIT_INTERVAL));
        }
        assertEquals("MBeans registered for the subscription", 1, broker.getManagementContext().queryNames(
                new ObjectName(broker.getBrokerObjectName()
                        + ",destinationType=Topic,destinationName=test.shared.mbeans,endpoint=Consumer,*"),
                null).size());
    }

    @Test
    public void testSharedDurableOnAWildcardComesBackShared() throws Exception {
        assertSharedDurableComesBackShared("shared-wildcard-persist", "test.shared.wild.>", "test.shared.wild.a");
    }

    @Test
    public void testSharedDurableOnAVirtualTopicComesBackShared() throws Exception {
        assertSharedDurableComesBackShared("shared-virtual-persist", "VirtualTopic.shared.persist",
                "VirtualTopic.shared.persist");
    }

    private void assertSharedDurableComesBackShared(String brokerName, String subscribedName, String publishedName)
            throws Exception {
        broker.stop();
        broker.waitUntilStopped();
        broker = createPersistentBroker(brokerName, true);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);

        connection1 = factory.createConnection();
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        session.createSharedDurableConsumer(session.createTopic(subscribedName), "kindSub");
        sendMessages(session, session.createTopic(publishedName), 1);
        // closed without receiving, so the message waits for the next consumer
        connection1.close();
        connection1 = null;
        broker.stop();
        broker.waitUntilStopped();

        broker = createPersistentBroker(brokerName, false);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);
        assertTrue("restored as a shared subscription",
                onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        connection1 = factory.createConnection();
        connection1.start();
        Session restarted = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageConsumer consumer = restarted.createSharedDurableConsumer(
                restarted.createTopic(subscribedName), "kindSub");
        assertNotNull("the message from before the restart", consumer.receive(WAIT_TIMEOUT));
    }

    // A shared durable subscription that came back from a restart is removed
    // by an administrator. A consumer of the same name then starts a new one.
    @Test
    public void testSharedDurableDestroyedAfterARestartCanBeCreatedAgain() throws Exception {
        final String brokerName = "shared-destroy-restored";
        broker.stop();
        broker.waitUntilStopped();
        broker = createPersistentBroker(brokerName, true);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);

        connection1 = factory.createConnection();
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        session.createSharedDurableConsumer(session.createTopic("test.shared.destroy"), "destroySub");
        connection1.close();
        connection1 = null;
        broker.stop();
        broker.waitUntilStopped();

        broker = createPersistentBroker(brokerName, false);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);
        broker.getAdminView().destroyDurableSubscriber(
                onlyDurableSubscription().getSubscriptionKey().getClientId(), "destroySub");

        connection1 = factory.createConnection();
        connection1.start();
        Session again = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = again.createTopic("test.shared.destroy");
        MessageConsumer consumer = again.createSharedDurableConsumer(topic, "destroySub");
        assertTrue("a new shared subscription", onlyDurableSubscription() instanceof SharedDurableTopicSubscription);
        sendMessages(again, topic, 1);
        assertNotNull(consumer.receive(WAIT_TIMEOUT));
    }

    @Test
    public void testSharedDurableUnsubscribedFromAWildcardStaysRemoved() throws Exception {
        assertUnsubscribedStaysRemoved("shared-wildcard-unsub", "test.shared.unsub.>", "test.shared.unsub.a");
    }

    @Test
    public void testSharedDurableUnsubscribedFromAVirtualTopicStaysRemoved() throws Exception {
        assertUnsubscribedStaysRemoved("shared-virtual-unsub", "VirtualTopic.shared.unsub",
                "VirtualTopic.shared.unsub");
    }

    private void assertUnsubscribedStaysRemoved(String brokerName, String subscribedName, String publishedName)
            throws Exception {
        broker.stop();
        broker.waitUntilStopped();
        broker = createPersistentBroker(brokerName, true);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);

        connection1 = factory.createConnection();
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        MessageConsumer consumer = session.createSharedDurableConsumer(session.createTopic(subscribedName), "goneSub");
        sendMessages(session, session.createTopic(publishedName), 1);
        consumer.close();
        session.unsubscribe("goneSub");
        connection1.close();
        connection1 = null;
        broker.stop();
        broker.waitUntilStopped();

        broker = createPersistentBroker(brokerName, false);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);
        TopicRegion region = (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
        assertEquals("subscriptions restored from the store", 0, region.getDurableSubscriptions().size());
    }

    @Test
    public void testSharedNonDurableDoesNotPersistAcrossRestart() throws Exception {
        broker.stop();
        broker.waitUntilStopped();

        String brokerName = "shared-nondurable-persist";
        broker = createPersistentBroker(brokerName, true);
        factory = new ActiveMQConnectionFactory("vm://" + brokerName);

        connection1 = factory.createConnection();
        connection1.start();

        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.nondurable.persist");
        MessageConsumer consumer = session.createSharedConsumer(topic, "nonDurPersistSub");

        MessageProducer producer = session.createProducer(topic);
        producer.send(session.createTextMessage("ephemeral-msg"));
        Message msg = consumer.receive(WAIT_TIMEOUT);
        assertNotNull("Should receive message before restart", msg);

        connection1.close();
        connection1 = null;
        broker.stop();
        broker.waitUntilStopped();

        // Restart broker — preserve data
        broker = createPersistentBroker(brokerName, false);

        BrokerView adminView = broker.getAdminView();
        assertEquals("No durable subscriptions should exist after restart",
                0, adminView.getDurableTopicSubscribers().length);
        assertEquals("No inactive durable subscriptions should exist after restart",
                0, adminView.getInactiveDurableTopicSubscribers().length);
    }

    // At the default store version the shared flag would be lost on restart
    // and the subscription would come back as an ordinary durable one.
    @Test
    public void testSharedDurableRejectedWhenStoreVersionIsBelowThirteen() throws Exception {
        broker.stop();
        broker.waitUntilStopped();

        final String brokerName = "shared-jms-store-version";
        broker = new BrokerService();
        broker.setPersistent(true);
        broker.setUseJmx(false);
        broker.setBrokerName(brokerName);
        broker.setDataDirectory("target/test-data/" + brokerName);
        broker.setDeleteAllMessagesOnStartup(true);
        broker.addConnector("vm://" + brokerName);
        broker.start();
        broker.waitUntilStarted();
        assertTrue(broker.getStoreOpenWireVersion() < 13);

        factory = new ActiveMQConnectionFactory("vm://" + brokerName);
        connection1 = factory.createConnection();
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topic = session.createTopic("test.shared.store.version");

        try {
            session.createSharedDurableConsumer(topic, "storeVersionSub");
            fail("a shared durable subscription needs store OpenWire version 13");
        } catch (JMSException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("storeOpenWireVersion"));
        }
        TopicRegion region = (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
        assertEquals("nothing may be left behind", 0, region.getDurableSubscriptions().size());

        // nothing is stored for a shared non-durable subscription, so it is not affected
        MessageConsumer nonDurable = session.createSharedConsumer(topic, "storeVersionSub");
        session.createProducer(topic).send(session.createTextMessage("hello"));
        assertNotNull(nonDurable.receive(WAIT_TIMEOUT));
    }

    private BrokerService createPersistentBroker(String name, boolean deleteOnStartup)
            throws Exception {
        BrokerService b = new BrokerService();
        b.setPersistent(true);
        b.setUseJmx(true);
        b.setBrokerName(name);
        b.setDataDirectory("target/test-data/" + name);
        // the store keeps the shared flag of a durable subscription only from OpenWire v13
        b.setStoreOpenWireVersion(13);
        b.setDeleteAllMessagesOnStartup(deleteOnStartup);
        b.addConnector("vm://" + name);
        b.start();
        b.waitUntilStarted();
        return b;
    }

    private static void closeQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    public void testSharedConsumerSameNameDifferentTopicRejected() throws Exception {
        connection1 = factory.createConnection();
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topicA = session.createTopic("test.shared.mismatch.a");
        Topic topicB = session.createTopic("test.shared.mismatch.b");

        // Jakarta Messaging: joining an active shared subscription with the same
        // name but a different topic must fail
        MessageConsumer first = session.createSharedConsumer(topicA, "mismatchSub");
        try {
            session.createSharedConsumer(topicB, "mismatchSub");
            fail("Expected JMSException joining a shared subscription on a different topic");
        } catch (JMSException expected) {
            assertEquals(org.apache.activemq.ActiveMQErrorCode.TOPIC_MISMATCH, expected.getErrorCode());
        }
        // the original subscription is unaffected
        assertNotNull(first);
        first.close();
    }

    @Test
    public void testSharedDurableConsumerSameNameDifferentTopicRejected() throws Exception {
        connection1 = factory.createConnection();
        connection1.setClientID("mismatch-durable-client");
        connection1.start();
        Session session = connection1.createSession(false, Session.AUTO_ACKNOWLEDGE);
        Topic topicA = session.createTopic("test.shared.durable.mismatch.a");
        Topic topicB = session.createTopic("test.shared.durable.mismatch.b");

        MessageConsumer first = session.createSharedDurableConsumer(topicA, "mismatchDurSub");
        try {
            session.createSharedDurableConsumer(topicB, "mismatchDurSub");
            fail("Expected JMSException joining an active shared durable subscription on a different topic");
        } catch (JMSException expected) {
            assertEquals(org.apache.activemq.ActiveMQErrorCode.TOPIC_MISMATCH, expected.getErrorCode());
        }
        first.close();
        session.unsubscribe("mismatchDurSub");
    }
}
