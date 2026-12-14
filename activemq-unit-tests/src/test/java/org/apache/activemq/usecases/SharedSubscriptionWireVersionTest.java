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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.InvalidDestinationException;
import jakarta.jms.InvalidSelectorException;
import jakarta.jms.JMSException;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.TopicRegion;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Test;

/**
 * The shared subscription flags only exist on the wire from OpenWire v13. Over
 * an older wire format the broker would see an ordinary durable subscriber, so
 * the client has to refuse the shared subscription methods and leave nothing
 * behind on the broker.
 */
public class SharedSubscriptionWireVersionTest {

    private static final String TOPIC_NAME = "test.shared.wire.version";
    private static final String SUBSCRIPTION_NAME = "sharedSub";

    private final List<BrokerService> brokers = new ArrayList<>();

    @After
    public void tearDown() throws Exception {
        for (final var broker : brokers) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testSharedDurableConsumerRefusedBelowV13() throws Exception {
        final var broker = startBroker("refuse-durable", 0, 13);
        try (var connection = new ActiveMQConnectionFactory(url(broker, 12)).createConnection()) {
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            assertEquals(12, ((ActiveMQConnection) connection).getProtocolVersion());
            assertThrows(UnsupportedOperationException.class,
                () -> session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME));
            assertThrows(UnsupportedOperationException.class,
                () -> session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME, "color = 'red'"));
        }
        assertEquals("nothing may be created on the broker", 0, durableSubscriptionCount(broker));
    }

    @Test(timeout = 60000)
    public void testSharedConsumerRefusedBelowV13() throws Exception {
        final var broker = startBroker("refuse-non-durable", 0, 13);
        try (var connection = new ActiveMQConnectionFactory(url(broker, 12)).createConnection()) {
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            assertThrows(UnsupportedOperationException.class,
                () -> session.createSharedConsumer(topic, SUBSCRIPTION_NAME));
            assertThrows(UnsupportedOperationException.class,
                () -> session.createSharedConsumer(topic, SUBSCRIPTION_NAME, "color = 'red'"));
        }
        // over an older wire format a named non-durable consumer would have become a durable subscription
        assertEquals("nothing may be created on the broker", 0, durableSubscriptionCount(broker));
    }

    // a bad argument is reported as such even where shared subscriptions are not supported
    @Test(timeout = 60000)
    public void testBadArgumentsReportedBeforeUnsupportedBelowV13() throws Exception {
        final var broker = startBroker("refuse-bad-arguments", 0, 13);
        try (var connection = new ActiveMQConnectionFactory(url(broker, 12)).createConnection()) {
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            assertThrows(InvalidSelectorException.class,
                () -> session.createSharedConsumer(topic, SUBSCRIPTION_NAME, "color = = 'red'"));
            assertThrows(InvalidSelectorException.class,
                () -> session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME, "color = = 'red'"));
            assertThrows(InvalidDestinationException.class,
                () -> session.createSharedConsumer(null, SUBSCRIPTION_NAME));
            assertThrows(InvalidDestinationException.class,
                () -> session.createSharedDurableConsumer(null, SUBSCRIPTION_NAME, "color = 'red'"));
        }
        assertEquals("nothing may be created on the broker", 0, durableSubscriptionCount(broker));
    }

    @Test(timeout = 60000)
    public void testJMSContextSharedConsumersRefusedBelowV13() throws Exception {
        final var broker = startBroker("refuse-context", 0, 13);
        try (var context = new ActiveMQConnectionFactory(url(broker, 12)).createContext()) {
            final var topic = context.createTopic(TOPIC_NAME);

            assertThrows(UnsupportedOperationException.class,
                () -> context.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME));
            assertThrows(UnsupportedOperationException.class,
                () -> context.createSharedConsumer(topic, SUBSCRIPTION_NAME));
        }
        assertEquals("nothing may be created on the broker", 0, durableSubscriptionCount(broker));
    }

    @Test(timeout = 60000)
    public void testSharedDurableConsumerAllowedAtV13() throws Exception {
        final var broker = startBroker("allow-v13", 0, 13);
        try (var connection = new ActiveMQConnectionFactory(url(broker, 13)).createConnection()) {
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            assertEquals(13, ((ActiveMQConnection) connection).getProtocolVersion());
            final var consumer = session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
            session.createProducer(topic).send(session.createTextMessage("hello"));
            assertNotNull(consumer.receive(10000));
        }
    }

    // The vm transport normally passes commands by reference and needs no wire
    // format. When it is asked to marshal, the version it marshals at decides.
    @Test(timeout = 60000)
    public void testMarshallingVmTransportFollowsItsWireFormatVersion() throws Exception {
        final var broker = startBroker("vm-marshal", 0, 13);
        final var vmUrl = "vm://" + broker.getBrokerName() + "?marshal=true";

        try (var connection = new ActiveMQConnectionFactory(vmUrl).createConnection()) {
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            assertThrows(UnsupportedOperationException.class,
                () -> session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME));
        }
        assertEquals("nothing may be created on the broker", 0, durableSubscriptionCount(broker));

        try (var connection = new ActiveMQConnectionFactory(vmUrl + "&wireFormat.version=13").createConnection()) {
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            final var consumer = session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
            session.createProducer(topic).send(session.createTextMessage("hello"));
            assertNotNull(consumer.receive(10000));
        }
    }

    // A shared consumer must not follow a failover reconnect onto a broker
    // that negotiates an older wire format.
    @Test(timeout = 60000)
    public void testFailoverDoesNotRestoreSharedConsumerOnOlderBroker() throws Exception {
        final var current = startBroker("failover-current", 0, 13);
        final var older = startBroker("failover-older", 0, 12);
        final var failure = new AtomicReference<JMSException>();

        final var factory = new ActiveMQConnectionFactory("failover:(" + url(current, 13) + "," + url(older, 13)
            + ")?randomize=false&maxReconnectAttempts=4&initialReconnectDelay=10&useExponentialBackOff=false");
        final var connection = factory.createConnection();
        try {
            connection.setExceptionListener(failure::set);
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createSharedDurableConsumer(session.createTopic(TOPIC_NAME), SUBSCRIPTION_NAME);
            assertEquals(1, durableSubscriptionCount(current));

            current.stop();
            current.waitUntilStopped();

            assertTrue("the connection fails once no broker can take the shared consumer",
                Wait.waitFor(() -> failure.get() != null, 30000, 10));
        } finally {
            // the connection has failed by now, and closing it can fail as well
            try {
                connection.close();
            } catch (JMSException expected) {
            }
        }
        assertEquals("the shared consumer may not be restored as an ordinary durable subscriber",
            0, durableSubscriptionCount(older));
    }

    // A consumer created while failover is between brokers passes the check
    // against the broker it left and is sent to the one it reconnects to.
    @Test(timeout = 60000)
    public void testConsumerCreatedDuringFailoverToOlderBrokerIsRemoved() throws Exception {
        final var current = startBroker("race-current", 0, 13);
        final var olderPort = freePort();
        final var executor = Executors.newSingleThreadExecutor();

        final var factory = new ActiveMQConnectionFactory("failover:(" + url(current, 13)
            + ",tcp://localhost:" + olderPort + "?wireFormat.version=13"
            + ")?randomize=false&initialReconnectDelay=10&useExponentialBackOff=false");
        try (var connection = factory.createConnection()) {
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            current.stop();
            current.waitUntilStopped();

            final var creator = new AtomicReference<Thread>();
            final var pending = executor.submit(() -> {
                creator.set(Thread.currentThread());
                return session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
            });
            assertTrue("the create call is waiting for a broker", Wait.waitFor(() -> {
                final var thread = creator.get();
                return thread != null && (thread.getState() == Thread.State.WAITING
                    || thread.getState() == Thread.State.TIMED_WAITING);
            }, 10000, 10));

            final var older = startBroker("race-older", olderPort, 12);

            final var thrown = assertThrows(ExecutionException.class, () -> pending.get(30, TimeUnit.SECONDS));
            assertTrue("expected UnsupportedOperationException but was " + thrown.getCause(),
                thrown.getCause() instanceof UnsupportedOperationException);
            assertEquals(12, ((ActiveMQConnection) connection).getProtocolVersion());
            assertTrue("the subscription created on the older broker is removed again",
                Wait.waitFor(() -> durableSubscriptionCount(older) == 0, 10000, 10));
        } finally {
            executor.shutdownNow();
        }
    }

    // The same race for a connection with a client id of its own, when the
    // older broker already has a durable subscription of that name. It was
    // there before, so it stays, with the message that waits for it.
    @Test(timeout = 60000)
    public void testConsumerCreatedDuringFailoverLeavesAnExistingDurableSubscription() throws Exception {
        final var olderPort = freePort();
        final var olderUrl = "tcp://localhost:" + olderPort;
        final var executor = Executors.newSingleThreadExecutor();

        final var before = startPersistentBroker("race-existing-older", olderPort, 12, true);
        try (var connection = new ActiveMQConnectionFactory(olderUrl).createConnection()) {
            connection.setClientID("client-1");
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);
            session.createDurableSubscriber(topic, SUBSCRIPTION_NAME).close();
            session.createProducer(topic).send(session.createTextMessage("waiting"));
        }
        before.stop();
        before.waitUntilStopped();

        final var current = startBroker("race-existing-current", 0, 13);
        final var factory = new ActiveMQConnectionFactory("failover:(" + url(current, 13)
            + "," + olderUrl + "?wireFormat.version=13"
            + ")?randomize=false&initialReconnectDelay=10&useExponentialBackOff=false");
        try (var connection = factory.createConnection()) {
            connection.setClientID("client-1");
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var topic = session.createTopic(TOPIC_NAME);

            current.stop();
            current.waitUntilStopped();

            final var creator = new AtomicReference<Thread>();
            final var pending = executor.submit(() -> {
                creator.set(Thread.currentThread());
                return session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
            });
            assertTrue("the create call is waiting for a broker", Wait.waitFor(() -> {
                final var thread = creator.get();
                return thread != null && (thread.getState() == Thread.State.WAITING
                    || thread.getState() == Thread.State.TIMED_WAITING);
            }, 10000, 10));

            final var older = startPersistentBroker("race-existing-older", olderPort, 12, false);

            final var thrown = assertThrows(ExecutionException.class, () -> pending.get(30, TimeUnit.SECONDS));
            assertTrue("expected UnsupportedOperationException but was " + thrown.getCause(),
                thrown.getCause() instanceof UnsupportedOperationException);
            assertEquals("the durable subscription that was there before", 1, durableSubscriptionCount(older));
        } finally {
            executor.shutdownNow();
        }

        try (var connection = new ActiveMQConnectionFactory(olderUrl).createConnection()) {
            connection.setClientID("client-1");
            connection.start();
            final var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            final var subscriber = session.createDurableSubscriber(session.createTopic(TOPIC_NAME), SUBSCRIPTION_NAME);
            assertNotNull("the message that was waiting", subscriber.receive(10000));
        }
    }

    private BrokerService startPersistentBroker(String name, int port, int wireVersion, boolean deleteAllMessages)
            throws Exception {
        final var broker = new BrokerService();
        broker.setBrokerName(name);
        broker.setDataDirectory("target/test-data/" + name);
        broker.setDeleteAllMessagesOnStartup(deleteAllMessages);
        broker.setUseJmx(false);
        broker.addConnector("tcp://localhost:" + port + "?wireFormat.version=" + wireVersion);
        broker.start();
        broker.waitUntilStarted();
        brokers.add(broker);
        return broker;
    }

    private BrokerService startBroker(String name, int port, int wireVersion) throws Exception {
        final var broker = new BrokerService();
        broker.setBrokerName(name);
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.addConnector("tcp://localhost:" + port + "?wireFormat.version=" + wireVersion);
        broker.start();
        broker.waitUntilStarted();
        brokers.add(broker);
        return broker;
    }

    private static String url(BrokerService broker, int wireVersion) throws Exception {
        return "tcp://localhost:" + broker.getTransportConnectors().get(0).getConnectUri().getPort()
            + "?wireFormat.version=" + wireVersion;
    }

    private static int durableSubscriptionCount(BrokerService broker) {
        final var region = (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
        return region.getDurableSubscriptions().size();
    }

    private static int freePort() throws Exception {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
