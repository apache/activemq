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

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.XAConnection;
import jakarta.jms.XASession;
import javax.transaction.xa.XAResource;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQXAConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.BaseDestination;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.DestinationFilter;
import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.broker.region.virtual.VirtualDestination;
import org.apache.activemq.broker.region.virtual.VirtualDestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualTopic;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Test;

/**
 * A one way send in a transaction that producer flow control stops must stay
 * part of its transaction, and ahead of the commands that complete it. With a
 * producer window the broker used to set such a send aside until space was
 * free and return, so the transaction could be committed without it and the
 * message was then dropped.
 */
public class TransactedProducerFlowControlTest {

    private static final long MEMORY_LIMIT = 64 * 1024;

    private BrokerService broker;
    private String connectUri;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    private void startBroker(long sendFailIfNoSpaceAfterTimeout, DestinationInterceptor... interceptors) throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        PolicyEntry policy = new PolicyEntry();
        policy.setMemoryLimit(MEMORY_LIMIT);
        policy.setProducerFlowControl(true);
        PolicyMap policyMap = new PolicyMap();
        policyMap.setDefaultEntry(policy);
        broker.setDestinationPolicy(policyMap);
        broker.getSystemUsage().setSendFailIfNoSpaceAfterTimeout(sendFailIfNoSpaceAfterTimeout);
        if (interceptors.length > 0) {
            broker.setDestinationInterceptors(interceptors);
        }
        broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        connectUri = broker.getTransportConnectors().get(0).getPublishableConnectString();
    }

    @After
    public void tearDown() throws Exception {
        executor.shutdownNow();
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testOneWaySendInLocalTransactionIsCommitted() throws Exception {
        startBroker(0);
        ActiveMQQueue queue = new ActiveMQQueue("tx.pfc.local");
        BaseDestination destination = fillMemory(queue);
        try (Connection connection = windowedFactory().createConnection()) {
            connection.start();
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(queue);
            producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);
            for (int i = 0; i < 3; i++) {
                producer.send(session.createTextMessage("local-" + i));
            }
            Future<?> commit = executor.submit(() -> {
                session.commit();
                return null;
            });
            assertWaitsForSpace(destination, commit);

            releaseMemory(destination);
            commit.get(30, TimeUnit.SECONDS);
        }
        assertEquals("committed messages", 3, destination.getDestinationStatistics().getMessages().getCount());
    }

    @Test(timeout = 60000)
    public void testOneWaySendInXaBranchIsPrepared() throws Exception {
        startBroker(0);
        ActiveMQQueue queue = new ActiveMQQueue("tx.pfc.xa");
        BaseDestination destination = fillMemory(queue);
        ActiveMQXAConnectionFactory factory = new ActiveMQXAConnectionFactory(connectUri);
        factory.setProducerWindowSize(1024 * 1024);
        try (XAConnection connection = factory.createXAConnection()) {
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            XATransactionId xid = new XATransactionId();
            xid.setFormatId(1);
            xid.setGlobalTransactionId(new byte[] {1, 2});
            xid.setBranchQualifier(new byte[] {1});
            Future<Integer> branch = executor.submit(() -> {
                resource.start(xid, XAResource.TMNOFLAGS);
                MessageProducer producer = session.createProducer(queue);
                producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);
                for (int i = 0; i < 3; i++) {
                    producer.send(session.createTextMessage("xa-" + i));
                }
                resource.end(xid, XAResource.TMSUCCESS);
                int vote = resource.prepare(xid);
                resource.commit(xid, false);
                return vote;
            });
            assertWaitsForSpace(destination, branch);

            releaseMemory(destination);
            assertEquals("prepare vote", XAResource.XA_OK, (int) branch.get(30, TimeUnit.SECONDS));
        }
        assertEquals("committed messages", 3, destination.getDestinationStatistics().getMessages().getCount());
    }

    @Test(timeout = 60000)
    public void testOneWaySendInLocalTransactionToTopicIsCommitted() throws Exception {
        startBroker(0);
        ActiveMQTopic topic = new ActiveMQTopic("tx.pfc.topic");
        try (Connection subscriberConnection = new ActiveMQConnectionFactory(connectUri).createConnection();
             Connection connection = windowedFactory().createConnection()) {
            subscriberConnection.start();
            MessageConsumer subscriber = subscriberConnection.createSession(false, Session.AUTO_ACKNOWLEDGE).createConsumer(topic);
            BaseDestination destination = fillMemory(topic);

            connection.start();
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(topic);
            producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);
            for (int i = 0; i < 3; i++) {
                producer.send(session.createTextMessage("topic-" + i));
            }
            Future<?> commit = executor.submit(() -> {
                session.commit();
                return null;
            });
            // The topic keeps no blocked send count for a transacted send.
            assertThrows("the commit waits for the send", TimeoutException.class, () -> commit.get(1, TimeUnit.SECONDS));

            releaseMemory(destination);
            commit.get(30, TimeUnit.SECONDS);
            for (int i = 0; i < 3; i++) {
                assertNotNull("committed message " + i, subscriber.receive(5000));
            }
        }
    }

    @Test(timeout = 60000)
    public void testTimedOutSendRollsBackAndReturnsWindow() throws Exception {
        startBroker(500);
        ActiveMQQueue queue = new ActiveMQQueue("tx.pfc.timeout");
        BaseDestination destination = fillMemory(queue);
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(connectUri);
        // Smaller than one message, so each send needs the credit of the one before.
        factory.setProducerWindowSize(1);
        try (Connection connection = factory.createConnection()) {
            connection.setExceptionListener(error -> { });
            connection.start();
            Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(queue);
            producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);
            producer.send(session.createTextMessage("timed out"));
            assertThrows("the transaction with the failed send is rolled back", JMSException.class, session::commit);

            releaseMemory(destination);
            Future<?> next = executor.submit(() -> {
                producer.send(session.createTextMessage("next"));
                session.commit();
                return null;
            });
            next.get(30, TimeUnit.SECONDS);
        }
        assertEquals("committed messages", 1, destination.getDestinationStatistics().getMessages().getCount());
    }

    @Test(timeout = 60000)
    public void testVirtualTopicTransactedFanOutWaitsForEveryQueue() throws Exception {
        VirtualTopic virtualTopic = new VirtualTopic();
        virtualTopic.setTransactedSend(true);
        VirtualDestinationInterceptor interceptor = new VirtualDestinationInterceptor();
        interceptor.setVirtualDestinations(new VirtualDestination[] {virtualTopic});
        startBroker(0, interceptor);

        BaseDestination first = destination(new ActiveMQQueue("Consumer.A.VirtualTopic.Orders"));
        BaseDestination full = fillMemory(new ActiveMQQueue("Consumer.B.VirtualTopic.Orders"));
        ActiveMQConnectionFactory factory = windowedFactory();
        factory.setUseAsyncSend(true);
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(new ActiveMQTopic("VirtualTopic.Orders"));
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            producer.send(session.createTextMessage("order"));

            assertTrue("the fan-out waits for space", Wait.waitFor(
                    () -> full.getDestinationStatistics().getBlockedSends().getCount() > 0, 10000, 20));
            assertEquals("nothing is committed while one queue waits", 0,
                    first.getDestinationStatistics().getMessages().getCount());

            releaseMemory(full);
            assertTrue("every consumer queue gets the message", Wait.waitFor(
                    () -> first.getDestinationStatistics().getMessages().getCount() == 1
                            && full.getDestinationStatistics().getMessages().getCount() == 1, 10000, 20));
        }
    }

    private ActiveMQConnectionFactory windowedFactory() {
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(connectUri);
        factory.setProducerWindowSize(1024 * 1024);
        return factory;
    }

    private BaseDestination destination(ActiveMQDestination target) throws Exception {
        Destination destination = broker.getDestination(target);
        // Virtual topic consumer queues come wrapped in a filter.
        while (destination instanceof DestinationFilter filter) {
            destination = filter.getNext();
        }
        return (BaseDestination) destination;
    }

    private BaseDestination fillMemory(ActiveMQDestination target) throws Exception {
        BaseDestination destination = destination(target);
        destination.getMemoryUsage().increaseUsage(MEMORY_LIMIT);
        assertTrue(destination.getMemoryUsage().isFull());
        return destination;
    }

    private void releaseMemory(BaseDestination destination) {
        destination.getMemoryUsage().decreaseUsage(MEMORY_LIMIT);
    }

    /**
     * The first send waits for space on the connection's thread, so the
     * commands behind it, up to the transaction's completion, wait as well.
     */
    private void assertWaitsForSpace(BaseDestination destination, Future<?> completion) throws Exception {
        assertTrue("the send waits for space", Wait.waitFor(
                () -> destination.getDestinationStatistics().getBlockedSends().getCount() > 0, 10000, 20));
        assertThrows("the transaction waits for the send", TimeoutException.class,
                () -> completion.get(1, TimeUnit.SECONDS));
    }
}
