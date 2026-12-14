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

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.Topic;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.test.annotations.ParallelTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * A consumer with a prefetch of zero pulls each message from the broker, and
 * waits for the broker to answer a pull that ends without one. Each test has
 * a timeout, as a pull the broker does not answer never returns.
 */
@Category(ParallelTest.class)
public class SharedSubscriptionZeroPrefetchTest {

    private static final int TEST_TIMEOUT = 15_000;
    private static final int RECEIVE_TIMEOUT = 5_000;
    private static final int MESSAGE_COUNT = 4;
    private static final String BROKER_NAME = "shared-zero-prefetch-test";
    private static final String SUBSCRIPTION_NAME = "pullSub";

    private BrokerService broker;
    private ActiveMQConnection connection;
    private Session session;
    private Topic topic;

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setBrokerName(BROKER_NAME);
        broker.start();
        broker.waitUntilStarted();

        connection = (ActiveMQConnection) new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false")
                .createConnection();
        connection.setClientID("pull-client");
        connection.getPrefetchPolicy().setAll(0);
        connection.start();
        session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        topic = session.createTopic("test.shared.pull");
    }

    @After
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testUnsharedDurableConsumerPullsItsMessages() throws Exception {
        assertPullsItsMessages(session.createDurableSubscriber(topic, SUBSCRIPTION_NAME));
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedDurableConsumerPullsItsMessages() throws Exception {
        assertPullsItsMessages(session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME));
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedNonDurableConsumerPullsItsMessages() throws Exception {
        assertPullsItsMessages(session.createSharedConsumer(topic, SUBSCRIPTION_NAME));
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedDurableReceiveTimesOutWithoutAMessage() throws Exception {
        assertReceiveTimesOutWithoutAMessage(session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME));
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedNonDurableReceiveTimesOutWithoutAMessage() throws Exception {
        assertReceiveTimesOutWithoutAMessage(session.createSharedConsumer(topic, SUBSCRIPTION_NAME));
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedDurableReceiveNoWait() throws Exception {
        assertReceiveNoWait(session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME));
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedNonDurableReceiveNoWait() throws Exception {
        assertReceiveNoWait(session.createSharedConsumer(topic, SUBSCRIPTION_NAME));
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedDurableConsumerThatDoesNotPullGetsNothing() throws Exception {
        MessageConsumer pulling = session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
        MessageConsumer idle = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)
                .createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
        send(MESSAGE_COUNT);

        for (int i = 0; i < MESSAGE_COUNT; i++) {
            assertNotNull("message " + i, pulling.receive(RECEIVE_TIMEOUT));
        }
        assertNull(idle.receiveNoWait());
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedNonDurablePullIsAnsweredToTheConsumerThatSentIt() throws Exception {
        MessageConsumer pulling = session.createSharedConsumer(topic, SUBSCRIPTION_NAME);
        connection.getPrefetchPolicy().setAll(10);
        MessageConsumer prefetching = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)
                .createSharedConsumer(topic, SUBSCRIPTION_NAME);
        send(MESSAGE_COUNT);

        // every message went to the consumer with a prefetch
        assertNull(pulling.receiveNoWait());
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            assertNotNull("message " + i, prefetching.receive(RECEIVE_TIMEOUT));
        }
    }

    @Test(timeout = TEST_TIMEOUT)
    public void testSharedDurableReceiveTimeoutIsNotCutShortByAnEarlierPull() throws Exception {
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME);
        var sender = Executors.newSingleThreadScheduledExecutor();
        try {
            // arrives while the first receive waits, well before its timeout
            var sent = sender.schedule(() -> {
                send(1);
                return null;
            }, 100, TimeUnit.MILLISECONDS);
            assertNotNull(consumer.receive(1500));
            sent.get();

            // the timeout of the first receive passes during this one
            long start = System.nanoTime();
            assertNull(consumer.receive(2000));
            long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue("waited " + waited + " ms", waited >= 1900);
        } finally {
            sender.shutdownNow();
        }
    }

    private void assertPullsItsMessages(MessageConsumer consumer) throws Exception {
        send(MESSAGE_COUNT);
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            assertNotNull("message " + i, consumer.receive(RECEIVE_TIMEOUT));
        }
    }

    private void assertReceiveTimesOutWithoutAMessage(MessageConsumer consumer) throws Exception {
        assertNull(consumer.receive(200));
        send(1);
        assertNotNull(consumer.receive(RECEIVE_TIMEOUT));
    }

    private void assertReceiveNoWait(MessageConsumer consumer) throws Exception {
        assertNull(consumer.receiveNoWait());
        send(1);
        assertNotNull(consumer.receiveNoWait());
        assertNull(consumer.receiveNoWait());
    }

    private void send(int count) throws JMSException {
        try (Session sendSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                MessageProducer producer = sendSession.createProducer(topic)) {
            for (int i = 0; i < count; i++) {
                producer.send(sendSession.createTextMessage("msg-" + i));
            }
        }
    }
}
