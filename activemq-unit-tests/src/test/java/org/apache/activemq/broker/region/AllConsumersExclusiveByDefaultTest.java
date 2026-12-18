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
package org.apache.activemq.broker.region;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.Connection;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * The policy allConsumersExclusiveByDefault can change while the queue has consumers, for example with the
 * runtimeConfigurationPlugin. The queue has to pick its exclusive consumer again then.
 */
@Category(ParallelTest.class)
public class AllConsumersExclusiveByDefaultTest {

    private static final String QUEUE = "EXCLUSIVE.POLICY";
    private static final int COUNT = 30;

    private BrokerService broker;
    private Connection connection;
    private Session producerSession;
    private MessageProducer producer;
    private Queue queue;
    private final List<Counter> consumers = new ArrayList<>();

    /** A consumer that counts its messages. */
    private final class Counter {
        private final AtomicInteger received = new AtomicInteger();
        private final MessageConsumer consumer;

        private Counter(String options) throws Exception {
            consumer = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)
                    .createConsumer(new ActiveMQQueue(QUEUE + "?consumer.prefetchSize=1" + options));
            consumer.setMessageListener(message -> received.incrementAndGet());
            consumers.add(this);
        }
    }

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setBrokerName("exclusivePolicy");
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.start();
        broker.waitUntilStarted();

        connection = new ActiveMQConnectionFactory("vm://exclusivePolicy?create=false").createConnection();
        connection.start();
        producerSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        producer = producerSession.createProducer(new ActiveMQQueue(QUEUE));
        queue = (Queue) broker.getDestination(new ActiveMQQueue(QUEUE));
    }

    @After
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
        broker.stop();
        broker.waitUntilStopped();
    }

    @Test(timeout = 60000)
    public void turnedOff() throws Exception {
        queue.setAllConsumersExclusiveByDefault(true);
        Counter first = new Counter("");
        Counter second = new Counter("");
        assertExclusive(first);

        queue.setAllConsumersExclusiveByDefault(false);
        assertShared(first, second);
    }

    @Test(timeout = 60000)
    public void turnedOffAndTheExclusiveConsumerLeaves() throws Exception {
        queue.setAllConsumersExclusiveByDefault(true);
        Counter first = new Counter("");
        Counter second = new Counter("");
        Counter third = new Counter("");
        assertExclusive(first);

        queue.setAllConsumersExclusiveByDefault(false);
        first.consumer.close();
        assertShared(second, third);
    }

    @Test(timeout = 60000)
    public void turnedOffWhileMessagesWait() throws Exception {
        queue.setAllConsumersExclusiveByDefault(true);
        Session blocked = connection.createSession(false, Session.CLIENT_ACKNOWLEDGE);
        MessageConsumer exclusive = blocked.createConsumer(new ActiveMQQueue(QUEUE + "?consumer.prefetchSize=1"));
        Counter second = new Counter("");
        send();
        assertNotNull("the exclusive consumer has a message", exclusive.receive(5000));
        assertEquals("the others wait", 0, second.received.get());

        // nothing else happens on the queue, so the change has to start the dispatch
        queue.setAllConsumersExclusiveByDefault(false);
        assertTrue("the waiting messages go to the other consumer, received " + second.received,
                Wait.waitFor(() -> second.received.get() >= COUNT - 2, 10000, 50));
    }

    @Test(timeout = 60000)
    public void turnedOffWithAConsumerThatAskedForIt() throws Exception {
        queue.setAllConsumersExclusiveByDefault(true);
        Counter first = new Counter("");
        Counter asked = new Counter("&consumer.exclusive=true");
        assertExclusive(first);

        queue.setAllConsumersExclusiveByDefault(false);
        assertExclusive(asked);
    }

    @Test(timeout = 60000)
    public void turnedOn() throws Exception {
        Counter first = new Counter("");
        Counter second = new Counter("");
        assertShared(first, second);

        queue.setAllConsumersExclusiveByDefault(true);
        Counter exclusive = assertOneExclusive();

        // a later consumer does not take over
        new Counter("");
        assertExclusive(exclusive);
    }

    @Test(timeout = 60000)
    public void turnedOnWithAnExclusiveConsumer() throws Exception {
        new Counter("");
        Counter asked = new Counter("&consumer.exclusive=true");
        assertExclusive(asked);

        queue.setAllConsumersExclusiveByDefault(true);
        assertExclusive(asked);
    }

    @Test(timeout = 60000)
    public void aConsumerThatAskedForItLeaves() throws Exception {
        queue.setAllConsumersExclusiveByDefault(true);
        Counter asked = new Counter("&consumer.exclusive=true");
        new Counter("");
        new Counter("");
        assertExclusive(asked);

        asked.consumer.close();
        consumers.remove(asked);
        assertOneExclusive();
    }

    @Test(timeout = 60000)
    public void anotherConsumerLeaves() throws Exception {
        queue.setAllConsumersExclusiveByDefault(true);
        Counter first = new Counter("");
        Counter second = new Counter("");
        Counter third = new Counter("");
        assertExclusive(first);

        second.consumer.close();
        assertExclusive(first);

        first.consumer.close();
        assertExclusive(third);
    }

    @Test(timeout = 60000)
    public void theConsumerWithTheHighestPriorityIsPicked() throws Exception {
        new Counter("");
        Counter high = new Counter("&consumer.priority=10");
        new Counter("&consumer.priority=5");

        queue.setAllConsumersExclusiveByDefault(true);
        assertExclusive(high);
    }

    @Test(timeout = 60000)
    public void aBrowserIsNotTheExclusiveConsumer() throws Exception {
        queue.setAllConsumersExclusiveByDefault(true);
        assertABrowserDoesNotStopConsumers(new ActiveMQQueue(QUEUE), "");
    }

    @Test(timeout = 60000)
    public void aBrowserThatAsksForItIsNotTheExclusiveConsumer() throws Exception {
        assertABrowserDoesNotStopConsumers(new ActiveMQQueue(QUEUE + "?consumer.exclusive=true"), "&consumer.exclusive=true");
    }

    private void assertABrowserDoesNotStopConsumers(ActiveMQQueue browsed, String options) throws Exception {
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        try (QueueBrowser browser = session.createBrowser(browsed)) {
            browser.getEnumeration();
            assertTrue("the queue has the browser", Wait.waitFor(() -> queue.getConsumers().size() == 1, 5000, 25));
            Counter consumer = new Counter(options);
            assertExclusive(consumer);
        }
    }

    private void send() throws Exception {
        for (int i = 0; i < COUNT; i++) {
            producer.send(producerSession.createMessage());
        }
    }

    /** Sends messages and waits until the consumers have all of them. */
    private void sendAndReceive() throws Exception {
        for (Counter counter : consumers) {
            counter.received.set(0);
        }
        send();
        assertTrue("received " + received() + " of " + COUNT, Wait.waitFor(() -> total() == COUNT, 10000, 25));
    }

    private void assertExclusive(Counter expected) throws Exception {
        sendAndReceive();
        assertEquals("one consumer has all messages: " + received(), COUNT, expected.received.get());
    }

    private Counter assertOneExclusive() throws Exception {
        sendAndReceive();
        Counter exclusive = null;
        for (Counter counter : consumers) {
            if (counter.received.get() == COUNT) {
                exclusive = counter;
            }
        }
        assertNotNull("one consumer has all messages: " + received(), exclusive);
        return exclusive;
    }

    private void assertShared(Counter... expected) throws Exception {
        sendAndReceive();
        for (Counter counter : expected) {
            assertTrue("each consumer has messages: " + received(), counter.received.get() > 0);
        }
    }

    private int total() {
        return consumers.stream().mapToInt(counter -> counter.received.get()).sum();
    }

    private String received() {
        return consumers.stream().map(counter -> counter.received.toString()).toList().toString();
    }
}
