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
package org.apache.activemq.broker.jmx;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;

import javax.management.Attribute;
import javax.management.MBeanServer;
import javax.management.ObjectName;

import jakarta.jms.Connection;
import jakarta.jms.MessageConsumer;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * The queue shows in JMX if all its consumers are exclusive, and which consumer is the exclusive one.
 */
@Category(ParallelTest.class)
public class QueueExclusiveConsumerViewTest {

    private static final String QUEUE = "EXCLUSIVE.VIEW";
    private static final String POLICY = "AllConsumersExclusiveByDefault";
    private static final String EXCLUSIVE_CONSUMER = "ExclusiveConsumer";

    private BrokerService broker;
    private MBeanServer mbeanServer;
    private Connection connection;
    private Session session;

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setBrokerName("exclusiveView");
        broker.setPersistent(false);
        broker.setUseJmx(true);
        broker.getManagementContext().setCreateConnector(false);
        broker.setDestinations(new ActiveMQQueue[] { new ActiveMQQueue(QUEUE), new ActiveMQQueue(QUEUE + ".2") });
        broker.start();
        broker.waitUntilStarted();
        mbeanServer = broker.getManagementContext().getMBeanServer();

        connection = new ActiveMQConnectionFactory("vm://exclusiveView?create=false").createConnection();
        connection.start();
        session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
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
    public void thePolicyCanBeChanged() throws Exception {
        assertFalse((Boolean) attribute(QUEUE, POLICY));
        assertNull("no consumers", attribute(QUEUE, EXCLUSIVE_CONSUMER));

        MessageConsumer first = consumer(QUEUE);
        MessageConsumer second = consumer(QUEUE);
        assertNull("the queue is shared", attribute(QUEUE, EXCLUSIVE_CONSUMER));

        mbeanServer.setAttribute(queueName(QUEUE), new Attribute(POLICY, true));
        assertTrue((Boolean) attribute(QUEUE, POLICY));
        assertFalse("only the one queue has changed", (Boolean) attribute(QUEUE + ".2", POLICY));
        String exclusive = (String) attribute(QUEUE, EXCLUSIVE_CONSUMER);
        assertTrue("one of the two: " + exclusive, List.of(id(first), id(second)).contains(exclusive));

        mbeanServer.setAttribute(queueName(QUEUE), new Attribute(POLICY, false));
        assertFalse((Boolean) attribute(QUEUE, POLICY));
        assertNull("the queue is shared again", attribute(QUEUE, EXCLUSIVE_CONSUMER));
    }

    @Test(timeout = 60000)
    public void anotherConsumerIsSelected() throws Exception {
        consumer(QUEUE);
        MessageConsumer first = consumer(QUEUE + "?consumer.exclusive=true");
        MessageConsumer second = consumer(QUEUE + "?consumer.exclusive=true");
        assertEquals(id(first), attribute(QUEUE, EXCLUSIVE_CONSUMER));

        MessageConsumer high = consumer(QUEUE + "?consumer.exclusive=true&consumer.priority=10");
        assertEquals("a higher priority takes over", id(high), attribute(QUEUE, EXCLUSIVE_CONSUMER));

        high.close();
        first.close();
        assertConsumers(2);
        assertEquals("the last one with the option", id(second), attribute(QUEUE, EXCLUSIVE_CONSUMER));

        second.close();
        assertConsumers(1);
        assertNull("no consumer with the option", attribute(QUEUE, EXCLUSIVE_CONSUMER));
    }

    @Test(timeout = 60000)
    public void aWildcardConsumerIsExclusiveOnOneQueueOnly() throws Exception {
        MessageConsumer wildcard = consumer("EXCLUSIVE.>?consumer.exclusive=true");
        MessageConsumer high = consumer(QUEUE + "?consumer.exclusive=true&consumer.priority=10");

        assertEquals(id(high), attribute(QUEUE, EXCLUSIVE_CONSUMER));
        assertEquals(id(wildcard), attribute(QUEUE + ".2", EXCLUSIVE_CONSUMER));
    }

    @Test(timeout = 60000)
    public void aBrowserIsNotShown() throws Exception {
        mbeanServer.setAttribute(queueName(QUEUE), new Attribute(POLICY, true));
        try (QueueBrowser browser = session.createBrowser(new ActiveMQQueue(QUEUE))) {
            browser.getEnumeration();
            assertConsumers(1);
            assertNull(attribute(QUEUE, EXCLUSIVE_CONSUMER));
        }
    }

    /** The id is made of three attributes of the consumer, so the consumer can be found with it. */
    @Test(timeout = 60000)
    public void theIdLeadsToTheConsumer() throws Exception {
        mbeanServer.setAttribute(queueName(QUEUE), new Attribute(POLICY, true));
        consumer(QUEUE);
        consumer(QUEUE);

        List<String> ids = new ArrayList<>();
        for (ObjectName subscription : subscriptions(QUEUE)) {
            ids.add(mbeanServer.getAttribute(subscription, "ConnectionId") + ":"
                    + mbeanServer.getAttribute(subscription, "SessionId") + ":"
                    + mbeanServer.getAttribute(subscription, "SubscriptionId"));
        }
        String exclusive = (String) attribute(QUEUE, EXCLUSIVE_CONSUMER);
        assertTrue(exclusive + " is one of " + ids, ids.contains(exclusive));
    }

    private MessageConsumer consumer(String queue) throws Exception {
        return session.createConsumer(new ActiveMQQueue(queue));
    }

    /** A client does not wait until the broker has removed its consumer. */
    private void assertConsumers(int expected) throws Exception {
        assertTrue("consumers of the queue: " + expected, Wait.waitFor(() -> subscriptions(QUEUE).length == expected, 5000, 25));
    }

    private static String id(MessageConsumer consumer) {
        return ((ActiveMQMessageConsumer) consumer).getConsumerId().toString();
    }

    private ObjectName[] subscriptions(String queue) throws Exception {
        return (ObjectName[]) attribute(queue, "Subscriptions");
    }

    private Object attribute(String queue, String name) throws Exception {
        return mbeanServer.getAttribute(queueName(queue), name);
    }

    private ObjectName queueName(String queue) throws Exception {
        return BrokerMBeanSupport.createDestinationName(broker.getBrokerObjectName(), new ActiveMQQueue(queue));
    }
}
