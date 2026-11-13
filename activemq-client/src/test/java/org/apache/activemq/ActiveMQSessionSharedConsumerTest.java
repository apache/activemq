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
package org.apache.activemq;

import static org.junit.Assert.*;

import java.util.Queue;

import jakarta.jms.Connection;
import jakarta.jms.InvalidDestinationException;
import jakarta.jms.InvalidSelectorException;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.ConfigurationException;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConsumerInfo;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class ActiveMQSessionSharedConsumerTest {

    private Connection connection;
    private ActiveMQSession session;
    private StubTransport transport;

    @Before
    public void setUp() throws Exception {
        transport = new StubTransport();
        ActiveMQConnectionFactory factory =
                new ActiveMQConnectionFactory("tcp://localhost:61616") {
                    @Override
                    protected org.apache.activemq.transport.Transport createTransport() {
                        return transport;
                    }
                };
        connection = factory.createConnection();
        session = (ActiveMQSession) connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
    }

    @After
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    public void testCreateSharedConsumer() throws Exception {
        ActiveMQTopic topic = new ActiveMQTopic("test.topic");
        MessageConsumer consumer = session.createSharedConsumer(topic, "mySub");
        assertNotNull(consumer);

        ConsumerInfo sent = findSharedConsumerInfo();
        assertNotNull("Should have sent a shared ConsumerInfo to broker", sent);
        assertTrue(sent.isShared());
        assertFalse("Non-durable shared consumer", sent.isDurable());
        assertEquals("mySub", sent.getSubscriptionName());
    }

    @Test
    public void testCreateSharedConsumerWithSelector() throws Exception {
        ActiveMQTopic topic = new ActiveMQTopic("test.topic");
        MessageConsumer consumer = session.createSharedConsumer(topic, "mySub", "color = 'blue'");
        assertNotNull(consumer);

        ConsumerInfo sent = findSharedConsumerInfo();
        assertTrue(sent.isShared());
        assertFalse(sent.isDurable());
        assertEquals("color = 'blue'", sent.getSelector());
    }

    @Test(expected = InvalidDestinationException.class)
    public void testCreateSharedConsumerNullTopic() throws Exception {
        session.createSharedConsumer(null, "mySub");
    }

    @Test(expected = JMSException.class)
    public void testCreateSharedConsumerNullName() throws Exception {
        session.createSharedConsumer(new ActiveMQTopic("t"), null);
    }

    @Test(expected = JMSException.class)
    public void testCreateSharedConsumerEmptyName() throws Exception {
        session.createSharedConsumer(new ActiveMQTopic("t"), "");
    }

    @Test
    public void testCreateSharedDurableConsumer() throws Exception {
        ActiveMQTopic topic = new ActiveMQTopic("test.topic");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "durSub");
        assertNotNull(consumer);

        ConsumerInfo sent = findSharedConsumerInfo();
        assertNotNull("Should have sent a shared ConsumerInfo to broker", sent);
        assertTrue(sent.isShared());
        assertTrue("Should be durable", sent.isDurable());
        assertEquals("durSub", sent.getSubscriptionName());
    }

    @Test
    public void testCreateSharedDurableConsumerWithSelector() throws Exception {
        ActiveMQTopic topic = new ActiveMQTopic("test.topic");
        MessageConsumer consumer = session.createSharedDurableConsumer(topic, "durSub", "price > 10");
        assertNotNull(consumer);

        ConsumerInfo sent = findSharedConsumerInfo();
        assertTrue(sent.isShared());
        assertTrue(sent.isDurable());
        assertEquals("price > 10", sent.getSelector());
    }

    @Test(expected = InvalidDestinationException.class)
    public void testCreateSharedDurableConsumerNullTopic() throws Exception {
        session.createSharedDurableConsumer(null, "durSub");
    }

    @Test(expected = JMSException.class)
    public void testCreateSharedDurableConsumerNullName() throws Exception {
        session.createSharedDurableConsumer(new ActiveMQTopic("t"), null);
    }

    @Test
    public void testCreateSharedConsumerInvalidSelector() throws Exception {
        var topic = new ActiveMQTopic("test.topic");
        assertThrows(InvalidSelectorException.class,
            () -> session.createSharedConsumer(topic, "mySub", "color = = 'blue'"));
        assertNull("Nothing should reach the broker", findTestTopicConsumerInfo());
    }

    @Test
    public void testCreateSharedDurableConsumerInvalidSelector() throws Exception {
        var topic = new ActiveMQTopic("test.topic");
        assertThrows(InvalidSelectorException.class,
            () -> session.createSharedDurableConsumer(topic, "durSub", "color = = 'blue'"));
        assertNull("Nothing should reach the broker", findTestTopicConsumerInfo());
    }

    @Test
    public void testNonSharedConsumerIsNotMarkedShared() throws Exception {
        ActiveMQTopic topic = new ActiveMQTopic("test.topic");
        session.createConsumer(topic);

        ConsumerInfo shared = findSharedConsumerInfo();
        assertNull("Regular createConsumer should not send a shared ConsumerInfo", shared);

        ConsumerInfo regular = findConsumerInfo();
        assertNotNull("Regular ConsumerInfo should be sent", regular);
    }

    @Test
    public void testSharedOptionOnDestinationIsRefused() throws Exception {
        var topic = new ActiveMQTopic("test.topic?consumer.shared=true&consumer.subscriptionName=mySub");
        try {
            session.createConsumer(topic);
            fail("consumer.shared should be refused like an unknown option");
        } catch (ConfigurationException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("shared"));
        }
        assertNull("Nothing should reach the broker", findTestTopicConsumerInfo());
    }

    @Test
    public void testDurableAndClientIdOptionsOnDestinationAreRefused() throws Exception {
        for (String option : new String[] {"consumer.durable=true", "consumer.userSpecifiedClientId=true"}) {
            try {
                session.createSharedConsumer(new ActiveMQTopic("test.topic?" + option), "mySub");
                fail(option + " should be refused like an unknown option");
            } catch (ConfigurationException expected) {
            }
        }
        assertNull("Nothing should reach the broker", findTestTopicConsumerInfo());
    }

    @Test
    public void testSharedConsumerCannotBeUnsharedByOption() throws Exception {
        try {
            session.createSharedConsumer(new ActiveMQTopic("test.topic?consumer.shared=false"), "mySub");
            fail("consumer.shared should be refused like an unknown option");
        } catch (ConfigurationException expected) {
        }
        assertNull("Nothing should reach the broker", findTestTopicConsumerInfo());
    }

    @Test
    public void testOtherOptionsStillApplyToSharedConsumer() throws Exception {
        session.createSharedConsumer(new ActiveMQTopic("test.topic?consumer.prefetchSize=3"), "mySub");

        ConsumerInfo sent = findSharedConsumerInfo();
        assertNotNull(sent);
        assertEquals(3, sent.getPrefetchSize());
    }

    @Test
    public void testConnectionConsumerIgnoresSharedOption() throws Exception {
        var topic = new ActiveMQTopic("test.topic?consumer.shared=true&consumer.exclusive=true");
        connection.createConnectionConsumer(topic, null, null, 10);

        ConsumerInfo sent = findTestTopicConsumerInfo();
        assertNotNull(sent);
        assertFalse(sent.isShared());
        assertTrue("Other options still apply", sent.isExclusive());
    }

    private ConsumerInfo findTestTopicConsumerInfo() {
        for (Object cmd : transport.getSent()) {
            if (cmd instanceof ConsumerInfo
                    && "test.topic".equals(((ConsumerInfo) cmd).getDestination().getPhysicalName())) {
                return (ConsumerInfo) cmd;
            }
        }
        return null;
    }

    private ConsumerInfo findSharedConsumerInfo() {
        for (Object cmd : transport.getSent()) {
            if (cmd instanceof ConsumerInfo && ((ConsumerInfo) cmd).isShared()) {
                return (ConsumerInfo) cmd;
            }
        }
        return null;
    }

    private ConsumerInfo findConsumerInfo() {
        for (Object cmd : transport.getSent()) {
            if (cmd instanceof ConsumerInfo && !((ConsumerInfo) cmd).isShared()) {
                return (ConsumerInfo) cmd;
            }
        }
        return null;
    }
}
