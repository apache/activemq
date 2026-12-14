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

import jakarta.jms.InvalidDestinationRuntimeException;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.Session;

import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.transport.Transport;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies that the shared consumer methods of the JMSContext created by
 * {@link ActiveMQConnectionFactory} route through to the underlying
 * {@link ActiveMQSession} and send a shared {@link ConsumerInfo} to the broker.
 */
public class ActiveMQContextSharedConsumerTest {

    private StubTransport transport;
    private ActiveMQConnectionFactory factory;
    private JMSContext context;

    @Before
    public void setUp() {
        transport = new StubTransport();
        factory = new ActiveMQConnectionFactory("tcp://localhost:61616") {
            @Override
            protected Transport createTransport() {
                return transport;
            }
        };
    }

    @After
    public void tearDown() {
        if (context != null) {
            context.close();
        }
    }

    @Test
    public void testChildContextCreatesSharedConsumer() {
        context = factory.createContext();
        JMSContext child = context.createContext(Session.AUTO_ACKNOWLEDGE);
        try {
            child.createSharedConsumer(new ActiveMQTopic("test.topic"), "mySub");
            ConsumerInfo sent = findSharedConsumerInfo();
            assertNotNull("a child context must also send a shared ConsumerInfo", sent);
            assertTrue(sent.isShared());
        } finally {
            child.close();
        }
    }

    @Test
    public void testCreateSharedConsumerEmitsConsumerInfo() {
        context = factory.createContext();
        JMSConsumer consumer = context.createSharedConsumer(new ActiveMQTopic("test.topic"), "mySub");
        assertNotNull(consumer);

        ConsumerInfo sent = findSharedConsumerInfo();
        assertNotNull("createSharedConsumer must reach the broker as a shared ConsumerInfo", sent);
        assertTrue(sent.isShared());
        assertFalse("Non-durable shared consumer", sent.isDurable());
        assertEquals("mySub", sent.getSubscriptionName());
    }

    @Test
    public void testCreateSharedConsumerWithSelector() {
        context = factory.createContext();
        context.createSharedConsumer(new ActiveMQTopic("test.topic"), "mySub", "color = 'red'");

        ConsumerInfo sent = findSharedConsumerInfo();
        assertNotNull(sent);
        assertTrue(sent.isShared());
        assertEquals("color = 'red'", sent.getSelector());
    }

    @Test
    public void testCreateSharedDurableConsumerEmitsDurableConsumerInfo() {
        context = factory.createContext();
        context.setClientID("cts");
        context.createSharedDurableConsumer(new ActiveMQTopic("test.topic"), "myDurableSub");

        ConsumerInfo sent = findSharedConsumerInfo();
        assertNotNull("createSharedDurableConsumer must reach the broker as a shared ConsumerInfo", sent);
        assertTrue(sent.isShared());
        assertTrue("Durable shared consumer", sent.isDurable());
        assertEquals("myDurableSub", sent.getSubscriptionName());
    }

    @Test
    public void testCreateSharedDurableConsumerWithSelector() {
        context = factory.createContext();
        context.setClientID("cts");
        context.createSharedDurableConsumer(new ActiveMQTopic("test.topic"), "myDurableSub", "n > 1");

        ConsumerInfo sent = findSharedConsumerInfo();
        assertNotNull(sent);
        assertTrue(sent.isShared());
        assertTrue(sent.isDurable());
        assertEquals("n > 1", sent.getSelector());
    }

    @Test(expected = InvalidDestinationRuntimeException.class)
    public void testCreateSharedConsumerNullTopicThrows() {
        context = factory.createContext();
        context.createSharedConsumer(null, "mySub");
    }

    @Test(expected = InvalidDestinationRuntimeException.class)
    public void testCreateSharedDurableConsumerNullTopicThrows() {
        context = factory.createContext();
        context.createSharedDurableConsumer(null, "mySub");
    }

    private ConsumerInfo findSharedConsumerInfo() {
        for (Object cmd : transport.getSent()) {
            if (cmd instanceof ConsumerInfo && ((ConsumerInfo) cmd).isShared()) {
                return (ConsumerInfo) cmd;
            }
        }
        return null;
    }
}
