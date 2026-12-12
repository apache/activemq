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
package org.apache.activemq.broker.region;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.atomic.AtomicReference;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.EmptyBroker;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.MessagePull;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.usage.SystemUsage;
import org.apache.activemq.util.Wait;
import org.junit.Before;
import org.junit.Test;

/**
 * Consumer selection and prefetch accounting used by both kinds of shared
 * topic subscription.
 */
public class SharedSubscriptionConsumersTest {

    private SharedTopicSubscription owner;
    private SharedSubscriptionConsumers consumers;

    @Before
    public void setUp() throws Exception {
        var brokerService = new BrokerService();
        brokerService.setPersistent(false);
        var broker = new EmptyBroker() {
            @Override
            public BrokerService getBrokerService() {
                return brokerService;
            }
        };
        owner = new SharedTopicSubscription(broker, new SystemUsage(),
                createContext("owner"), createConsumerInfo("owner", 1, 1, 10));
        consumers = new SharedSubscriptionConsumers(owner);
    }

    private ConnectionContext createContext(String connId) {
        var ctx = new ConnectionContext();
        ctx.setClientId(connId);
        return ctx;
    }

    private ConsumerInfo createConsumerInfo(String connId, int sessionNum, int consumerNum,
            int prefetch) {
        var consumerId = new ConsumerId(new SessionId(new ConnectionId(connId), sessionNum), consumerNum);
        var info = new ConsumerInfo(consumerId);
        info.setDestination(new ActiveMQTopic("test.topic"));
        info.setPrefetchSize(prefetch);
        info.setSubscriptionName("sharedSub");
        return info;
    }

    @Test
    public void testConsumerStateIsFullWhenDispatchedEqualsPrefetch() {
        var cs = new SharedSubscriptionConsumers.ConsumerState(
                createContext("c1"), createConsumerInfo("c1", 1, 1, 5));

        assertFalse(cs.isFull());

        cs.dispatched = 5;
        assertTrue(cs.isFull());
    }

    @Test
    public void testConsumerStateWithZeroPrefetchIsFullUntilItPulls() {
        var cs = new SharedSubscriptionConsumers.ConsumerState(
                createContext("c1"), createConsumerInfo("c1", 1, 1, 0));

        assertTrue(cs.isFull());
        assertEquals(0, cs.countBeforeFull());

        cs.pullCredit = 2;
        assertFalse(cs.isFull());
        assertEquals(2, cs.countBeforeFull());
    }

    @Test
    public void testConsumerStateCountBeforeFull() {
        var cs = new SharedSubscriptionConsumers.ConsumerState(
                createContext("c1"), createConsumerInfo("c1", 1, 1, 10));

        assertEquals(10, cs.countBeforeFull());

        cs.dispatched = 7;
        assertEquals(3, cs.countBeforeFull());

        cs.dispatched = 10;
        assertEquals(0, cs.countBeforeFull());
    }

    @Test
    public void testSelectSingleConsumer() {
        var info = createConsumerInfo("conn-1", 1, 1, 10);
        consumers.add(createContext("conn-1"), info);

        var selected = consumers.select();
        assertNotNull(selected);
        assertEquals(info.getConsumerId(), selected.info.getConsumerId());
    }

    @Test
    public void testSelectReturnsNullWhenEmpty() {
        assertNull(consumers.select());
        assertTrue("No consumer can take a message", consumers.isFull());
    }

    @Test
    public void testSelectRoundRobin() {
        consumers.add(createContext("conn-1"), createConsumerInfo("conn-1", 1, 1, 10));
        consumers.add(createContext("conn-2"), createConsumerInfo("conn-2", 1, 2, 10));

        var first = consumers.select();
        var second = consumers.select();
        var third = consumers.select();

        assertNotEquals("Should round-robin between consumers",
                first.info.getConsumerId(), second.info.getConsumerId());
        assertEquals("Should wrap around to first consumer",
                first.info.getConsumerId(), third.info.getConsumerId());
    }

    @Test
    public void testSelectSkipsFull() {
        var info2 = createConsumerInfo("conn-2", 1, 2, 10);
        consumers.add(createContext("conn-1"), createConsumerInfo("conn-1", 1, 1, 2));
        consumers.add(createContext("conn-2"), info2);

        // Fill consumer 1
        consumers.select().dispatched = 2;

        // Next select should skip full consumer 1 and return consumer 2
        var selected = consumers.select();
        assertNotNull(selected);
        assertEquals(info2.getConsumerId(), selected.info.getConsumerId());
        assertFalse(consumers.isFull());
        assertEquals(10, consumers.countBeforeFull());
    }

    @Test
    public void testSelectSkipsZeroPrefetchConsumerUntilItPulls() throws Exception {
        var pulling = createConsumerInfo("conn-1", 1, 1, 0);
        consumers.add(createContext("conn-1"), pulling);

        assertNull(consumers.select());
        assertTrue(consumers.isFull());

        var pull = new MessagePull();
        pull.setConsumerId(pulling.getConsumerId());
        consumers.pull(pull);

        assertEquals(1, consumers.countBeforeFull());
        assertEquals(pulling.getConsumerId(), consumers.select().info.getConsumerId());
    }

    @Test
    public void testSelectReturnsNullWhenAllFull() {
        consumers.add(createContext("conn-1"), createConsumerInfo("conn-1", 1, 1, 1));
        consumers.add(createContext("conn-2"), createConsumerInfo("conn-2", 1, 2, 1));

        // Fill both consumers
        consumers.select().dispatched = 1;
        consumers.select().dispatched = 1;

        assertNull("All full: should return null", consumers.select());
        assertTrue(consumers.isFull());
        assertEquals(0, consumers.countBeforeFull());
    }

    /**
     * Dispatch picks a consumer and delivers to it while holding the
     * subscription's dispatch lock. A consumer that leaves at that moment
     * has to stay in the list until the dispatch is done, or the pick can
     * run past the end of a list that just got shorter.
     */
    @Test
    public void testRemoveWaitsForDispatchInProgress() throws Exception {
        var info1 = createConsumerInfo("conn-1", 1, 1, 10);
        consumers.add(createContext("conn-1"), info1);
        consumers.add(createContext("conn-2"), createConsumerInfo("conn-2", 1, 2, 10));

        var failure = new AtomicReference<Exception>();
        var remover = new Thread(() -> {
            try {
                consumers.remove(info1.getConsumerId());
            } catch (Exception e) {
                failure.set(e);
            }
        });

        synchronized (owner.dispatchLock) {
            remover.start();
            assertTrue("remove should wait for the dispatch lock", Wait.waitFor(
                    () -> remover.getState() == Thread.State.BLOCKED, 5000, 10));
            assertEquals("consumer left during a dispatch", 2, consumers.size());
        }

        remover.join(5000);
        assertFalse(remover.isAlive());
        assertNull(failure.get());
        assertEquals(1, consumers.size());
    }
}
