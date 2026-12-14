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
import static org.junit.Assert.assertTrue;

import jakarta.jms.Connection;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQTopic;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * The region keeps a guard object for each consumer it adds. A closed
 * consumer of a durable subscription must not leave its guard behind.
 */
public class DurableConsumerGuardTest {

    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("test.guard.topic");
    private static final String CLIENT_ID = "guard-client";
    private static final String SUBSCRIPTION = "guard-sub";

    private BrokerService brokerService;
    private TopicRegion topicRegion;

    @Before
    public void setUp() throws Exception {
        brokerService = new BrokerService();
        brokerService.setBrokerName("guard-test");
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.setAdvisorySupport(false);
        brokerService.start();
        brokerService.waitUntilStarted();
        topicRegion = (TopicRegion) ((RegionBroker) brokerService.getRegionBroker()).getTopicRegion();
    }

    @After
    public void tearDown() throws Exception {
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    @Test(timeout = 30000)
    public void testClosedDurableConsumerLeavesNoGuard() throws Exception {
        subscribeAndClose(null);

        assertEquals(1, topicRegion.getDurableSubscriptions().size());
        assertEquals(0, guardCount());
    }

    @Test(timeout = 30000)
    public void testUnsubscribeAfterReattachLeavesNoGuard() throws Exception {
        subscribeAndClose(null);
        subscribeAndClose(null);
        unsubscribe();

        assertTrue(topicRegion.getDurableSubscriptions().isEmpty());
        assertEquals(0, guardCount());
    }

    @Test(timeout = 30000)
    public void testUnsubscribeAfterSelectorChangeLeavesNoGuard() throws Exception {
        subscribeAndClose("colour = 'red'");
        // a new selector replaces the subscription
        subscribeAndClose("colour = 'blue'");
        subscribeAndClose("colour = 'blue'");
        unsubscribe();

        assertTrue(topicRegion.getDurableSubscriptions().isEmpty());
        assertEquals(0, guardCount());
    }

    // the close of the connection is synchronous, so the broker has removed the consumer on return
    private void subscribeAndClose(String selector) throws Exception {
        try (var connection = createConnection()) {
            var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createDurableSubscriber(TOPIC, SUBSCRIPTION, selector, false);
        }
    }

    private void unsubscribe() throws Exception {
        try (var connection = createConnection()) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).unsubscribe(SUBSCRIPTION);
        }
    }

    private Connection createConnection() throws Exception {
        var factory = new ActiveMQConnectionFactory("vm://guard-test?create=false");
        factory.setWatchTopicAdvisories(false);
        var connection = factory.createConnection();
        connection.setClientID(CLIENT_ID);
        connection.start();
        return connection;
    }

    private int guardCount() {
        final var guards = topicRegion.consumerChangeMutexMap;
        synchronized (guards) {
            return guards.size();
        }
    }
}
