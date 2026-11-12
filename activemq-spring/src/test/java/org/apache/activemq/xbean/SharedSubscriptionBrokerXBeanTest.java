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
package org.apache.activemq.xbean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.apache.activemq.broker.BrokerFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.TopicRegion;
import org.junit.After;
import org.junit.Test;

/**
 * Shows the broker settings that matter for shared subscriptions when the
 * broker is wired from Spring XML, and verifies they reach the broker.
 *
 * @see "src/test/resources/spring/shared-subscription-broker.xml"
 */
public class SharedSubscriptionBrokerXBeanTest {

    private BrokerService broker;

    @After
    public void tearDown() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
            broker = null;
        }
    }

    @Test
    public void testUpgradeAttributeIsAppliedToTheBroker() throws Exception {
        broker = createBroker();

        assertEquals("sharedSubscriptionXBeanBroker", broker.getBrokerName());
        assertTrue("topicSubscriptionUpgradeEnabled=\"true\" in the XML must reach the bean",
                broker.isTopicSubscriptionUpgradeEnabled());
        assertFalse("the downgrade switch is separate and was not set",
                broker.isTopicSubscriptionDowngradeEnabled());
    }

    @Test
    public void testConversionIsOffByDefault() {
        assertFalse(new BrokerService().isTopicSubscriptionUpgradeEnabled());
        assertFalse(new BrokerService().isTopicSubscriptionDowngradeEnabled());
    }

    /**
     * The store keeps the shared flag of a durable subscription only from
     * OpenWire v13, and the default store version is lower.
     */
    @Test
    public void testStoreOpenWireVersionAttributeIsApplied() throws Exception {
        broker = createBroker();

        assertEquals(13, broker.getStoreOpenWireVersion());
        assertTrue("v13 must be an upgrade over the broker default",
                13 > new BrokerService().getStoreOpenWireVersion());
    }

    @Test
    public void testConversionSettingsReachTheTopicRegion() throws Exception {
        broker = createBroker();
        broker.start();
        broker.waitUntilStarted();

        TopicRegion region = (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
        assertTrue(region.isTopicSubscriptionUpgradeEnabled());
        assertFalse(region.isTopicSubscriptionDowngradeEnabled());
    }

    private BrokerService createBroker() throws Exception {
        return BrokerFactory.createBroker("xbean:spring/shared-subscription-broker.xml");
    }
}
