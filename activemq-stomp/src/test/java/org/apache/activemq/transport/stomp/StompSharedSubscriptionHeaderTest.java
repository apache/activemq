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
package org.apache.activemq.transport.stomp;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.stream.Collectors;

import org.apache.activemq.broker.region.DurableTopicSubscription;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.SharedDurableTopicSubscription;
import org.apache.activemq.broker.region.SharedTopicSubscription;
import org.apache.activemq.broker.region.TopicRegion;
import org.junit.Test;

/**
 * A SUBSCRIBE frame cannot ask for a shared subscription through the
 * activemq. headers that configure the consumer.
 */
public class StompSharedSubscriptionHeaderTest extends StompTestSupport {

    @Test(timeout = 60000)
    public void testSharedSubscriptionHeadersAreIgnored() throws Exception {
        stompConnect();
        stompConnection.sendFrame("CONNECT\n" + "login:system\n" + "passcode:manager\n" + "client-id:test\n\n" + Stomp.NULL);
        assertTrue(stompConnection.receiveFrame().startsWith("CONNECTED"));

        stompConnection.sendFrame("SUBSCRIBE\n" + "destination:/topic/" + getQueueName() + "\n" + "ack:auto\n"
                + "activemq.subscriptionName:test\n"
                + "activemq.shared:true\n"
                + "activemq.durable:true\n"
                + "activemq.userSpecifiedClientId:true\n"
                + "receipt:subscribed\n\n" + Stomp.NULL);
        var receipt = stompConnection.receiveFrame();
        assertTrue(receipt, receipt.startsWith("RECEIPT"));

        var topicRegion = (TopicRegion) ((RegionBroker) brokerService.getRegionBroker()).getTopicRegion();
        var subscriptions = topicRegion.getSubscriptions().values().stream()
                .filter(sub -> "test".equals(sub.getConsumerInfo().getSubscriptionName()))
                .collect(Collectors.toList());

        assertEquals(1, subscriptions.size());
        var subscription = subscriptions.get(0);
        assertTrue("An ordinary durable subscription: " + subscription.getClass(),
                subscription instanceof DurableTopicSubscription);
        assertFalse(subscription instanceof SharedDurableTopicSubscription);
        assertFalse(subscription instanceof SharedTopicSubscription);
        assertFalse(subscription.getConsumerInfo().isShared());
        assertFalse(subscription.getConsumerInfo().isUserSpecifiedClientId());
    }
}
