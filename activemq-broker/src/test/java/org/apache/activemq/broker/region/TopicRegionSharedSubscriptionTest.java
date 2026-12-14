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

import static org.junit.Assert.*;

import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.JMSException;

import org.apache.activemq.ActiveMQErrorCode;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.region.Subscription;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.RemoveSubscriptionInfo;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.util.SubscriptionKey;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class TopicRegionSharedSubscriptionTest {

    private BrokerService brokerService;

    @Before
    public void setUp() throws Exception {
        brokerService = new BrokerService();
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.setBrokerName("shared-test");
        brokerService.start();
        brokerService.waitUntilStarted();
    }

    @After
    public void tearDown() throws Exception {
        if (brokerService != null) {
            brokerService.stop();
            brokerService.waitUntilStopped();
        }
    }

    private ConnectionContext createContext(String clientId) throws Exception {
        ConnectionContext ctx = new ConnectionContext();
        ctx.setClientId(clientId);
        ctx.setBroker(brokerService.getBroker());
        return ctx;
    }

    private ConsumerInfo createSharedConsumerInfo(String connId, int session, int consumer,
            String subName, boolean durable) {
        ConnectionId cid = new ConnectionId(connId);
        SessionId sid = new SessionId(cid, session);
        ConsumerId consumerId = new ConsumerId(sid, consumer);
        ConsumerInfo info = new ConsumerInfo(consumerId);
        info.setDestination(new ActiveMQTopic("test.shared.topic"));
        info.setPrefetchSize(10);
        info.setSubscriptionName(subName);
        info.setShared(true);
        info.setDurable(durable);
        return info;
    }

    private ConsumerInfo createNormalConsumerInfo(String connId, int session, int consumer) {
        ConnectionId cid = new ConnectionId(connId);
        SessionId sid = new SessionId(cid, session);
        ConsumerId consumerId = new ConsumerId(sid, consumer);
        ConsumerInfo info = new ConsumerInfo(consumerId);
        info.setDestination(new ActiveMQTopic("test.normal.topic"));
        info.setPrefetchSize(10);
        return info;
    }

    @Test
    public void testSharedDurableCreatesCorrectType() throws Exception {
        ConnectionContext ctx = createContext("client-1");
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "durSub", true);

        Subscription sub = brokerService.getBroker().addConsumer(ctx, info);
        assertNotNull(sub);
        assertTrue("Should create SharedDurableTopicSubscription",
                sub instanceof SharedDurableTopicSubscription);
    }

    @Test
    public void testSharedDurableSecondConsumerJoins() throws Exception {
        ConnectionContext ctx1 = createContext(null);
        ConsumerInfo info1 = createSharedConsumerInfo("conn-1", 1, 1, "durSub", true);
        Subscription sub1 = brokerService.getBroker().addConsumer(ctx1, info1);

        ConnectionContext ctx2 = createContext(null);
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "durSub", true);
        Subscription sub2 = brokerService.getBroker().addConsumer(ctx2, info2);

        assertSame("Second consumer should join same subscription", sub1, sub2);
        assertEquals(2, ((SharedDurableTopicSubscription) sub1).getConsumerCount());
    }

    @Test
    public void testSharedDurableRemoveOneConsumer() throws Exception {
        ConnectionContext ctx1 = createContext(null);
        ConsumerInfo info1 = createSharedConsumerInfo("conn-1", 1, 1, "durSub", true);
        Subscription sub = brokerService.getBroker().addConsumer(ctx1, info1);

        ConnectionContext ctx2 = createContext(null);
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "durSub", true);
        brokerService.getBroker().addConsumer(ctx2, info2);

        brokerService.getBroker().removeConsumer(ctx2, info2);

        SharedDurableTopicSubscription shared = (SharedDurableTopicSubscription) sub;
        assertEquals("One consumer should remain", 1, shared.getConsumerCount());
        assertTrue(shared.hasConsumers());
    }

    @Test
    public void testSharedDurableRemoveAllConsumersPreserves() throws Exception {
        ConnectionContext ctx = createContext("client-1");
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "durSub", true);
        brokerService.getBroker().addConsumer(ctx, info);

        brokerService.getBroker().removeConsumer(ctx, info);

        // Durable subscription should still exist (deactivated, not destroyed)
        // A new consumer with the same name should be able to join
        ConnectionContext ctx2 = createContext("client-2");
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "durSub", true);
        Subscription sub2 = brokerService.getBroker().addConsumer(ctx2, info2);
        assertNotNull(sub2);
        assertTrue(sub2 instanceof SharedDurableTopicSubscription);
    }

    @Test
    public void testUnsubscribeTakesASharedDurableOutOfTheRegion() throws Exception {
        ConnectionContext ctx = createContext("ID:conn-1");
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "durSub", true);
        brokerService.getBroker().addConsumer(ctx, info);
        brokerService.getBroker().removeConsumer(ctx, info);
        assertEquals(1, topicRegion().getDurableSubscriptions().size());

        // from another connection, which has no client id of its own either
        RemoveSubscriptionInfo remove = new RemoveSubscriptionInfo();
        remove.setClientId("ID:conn-2");
        remove.setClientIdGenerated(true);
        remove.setSubscriptionName("durSub");
        brokerService.getBroker().removeSubscription(createContext("ID:conn-2"), remove);

        assertTrue(topicRegion().getDurableSubscriptions().isEmpty());
    }

    // The region keeps a guard object for each consumer it adds. The guard
    // goes when the consumer is removed.
    @Test
    public void testSharedDurableConsumerLeavesNoGuardBehind() throws Exception {
        assertNoGuardLeftBehind(true);
    }

    @Test
    public void testSharedNonDurableConsumerLeavesNoGuardBehind() throws Exception {
        assertNoGuardLeftBehind(false);
    }

    private void assertNoGuardLeftBehind(boolean durable) throws Exception {
        final int before = guardCount();
        ConnectionContext ctx = createContext(null);
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "guardSub", durable);
        brokerService.getBroker().addConsumer(ctx, info);
        assertEquals(before + 1, guardCount());

        brokerService.getBroker().removeConsumer(ctx, info);
        assertEquals(before, guardCount());
    }

    private int guardCount() {
        final var guards = topicRegion().consumerChangeMutexMap;
        synchronized (guards) {
            return guards.size();
        }
    }

    private TopicRegion topicRegion() {
        return (TopicRegion) ((RegionBroker) brokerService.getRegionBroker()).getTopicRegion();
    }

    // A consumer that joins while the last consumer of a shared durable
    // subscription is leaving waits for the leave. Otherwise the subscription
    // is activated and deactivated at the same time.
    @Test
    public void testSharedDurableJoinWaitsForLeaveInProgress() throws Exception {
        ConnectionContext ctx1 = createContext(null);
        ConsumerInfo info1 = createSharedConsumerInfo("conn-1", 1, 1, "durSub", true);
        var sub = (SharedDurableTopicSubscription) brokerService.getBroker().addConsumer(ctx1, info1);
        ConnectionContext ctx2 = createContext(null);
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "durSub", true);

        var failure = new AtomicReference<Exception>();
        var leaving = new Thread(() -> {
            try {
                brokerService.getBroker().removeConsumer(ctx1, info1);
            } catch (Exception e) {
                failure.set(e);
            }
        });
        var joining = new Thread(() -> {
            try {
                brokerService.getBroker().addConsumer(ctx2, info2);
            } catch (Exception e) {
                failure.set(e);
            }
        });

        // a consumer leaves under the subscription's pending lock, so the leave stops there
        synchronized (sub.pendingLock) {
            leaving.start();
            assertTrue("the leave is in progress", Wait.waitFor(
                    () -> leaving.getState() == Thread.State.BLOCKED, 5000, 10));
            joining.start();
            assertTrue("the join has gone as far as it can", Wait.waitFor(
                    () -> joining.getState() != Thread.State.NEW && joining.getState() != Thread.State.RUNNABLE,
                    5000, 10));
            assertEquals("the join waits for the leave", 1, sub.getConsumerCount());
        }

        leaving.join(5000);
        joining.join(5000);
        assertNull(failure.get());
        assertTrue(sub.isActive());
        assertEquals(1, sub.getConsumerCount());
    }

    // Two consumers join a shared durable subscription that has none. The
    // second arrives while the first is still activating the subscription,
    // and does not take its place.
    @Test
    public void testSharedDurableJoinWaitsForJoinInProgress() throws Exception {
        ConnectionContext ctx0 = createContext(null);
        ConsumerInfo info0 = createSharedConsumerInfo("conn-0", 1, 1, "durSub", true);
        var sub = (SharedDurableTopicSubscription) brokerService.getBroker().addConsumer(ctx0, info0);
        brokerService.getBroker().removeConsumer(ctx0, info0);
        assertFalse(sub.isActive());

        ConnectionContext ctx1 = createContext(null);
        ConsumerInfo info1 = createSharedConsumerInfo("conn-1", 1, 1, "durSub", true);
        ConnectionContext ctx2 = createContext(null);
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "durSub", true);

        var failure = new AtomicReference<Exception>();
        var first = new Thread(() -> {
            try {
                brokerService.getBroker().addConsumer(ctx1, info1);
            } catch (Exception e) {
                failure.set(e);
            }
        });
        var second = new Thread(() -> {
            try {
                brokerService.getBroker().addConsumer(ctx2, info2);
            } catch (Exception e) {
                failure.set(e);
            }
        });

        // activating the subscription takes its pending lock, so the first join stops there
        synchronized (sub.pendingLock) {
            first.start();
            assertTrue("the first join is in progress", Wait.waitFor(
                    () -> sub.getConsumerCount() == 1 && first.getState() == Thread.State.BLOCKED, 5000, 10));
            second.start();
            assertTrue("the second join has gone as far as it can", Wait.waitFor(
                    () -> second.getState() != Thread.State.NEW && second.getState() != Thread.State.RUNNABLE,
                    5000, 10));
        }

        first.join(5000);
        second.join(5000);
        assertNull(failure.get());
        assertTrue(sub.isActive());
        assertEquals("both consumers are attached", 2, sub.getConsumerCount());
    }

    @Test
    public void testSharedNonDurableCreatesCorrectType() throws Exception {
        ConnectionContext ctx = createContext("client-1");
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "nonDurSub", false);

        Subscription sub = brokerService.getBroker().addConsumer(ctx, info);
        assertNotNull(sub);
        assertTrue("Should create SharedTopicSubscription",
                sub instanceof SharedTopicSubscription);
    }

    @Test
    public void testSharedNonDurableSecondConsumerJoins() throws Exception {
        ConnectionContext ctx1 = createContext(null);
        ConsumerInfo info1 = createSharedConsumerInfo("conn-1", 1, 1, "nonDurSub", false);
        Subscription sub1 = brokerService.getBroker().addConsumer(ctx1, info1);

        ConnectionContext ctx2 = createContext(null);
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "nonDurSub", false);
        Subscription sub2 = brokerService.getBroker().addConsumer(ctx2, info2);

        assertSame("Second consumer should join same subscription", sub1, sub2);
        assertEquals(2, ((SharedTopicSubscription) sub1).getConsumerCount());
    }

    @Test
    public void testSharedNonDurableRemoveLastConsumerDestroys() throws Exception {
        ConnectionContext ctx = createContext("client-1");
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "nonDurSub", false);
        brokerService.getBroker().addConsumer(ctx, info);

        brokerService.getBroker().removeConsumer(ctx, info);

        // Non-durable should be destroyed — a new consumer creates a fresh subscription
        ConnectionContext ctx2 = createContext("client-2");
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "nonDurSub", false);
        Subscription sub2 = brokerService.getBroker().addConsumer(ctx2, info2);
        assertNotNull(sub2);
        assertTrue(sub2 instanceof SharedTopicSubscription);
    }

    // A shared consumer forwarded by a network bridge has a subscription of
    // its own. A local consumer of the same subscription name does not join
    // it, nor what is left of it once the bridge consumer has gone.
    @Test
    public void testLocalConsumerDoesNotJoinTheSubscriptionOfANetworkConsumer() throws Exception {
        ConnectionContext bridgeContext = createContext(null);
        ConsumerInfo bridged = createNetworkSharedConsumerInfo();
        Subscription bridgeSubscription = brokerService.getBroker().addConsumer(bridgeContext, bridged);

        ConnectionContext localContext = createContext(null);
        ConsumerInfo local = createSharedConsumerInfo("conn-1", 1, 1, "nonDurSub", false);
        Subscription localSubscription = brokerService.getBroker().addConsumer(localContext, local);

        assertNotSame(bridgeSubscription, localSubscription);
        assertEquals(1, ((SharedTopicSubscription) localSubscription).getConsumerCount());
    }

    @Test
    public void testLocalConsumerDoesNotJoinWhatANetworkConsumerLeftBehind() throws Exception {
        ConnectionContext bridgeContext = createContext(null);
        ConsumerInfo bridged = createNetworkSharedConsumerInfo();
        Subscription bridgeSubscription = brokerService.getBroker().addConsumer(bridgeContext, bridged);
        brokerService.getBroker().removeConsumer(bridgeContext, bridged);

        ConnectionContext localContext = createContext(null);
        ConsumerInfo local = createSharedConsumerInfo("conn-1", 1, 1, "nonDurSub", false);
        Subscription localSubscription = brokerService.getBroker().addConsumer(localContext, local);

        assertNotSame(bridgeSubscription, localSubscription);
        assertTrue("the subscription of the local consumer is on the topic", brokerService
                .getDestination(new ActiveMQTopic("test.shared.topic")).getConsumers().contains(localSubscription));
    }

    private ConsumerInfo createNetworkSharedConsumerInfo() {
        ConsumerInfo info = createSharedConsumerInfo("bridge", 1, 1, "nonDurSub", false);
        info.addNetworkConsumerId(new ConsumerId(new SessionId(new ConnectionId("remote"), 1), 1));
        return info;
    }

    @Test
    public void testNormalConsumerPassesThrough() throws Exception {
        ConnectionContext ctx = createContext("client-1");
        ConsumerInfo info = createNormalConsumerInfo("conn-1", 1, 1);

        Subscription sub = brokerService.getBroker().addConsumer(ctx, info);
        assertNotNull(sub);
        assertFalse("Normal consumer should NOT create shared subscription",
                sub instanceof SharedTopicSubscription);
        assertFalse(sub instanceof SharedDurableTopicSubscription);
    }

    @Test(expected = JMSException.class)
    public void testSelectorMismatchOnJoinThrows() throws Exception {
        ConnectionContext ctx1 = createContext(null);
        ConsumerInfo info1 = createSharedConsumerInfo("conn-1", 1, 1, "selSub", true);
        info1.setSelector("color = 'red'");
        brokerService.getBroker().addConsumer(ctx1, info1);

        ConnectionContext ctx2 = createContext(null);
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "selSub", true);
        info2.setSelector("color = 'blue'");
        brokerService.getBroker().addConsumer(ctx2, info2);
    }

    @Test
    public void testMatchingSelectorAllowsJoin() throws Exception {
        ConnectionContext ctx1 = createContext(null);
        ConsumerInfo info1 = createSharedConsumerInfo("conn-1", 1, 1, "selSub", true);
        info1.setSelector("color = 'red'");
        Subscription sub1 = brokerService.getBroker().addConsumer(ctx1, info1);

        ConnectionContext ctx2 = createContext(null);
        ConsumerInfo info2 = createSharedConsumerInfo("conn-2", 1, 2, "selSub", true);
        info2.setSelector("color = 'red'");
        Subscription sub2 = brokerService.getBroker().addConsumer(ctx2, info2);

        assertSame(sub1, sub2);
    }

    @Test
    public void testSharedDurableWithNullClientId() throws Exception {
        ConnectionContext ctx = createContext(null);
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "noClientSub", true);

        Subscription sub = brokerService.getBroker().addConsumer(ctx, info);
        assertNotNull(sub);
        assertTrue(sub instanceof SharedDurableTopicSubscription);
    }

    @Test
    public void testSharedNonDurableWithNullClientId() throws Exception {
        ConnectionContext ctx = createContext(null);
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, "noClientSub", false);

        Subscription sub = brokerService.getBroker().addConsumer(ctx, info);
        assertNotNull(sub);
        assertTrue(sub instanceof SharedTopicSubscription);
    }

    @Test(expected = JMSException.class)
    public void testSharedConsumerWithoutSubscriptionNameIsRejected() throws Exception {
        ConnectionContext ctx = createContext("client-1");
        ConsumerInfo info = createSharedConsumerInfo("conn-1", 1, 1, null, false);

        brokerService.getBroker().addConsumer(ctx, info);
    }

    @Test(expected = JMSException.class)
    public void testSharedToUnsharedConflictThrows() throws Exception {
        ConnectionContext ctx1 = createContext("client-1");
        ConsumerInfo sharedInfo = createSharedConsumerInfo("conn-1", 1, 1, "conflictSub", true);
        brokerService.getBroker().addConsumer(ctx1, sharedInfo);

        ConnectionContext ctx2 = createContext("client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-2", 1, 2, "conflictSub");
        brokerService.getBroker().addConsumer(ctx2, unsharedInfo);
    }

    @Test(expected = JMSException.class)
    public void testUnsharedToSharedConflictThrows() throws Exception {
        ConnectionContext ctx1 = createContext("client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-1", 1, 1, "conflictSub");
        brokerService.getBroker().addConsumer(ctx1, unsharedInfo);

        ConnectionContext ctx2 = createContext("client-1");
        ConsumerInfo sharedInfo = createSharedConsumerInfo("conn-2", 1, 2, "conflictSub", true);
        brokerService.getBroker().addConsumer(ctx2, sharedInfo);
    }

    @Test
    public void testDowngradeEnabledConvertsSharedToUnshared() throws Exception {
        BrokerService convBroker = restartWithConversion("conv-test-1", false, true);

        ConnectionContext ctx1 = createContext(convBroker, "client-1");
        ConsumerInfo sharedInfo = createClientIdSharedConsumerInfo("conn-1", 1, 1, "convertSub", true);
        convBroker.getBroker().addConsumer(ctx1, sharedInfo);
        convBroker.getBroker().removeConsumer(ctx1, sharedInfo);

        ConnectionContext ctx2 = createContext(convBroker, "client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-2", 1, 2, "convertSub");
        Subscription sub = convBroker.getBroker().addConsumer(ctx2, unsharedInfo);
        assertNotNull(sub);
        assertFalse("Should be unshared after conversion", sub instanceof SharedDurableTopicSubscription);
    }

    @Test
    public void testUpgradeEnabledConvertsUnsharedToShared() throws Exception {
        BrokerService convBroker = restartWithConversion("conv-test-2", true, false);

        ConnectionContext ctx1 = createContext(convBroker, "client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-1", 1, 1, "convertSub");
        convBroker.getBroker().addConsumer(ctx1, unsharedInfo);
        convBroker.getBroker().removeConsumer(ctx1, unsharedInfo);

        ConnectionContext ctx2 = createContext(convBroker, "client-1");
        ConsumerInfo sharedInfo = createClientIdSharedConsumerInfo("conn-2", 1, 2, "convertSub", true);
        Subscription sub = convBroker.getBroker().addConsumer(ctx2, sharedInfo);
        assertNotNull(sub);
        assertTrue("Should be shared after conversion", sub instanceof SharedDurableTopicSubscription);
    }

    // each direction has its own switch
    @Test
    public void testUpgradeEnabledDoesNotAllowDowngrade() throws Exception {
        BrokerService convBroker = restartWithConversion("conv-test-3", true, false);

        ConnectionContext ctx1 = createContext(convBroker, "client-1");
        ConsumerInfo sharedInfo = createClientIdSharedConsumerInfo("conn-1", 1, 1, "convertSub", true);
        convBroker.getBroker().addConsumer(ctx1, sharedInfo);
        convBroker.getBroker().removeConsumer(ctx1, sharedInfo);

        ConnectionContext ctx2 = createContext(convBroker, "client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-2", 1, 2, "convertSub");
        JMSException conflict = assertThrows(JMSException.class,
                () -> convBroker.getBroker().addConsumer(ctx2, unsharedInfo));
        assertEquals(ActiveMQErrorCode.SUBSCRIPTION_TYPE_CONFLICT, conflict.getErrorCode());
        assertTrue("the subscription stays shared",
                durableSubscription(convBroker, "client-1", "convertSub") instanceof SharedDurableTopicSubscription);
    }

    @Test
    public void testDowngradeEnabledDoesNotAllowUpgrade() throws Exception {
        BrokerService convBroker = restartWithConversion("conv-test-4", false, true);

        ConnectionContext ctx1 = createContext(convBroker, "client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-1", 1, 1, "convertSub");
        convBroker.getBroker().addConsumer(ctx1, unsharedInfo);
        convBroker.getBroker().removeConsumer(ctx1, unsharedInfo);

        ConnectionContext ctx2 = createContext(convBroker, "client-1");
        ConsumerInfo sharedInfo = createClientIdSharedConsumerInfo("conn-2", 1, 2, "convertSub", true);
        JMSException conflict = assertThrows(JMSException.class,
                () -> convBroker.getBroker().addConsumer(ctx2, sharedInfo));
        assertEquals(ActiveMQErrorCode.SUBSCRIPTION_TYPE_CONFLICT, conflict.getErrorCode());
        assertFalse("the subscription stays unshared",
                durableSubscription(convBroker, "client-1", "convertSub") instanceof SharedDurableTopicSubscription);
    }

    // a subscription is never converted out from under its consumers
    @Test
    public void testUpgradeRefusedWhileUnsharedConsumerAttached() throws Exception {
        BrokerService convBroker = restartWithConversion("conv-test-5", true, true);

        ConnectionContext ctx1 = createContext(convBroker, "client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-1", 1, 1, "convertSub");
        convBroker.getBroker().addConsumer(ctx1, unsharedInfo);

        ConnectionContext ctx2 = createContext(convBroker, "client-1");
        ConsumerInfo sharedInfo = createClientIdSharedConsumerInfo("conn-2", 1, 2, "convertSub", true);
        JMSException inUse = assertThrows(JMSException.class,
                () -> convBroker.getBroker().addConsumer(ctx2, sharedInfo));
        assertEquals(ActiveMQErrorCode.SUBSCRIPTION_IN_USE, inUse.getErrorCode());

        DurableTopicSubscription existing = durableSubscription(convBroker, "client-1", "convertSub");
        assertFalse("the subscription stays unshared", existing instanceof SharedDurableTopicSubscription);
        assertTrue("the attached consumer keeps its subscription", existing.isActive());

        // once the consumer has gone the subscription can be converted
        convBroker.getBroker().removeConsumer(ctx1, unsharedInfo);
        Subscription sub = convBroker.getBroker().addConsumer(ctx2, sharedInfo);
        assertTrue(sub instanceof SharedDurableTopicSubscription);
    }

    @Test
    public void testDowngradeRefusedWhileSharedConsumersAttached() throws Exception {
        BrokerService convBroker = restartWithConversion("conv-test-6", true, true);

        ConnectionContext ctx1 = createContext(convBroker, "client-1");
        ConsumerInfo sharedInfo = createClientIdSharedConsumerInfo("conn-1", 1, 1, "convertSub", true);
        convBroker.getBroker().addConsumer(ctx1, sharedInfo);

        ConnectionContext ctx2 = createContext(convBroker, "client-1");
        ConsumerInfo unsharedInfo = createDurableConsumerInfo("conn-2", 1, 2, "convertSub");
        JMSException inUse = assertThrows(JMSException.class,
                () -> convBroker.getBroker().addConsumer(ctx2, unsharedInfo));
        assertEquals(ActiveMQErrorCode.SUBSCRIPTION_IN_USE, inUse.getErrorCode());

        DurableTopicSubscription existing = durableSubscription(convBroker, "client-1", "convertSub");
        assertTrue("the subscription stays shared", existing instanceof SharedDurableTopicSubscription);
        assertTrue("the attached consumer keeps its subscription", existing.isActive());

        // once the last consumer has gone the subscription can be converted
        convBroker.getBroker().removeConsumer(ctx1, sharedInfo);
        Subscription sub = convBroker.getBroker().addConsumer(ctx2, unsharedInfo);
        assertFalse(sub instanceof SharedDurableTopicSubscription);
    }

    // a shared consumer on a connection whose client id the application set
    private ConsumerInfo createClientIdSharedConsumerInfo(String connId, int session, int consumer,
            String subName, boolean durable) {
        ConsumerInfo info = createSharedConsumerInfo(connId, session, consumer, subName, durable);
        info.setUserSpecifiedClientId(true);
        return info;
    }

    // replaces the broker from setUp, which tearDown then stops
    private BrokerService restartWithConversion(String name, boolean upgrade, boolean downgrade) throws Exception {
        brokerService.stop();
        brokerService.waitUntilStopped();

        brokerService = new BrokerService();
        brokerService.setTopicSubscriptionUpgradeEnabled(upgrade);
        brokerService.setTopicSubscriptionDowngradeEnabled(downgrade);
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.setBrokerName(name);
        brokerService.start();
        brokerService.waitUntilStarted();
        return brokerService;
    }

    private static ConnectionContext createContext(BrokerService broker, String clientId) throws Exception {
        ConnectionContext ctx = new ConnectionContext();
        ctx.setClientId(clientId);
        ctx.setBroker(broker.getBroker());
        return ctx;
    }

    private static DurableTopicSubscription durableSubscription(BrokerService broker, String clientId, String name) {
        TopicRegion region = (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
        return region.getDurableSubscription(new SubscriptionKey(clientId, name));
    }

    private ConsumerInfo createDurableConsumerInfo(String connId, int session, int consumer,
            String subName) {
        ConnectionId cid = new ConnectionId(connId);
        SessionId sid = new SessionId(cid, session);
        ConsumerId consumerId = new ConsumerId(sid, consumer);
        ConsumerInfo info = new ConsumerInfo(consumerId);
        info.setDestination(new ActiveMQTopic("test.shared.topic"));
        info.setPrefetchSize(10);
        info.setSubscriptionName(subName);
        return info;
    }
}
