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
package org.apache.activemq.broker;

import java.lang.management.ManagementFactory;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.Connection;
import jakarta.jms.InvalidClientIDException;
import jakarta.jms.JMSException;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.region.DurableTopicSubscription;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.SubscriptionRecovery;
import org.apache.activemq.broker.region.Topic;
import org.apache.activemq.broker.region.TopicRegion;
import org.apache.activemq.broker.region.policy.NoSubscriptionRecoveryPolicy;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.util.Wait;
import org.apache.activemq.util.Wait.Condition;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;


public class LinkStealingTest {

    private static final Logger LOG = LoggerFactory.getLogger(LinkStealingTest.class);

    private BrokerService brokerService;
    private final AtomicReference<Throwable> removeException = new AtomicReference<Throwable>();

    private String stealableConnectionURI;
    private String unstealableConnectionURI;

    @Before
    public void setUp() throws Exception {
        brokerService = new BrokerService();
        brokerService.setPersistent(false);
        brokerService.setPlugins(new BrokerPlugin[] { new BrokerPluginSupport() {
            @Override
            public void removeConnection(ConnectionContext context, ConnectionInfo info, Throwable error) throws Exception {
                LOG.info("Remove Connection called for connection [{}] with error: {}", info.getConnectionId(), error);
                removeException.set(error);
                super.removeConnection(context, info, error);
            }
        }});

        stealableConnectionURI = brokerService.addConnector("tcp://0.0.0.0:0?allowLinkStealing=true").getPublishableConnectString();
        unstealableConnectionURI = brokerService.addConnector("tcp://0.0.0.0:0?allowLinkStealing=false").getPublishableConnectString();

        brokerService.start();
    }

    @After
    public void tearDown() throws Exception {
        if (brokerService != null) {
            brokerService.stop();
            brokerService = null;
        }
    }

    @Test(timeout = 60000)
    public void testStealLinkFails() throws Exception {
        final String clientID = "ThisIsAClientId";
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(unstealableConnectionURI);
        Connection connection1 = factory.createConnection();
        connection1.setClientID(clientID);
        connection1.start();

        try {
            Connection connection2 = factory.createConnection();
            connection2.setClientID(clientID);
            connection2.start();
            fail("Should not have been able to steal the link.");
        } catch (InvalidClientIDException e) {
            LOG.info("Caught expected error on trying to steal link: {}", e.getMessage());
            LOG.trace("Error: ", e);
        }
    }

    @Test(timeout = 60000)
    public void testStealLinkSuccess() throws Exception {
        final String clientID = "ThisIsAClientId";
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(stealableConnectionURI);
        Connection connection1 = factory.createConnection();
        connection1.setClientID(clientID);
        connection1.start();

        try {
            Connection connection2 = factory.createConnection();
            connection2.setClientID(clientID);
            connection2.start();
        } catch (InvalidClientIDException e) {
            LOG.info("Should not have failed while stealing the link: {}", e.getMessage());
            LOG.info("Error details: ", e);
            fail("Shouldn't have failed when stealing the link");
        } catch (Throwable error) {
            LOG.info("Unexpected exception ", error);
            fail("Unexcpected exception causes test failure");
        }

        //Need to wait because removeConnection might not be called yet
        assertTrue(Wait.waitFor(new Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                return removeException.get() != null;
            }
        }, 5000, 100));

        LOG.info("removeException: {}", removeException.get().getMessage());
    }

    @Test(timeout = 15_000)
    public void testStaleDurableConsumerCleanupDoesNotDeactivateReplacement() throws Exception {
        var regionBroker = (RegionBroker) brokerService.getBroker().getAdaptor(RegionBroker.class);
        var topicRegion = (TopicRegion) regionBroker.getTopicRegion();
        var originalContext = brokerService.getAdminConnectionContext().copy();
        originalContext.setClientId("durable-client");
        var replacementContext = originalContext.copy();
        replacementContext.setConnector(brokerService.getTransportConnectors().get(0));

        var cleanupStarted = new CompletableFuture<Thread>();
        var finishCleanup = new CountDownLatch(1);
        var original = new ConsumerInfo(new ConsumerId("original:1:1")) {
            @Override
            public long getLastDeliveredSequenceId() {
                // Pause cleanup after it has checked ownership but before it deactivates.
                cleanupStarted.complete(Thread.currentThread());
                try {
                    assertTrue("Cleanup was not released", finishCleanup.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                return super.getLastDeliveredSequenceId();
            }
        };
        original.setDestination(new ActiveMQTopic("events"));
        original.setSubscriptionName("durable");
        var subscription = (DurableTopicSubscription) topicRegion.addConsumer(originalContext, original);
        var replacement = original.copy();
        replacement.setConsumerId(new ConsumerId("replacement:1:1"));

        var executor = Executors.newFixedThreadPool(2);
        try {
            var cleanup = executor.submit(() -> {
                topicRegion.removeConsumer(originalContext, original);
                return null;
            });
            var cleanupThread = cleanupStarted.get(3, TimeUnit.SECONDS);
            var reattachThread = new CompletableFuture<Thread>();
            var reattach = executor.submit(() -> {
                reattachThread.complete(Thread.currentThread());
                return topicRegion.addConsumer(replacementContext, replacement);
            });
            long reattachThreadId = reattachThread.get(3, TimeUnit.SECONDS).getId();
            var threads = ManagementFactory.getThreadMXBean();
            // Let reattach either finish or wait for cleanup, then let cleanup resume.
            assertTrue("Reattach did not reach the handoff", Wait.waitFor(() -> {
                var thread = threads.getThreadInfo(reattachThreadId);
                return reattach.isDone() || (thread != null && thread.getLockOwnerId() == cleanupThread.getId());
            }, 3_000, 10));
            finishCleanup.countDown();

            assertSame(subscription, reattach.get(3, TimeUnit.SECONDS));
            cleanup.get(3, TimeUnit.SECONDS);
            assertTrue("Stale cleanup deactivated the replacement consumer", subscription.isActive());
        } finally {
            finishCleanup.countDown();
            executor.shutdownNow();
        }
    }

    @Test(timeout = 15_000)
    public void testLinkStealingWaitsForDurableActivation() throws Exception {
        var regionBroker = (RegionBroker) brokerService.getBroker().getAdaptor(RegionBroker.class);
        var topicRegion = (TopicRegion) regionBroker.getTopicRegion();
        var originalContext = brokerService.getAdminConnectionContext().copy();
        originalContext.setClientId("durable-client");
        var replacementContext = originalContext.copy();
        replacementContext.setConnector(brokerService.getTransportConnectors().get(0));

        var original = new ConsumerInfo(new ConsumerId("original:1:1"));
        original.setDestination(new ActiveMQTopic("events"));
        original.setSubscriptionName("durable");
        original.setRetroactive(true);
        var replacement = original.copy();
        replacement.setConsumerId(new ConsumerId("replacement:1:1"));

        var activationEntered = new CompletableFuture<Thread>();
        var finishActivation = new CountDownLatch(1);
        var topic = (Topic) brokerService.getDestination(original.getDestination());
        topic.setSubscriptionRecoveryPolicy(new NoSubscriptionRecoveryPolicy() {
            @Override
            public void recover(ConnectionContext context, Topic topic, SubscriptionRecovery sub) throws Exception {
                if (context == originalContext) {
                    // Reentrant broker extensions cannot wait for their own activation.
                    assertThrows(JMSException.class, () -> topicRegion.addConsumer(replacementContext, replacement));
                    activationEntered.complete(Thread.currentThread());
                    assertTrue("Activation was not released", finishActivation.await(5, TimeUnit.SECONDS));
                }
            }
        });

        var executor = Executors.newFixedThreadPool(2);
        try {
            var originalAttach = executor.submit(() -> topicRegion.addConsumer(originalContext, original));
            Thread activating = activationEntered.get(3, TimeUnit.SECONDS);
            var replacementEntered = new CompletableFuture<Thread>();
            var handoff = executor.submit(() -> {
                replacementEntered.complete(Thread.currentThread());
                return topicRegion.addConsumer(replacementContext, replacement);
            });
            Thread replacing = replacementEntered.get(3, TimeUnit.SECONDS);
            var threads = ManagementFactory.getThreadMXBean();
            // Do not release activation until the replacement has attempted the overlapping attach.
            assertTrue("Replacement did not reach the handoff", Wait.waitFor(() -> {
                var thread = threads.getThreadInfo(replacing.getId());
                return handoff.isDone() || (thread != null && (thread.getThreadState() == Thread.State.WAITING
                        || thread.getLockOwnerId() == activating.getId()));
            }, 3_000, 10));
            assertFalse("Replacement completed while activation was still paused", handoff.isDone());
            finishActivation.countDown();

            var subscription = (DurableTopicSubscription) originalAttach.get(3, TimeUnit.SECONDS);
            assertSame(subscription, handoff.get(3, TimeUnit.SECONDS));
            topicRegion.removeConsumer(originalContext, original);
            assertSame(replacementContext, subscription.getContext());
            assertTrue("Replacement must own the active durable subscription", subscription.isActive());
        } finally {
            finishActivation.countDown();
            executor.shutdownNow();
        }
    }

    @Test(timeout = 15_000)
    public void testLinkStealingWaitsForChangedDurable() throws Exception {
        var regionBroker = (RegionBroker) brokerService.getBroker().getAdaptor(RegionBroker.class);
        var topicRegion = (TopicRegion) regionBroker.getTopicRegion();
        var originalContext = brokerService.getAdminConnectionContext().copy();
        originalContext.setClientId("durable-client");
        var replacementContext = originalContext.copy();
        replacementContext.setConnector(brokerService.getTransportConnectors().get(0));

        var changing = new AtomicBoolean();
        var changeEntered = new CompletableFuture<Thread>();
        var finishChange = new CountDownLatch(1);
        var original = new ConsumerInfo(new ConsumerId("original:1:1")) {
            @Override
            public long getLastDeliveredSequenceId() {
                // Pause while the old durable is removed and the changed one is not registered yet.
                if (changing.get()) {
                    changeEntered.complete(Thread.currentThread());
                    try {
                        assertTrue("Change was not released", finishChange.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                return super.getLastDeliveredSequenceId();
            }
        };
        original.setDestination(new ActiveMQTopic("events"));
        original.setSubscriptionName("durable");
        topicRegion.addConsumer(originalContext, original);
        topicRegion.removeConsumer(originalContext, original);

        var changed = original.copy();
        changed.setConsumerId(new ConsumerId("changed:1:1"));
        changed.setSelector("color = 'red'");
        var replacement = changed.copy();
        replacement.setConsumerId(new ConsumerId("replacement:1:1"));
        changing.set(true);

        var executor = Executors.newFixedThreadPool(2);
        try {
            var change = executor.submit(() -> topicRegion.addConsumer(originalContext, changed));
            changeEntered.get(3, TimeUnit.SECONDS);
            var replacementEntered = new CompletableFuture<Thread>();
            var handoff = executor.submit(() -> {
                replacementEntered.complete(Thread.currentThread());
                return topicRegion.addConsumer(replacementContext, replacement);
            });
            Thread replacing = replacementEntered.get(3, TimeUnit.SECONDS);
            var threads = ManagementFactory.getThreadMXBean();
            // Do not release the change until the replacement has attempted the overlapping attach.
            assertTrue("Replacement did not reach the handoff", Wait.waitFor(() -> {
                var thread = threads.getThreadInfo(replacing.getId());
                return handoff.isDone() || (thread != null && thread.getThreadState() == Thread.State.WAITING);
            }, 3_000, 10));
            finishChange.countDown();

            var subscription = (DurableTopicSubscription) change.get(3, TimeUnit.SECONDS);
            assertSame(subscription, handoff.get(3, TimeUnit.SECONDS));
            assertSame(replacementContext, subscription.getContext());
            assertTrue("Replacement must own the active durable subscription", subscription.isActive());
        } finally {
            finishChange.countDown();
            executor.shutdownNow();
        }
    }

    @Test(timeout = 15_000)
    public void testStaleConsumerIdDoesNotDeactivateReplacementOnSameConnection() throws Exception {
        var regionBroker = (RegionBroker) brokerService.getBroker().getAdaptor(RegionBroker.class);
        var topicRegion = (TopicRegion) regionBroker.getTopicRegion();
        var context = brokerService.getAdminConnectionContext().copy();
        context.setClientId("durable-client");

        var original = new ConsumerInfo(new ConsumerId("consumer:1:1"));
        original.setDestination(new ActiveMQTopic("events"));
        original.setSubscriptionName("durable");
        var subscription = (DurableTopicSubscription) topicRegion.addConsumer(context, original);
        topicRegion.removeConsumer(context, original);

        var replacement = original.copy();
        replacement.setConsumerId(new ConsumerId("consumer:1:2"));
        assertSame(subscription, topicRegion.addConsumer(context, replacement));

        // A second cleanup for the original consumer arrives after reattach on the same connection.
        topicRegion.removeConsumer(context, original);
        assertTrue("Stale consumer ID deactivated the replacement", subscription.isActive());

        topicRegion.removeConsumer(context, replacement);
        assertFalse("Closing the replacement should deactivate the subscription", subscription.isActive());
    }
}
