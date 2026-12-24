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
package org.apache.activemq.store.kahadb;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.jmx.BrokerViewMBean;
import org.apache.activemq.broker.region.AbstractRegion;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.DestinationFilter;
import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.broker.region.DurableTopicSubscription;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.Subscription;
import org.apache.activemq.broker.region.TopicRegion;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.DurableSubscriptionConflictException;
import org.apache.activemq.store.ListenableFuture;
import org.apache.activemq.store.ProxyTopicMessageStore;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.util.SubscriptionKey;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Two durable subscriptions whose client ID and subscription name produce the same
 * store key. A subscription that is rejected because the key belongs to the other one
 * must leave nothing behind in the broker or in the store, and each subscription must
 * still be able to unsubscribe or change while the other one exists on another topic.
 */
@RunWith(Parameterized.class)
public class DurableSubscriptionKeyConflictTest {

    private static final String BROKER_NAME = "subscription-key-conflict";

    @Parameterized.Parameters(name = "keepDurableSubsActive={0}, reverseIdentities={1}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] {
            {true, false}, {true, true}, {false, false}, {false, true}
        });
    }

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final boolean keepDurableSubsActive;
    // Both pairs are stored under the key "alpha:beta:gamma".
    private final String ownerClientId;
    private final String ownerSubscription;
    private final String otherClientId;
    private final String otherSubscription;
    private final AtomicBoolean rejectAfterStoreAdd = new AtomicBoolean();
    private final AtomicReference<ActiveMQTopic> addedBeforeRejection = new AtomicReference<>();
    private final AtomicBoolean pauseRollback = new AtomicBoolean();
    private final CountDownLatch rollbackStarted = new CountDownLatch(1);
    private final CountDownLatch finishRollback = new CountDownLatch(1);
    private volatile TopicCreationRace topicCreationRace;
    private final ActiveMQTopic reconnectTopic = new ActiveMQTopic("reconnect.removed");
    private final ActiveMQTopic wrappedTopic = new ActiveMQTopic("wrapped.removed");
    private final AtomicReference<Pause> pauseReconnect = new AtomicReference<>();
    private final AtomicReference<Pause> pauseRemoval = new AtomicReference<>();
    private final AtomicReference<SubscriptionKey> removalPausedOn = new AtomicReference<>();
    private final Map<SubscriptionKey, Integer> removals = new ConcurrentHashMap<>();
    private final ActiveMQTopic pausedTopic = new ActiveMQTopic("reconnect.paused");
    private final AtomicReference<Pause> pauseActivation = new AtomicReference<>();
    private final AtomicReference<Pause> pauseBeforeCursorCount = new AtomicReference<>();
    private final AtomicReference<Pause> pauseAfterCursorCount = new AtomicReference<>();
    private final CountDownLatch waitingForWrite = new CountDownLatch(1);
    private BrokerService broker;
    private KahaDBPersistenceAdapter adapter;
    private ActiveMQConnectionFactory factory;

    public DurableSubscriptionKeyConflictTest(boolean keepDurableSubsActive, boolean reverseIdentities) {
        this.keepDurableSubsActive = keepDurableSubsActive;
        ownerClientId = reverseIdentities ? "alpha" : "alpha:beta";
        ownerSubscription = reverseIdentities ? "beta:gamma" : "gamma";
        otherClientId = reverseIdentities ? "alpha:beta" : "alpha";
        otherSubscription = reverseIdentities ? "gamma" : "beta:gamma";
    }

    @Before
    public void startBroker() throws Exception {
        startBroker(false);
    }

    private void startBroker(boolean asyncStore) throws Exception {
        broker = new BrokerService();
        broker.setBrokerName(BROKER_NAME);
        broker.setKeepDurableSubsActive(keepDurableSubsActive);
        broker.setAdvisorySupport(false);
        broker.setDestinationInterceptors(new DestinationInterceptor[] {new DestinationInterceptor() {
            @Override
            public Destination intercept(Destination destination) {
                if (wrappedTopic.equals(destination.getActiveMQDestination())) {
                    // DestinationInterceptor does not require wrappers to extend DestinationFilter.
                    return mock(Destination.class, delegatesTo(destination));
                }
                if (!reconnectTopic.equals(destination.getActiveMQDestination())) {
                    return destination;
                }
                return new DestinationFilter(destination) {
                    @Override
                    public void addSubscription(ConnectionContext context, Subscription subscription) throws Exception {
                        Pause pause = pauseReconnect.getAndSet(null);
                        if (pause != null) {
                            pause.pause();
                        }
                        super.addSubscription(context, subscription);
                    }

                    @Override
                    public void removeSubscription(ConnectionContext context, Subscription subscription,
                            long lastDeliveredSequenceId) throws Exception {
                        if (subscription instanceof DurableTopicSubscription durable) {
                            removals.merge(durable.getSubscriptionKey(), 1, Integer::sum);
                            Pause pause = pauseRemoval.getAndSet(null);
                            if (pause != null) {
                                removalPausedOn.set(durable.getSubscriptionKey());
                                pause.pause();
                            }
                        }
                        super.removeSubscription(context, subscription, lastDeliveredSequenceId);
                    }
                };
            }

            @Override
            public void remove(Destination destination) {
            }

            @Override
            public void create(Broker broker, ConnectionContext context, ActiveMQDestination destination) {
            }
        }});
        broker.setUseJmx(true);
        broker.getManagementContext().setCreateConnector(false);
        adapter = new KahaDBPersistenceAdapter() {
            @Override
            public TopicMessageStore createTopicMessageStore(ActiveMQTopic destination) throws IOException {
                TopicMessageStore store = super.createTopicMessageStore(destination);
                return new ProxyTopicMessageStore(store) {
                    @Override
                    public SubscriptionInfo lookupSubscription(String clientId, String name) throws IOException {
                        if (pausedTopic.equals(destination)) {
                            Pause pause = pauseActivation.getAndSet(null);
                            if (pause != null) {
                                pause.pause();
                            }
                        }
                        SubscriptionInfo stored = super.lookupSubscription(clientId, name);
                        if (stored == null && rejectAfterStoreAdd.get() && otherClientId.equals(clientId)
                                && otherSubscription.equals(name)) {
                            TopicCreationRace race = topicCreationRace;
                            ActiveMQTopic written = addedBeforeRejection.get();
                            if (race != null && race.topic.equals(destination)) {
                                race.attachment.pause();
                            } else if (written != null && !written.equals(destination)) {
                                if (race != null) {
                                    race.rejection.pause();
                                }
                                throw new DurableSubscriptionConflictException("Reject the attach after its first store write");
                            }
                        }
                        return stored;
                    }

                    @Override
                    public int getMessageCount(String clientId, String subscriberName) throws IOException {
                        if (reconnectTopic.equals(destination)) {
                            Pause pause = pauseBeforeCursorCount.getAndSet(null);
                            if (pause != null) {
                                pause.pause();
                            }
                        }
                        int count = super.getMessageCount(clientId, subscriberName);
                        if (reconnectTopic.equals(destination)) {
                            Pause pause = pauseAfterCursorCount.getAndSet(null);
                            if (pause != null) {
                                pause.pause();
                            }
                        }
                        return count;
                    }

                    @Override
                    @SuppressWarnings("unchecked")
                    public ListenableFuture<Object> asyncAddTopicMessage(ConnectionContext context, Message message,
                            boolean canOptimize) throws IOException {
                        var write = super.asyncAddTopicMessage(context, message, canOptimize);
                        if (!asyncStore || !reconnectTopic.equals(destination)) {
                            return write;
                        }
                        var observed = (ListenableFuture<Object>) mock(ListenableFuture.class, delegatesTo(write));
                        try {
                            doAnswer(call -> {
                                waitingForWrite.countDown();
                                return write.get();
                            }).when(observed).get();
                        } catch (InterruptedException | java.util.concurrent.ExecutionException e) {
                            throw new AssertionError(e);
                        }
                        return observed;
                    }

                    @Override
                    public void addSubscription(SubscriptionInfo info, boolean retroactive) throws IOException {
                        super.addSubscription(info, retroactive);
                        if (rejectAfterStoreAdd.get() && otherClientId.equals(info.getClientId())
                                && otherSubscription.equals(info.getSubscriptionName())) {
                            addedBeforeRejection.compareAndSet(null, destination);
                        }
                    }

                    @Override
                    public void deleteSubscription(String clientId, String name) throws IOException {
                        if (destination.equals(addedBeforeRejection.get()) && otherClientId.equals(clientId)
                                && otherSubscription.equals(name) && pauseRollback.compareAndSet(true, false)) {
                            rollbackStarted.countDown();
                            try {
                                if (!finishRollback.await(5, TimeUnit.SECONDS)) {
                                    throw new IOException("Timed out waiting to finish rollback");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                        }
                        super.deleteSubscription(clientId, name);
                    }
                };
            }
        };
        adapter.setDirectory(temporaryFolder.getRoot());
        adapter.setEnableSubscriptionStatistics(true);
        adapter.setConcurrentStoreAndDispatchTopics(asyncStore);
        adapter.setCheckpointInterval(0);
        adapter.setCleanupInterval(0);
        broker.setPersistenceAdapter(adapter);
        broker.start();
        broker.waitUntilStarted();
        factory = new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false");
        factory.setWatchTopicAdvisories(false);
    }

    @After
    public void stopBroker() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 30000)
    public void testRejectedAttachLeavesNoSubscriberMBean() throws Exception {
        ActiveMQTopic topic = new ActiveMQTopic("conflict.single");
        createOfflineSubscription(ownerClientId, topic, ownerSubscription);

        BrokerViewMBean brokerView = broker.getAdminView();
        assertEquals(0, brokerView.getDurableTopicSubscribers().length);
        assertEquals(1, brokerView.getInactiveDurableTopicSubscribers().length);

        try (Connection connection = connect(otherClientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class, () -> session.createDurableSubscriber(topic, otherSubscription));
            assertEquals("Rejected subscription must not be listed as an active durable subscriber",
                    0, brokerView.getDurableTopicSubscribers().length);
        }

        assertEquals("Rejected subscription must not be listed after its connection closed",
                0, brokerView.getDurableTopicSubscribers().length);
        assertEquals("Stored subscription must still be listed as inactive",
                1, brokerView.getInactiveDurableTopicSubscribers().length);
    }

    @Test(timeout = 30000)
    public void testRejectedCompositeAttachStoresNoSubscription() throws Exception {
        ActiveMQTopic first = new ActiveMQTopic("composite.first");
        ActiveMQTopic second = new ActiveMQTopic("composite.second");
        ActiveMQTopic composite = new ActiveMQTopic("composite.first,composite.second");
        broker.getDestination(first);
        broker.getDestination(second);

        assertRejectedAfterStoreAdd(composite);

        for (ActiveMQTopic topic : Arrays.asList(first, second, composite)) {
            assertNull("Rejected subscription must not stay in the store for " + topic,
                    adapter.createTopicMessageStore(topic).lookupSubscription(otherClientId, otherSubscription));
        }
    }

    @Test(timeout = 30000)
    public void testReplacementCannotReuseStoreRecordDuringRollback() throws Exception {
        ActiveMQTopic composite = new ActiveMQTopic("rollback.first,rollback.second");
        broker.getDestination(new ActiveMQTopic("rollback.first"));
        broker.getDestination(new ActiveMQTopic("rollback.second"));
        pauseRollback.set(true);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var rejected = executor.submit(() -> {
                assertRejectedAfterStoreAdd(composite);
                return null;
            });
            assertTrue("Rejected attach did not reach persistent rollback", rollbackStarted.await(5, TimeUnit.SECONDS));
            ActiveMQTopic written = addedBeforeRejection.get();
            var context = broker.getAdminConnectionContext().copy();
            context.setClientId(otherClientId);
            var replacement = new ConsumerInfo(new ConsumerId("replacement:1:1"));
            replacement.setDestination(written);
            replacement.setSubscriptionName(otherSubscription);
            assertThrows(JMSException.class, () -> broker.getBroker().addConsumer(context, replacement));

            finishRollback.countDown();
            rejected.get(5, TimeUnit.SECONDS);
            createOfflineSubscription(otherClientId, written, otherSubscription);
            send(written, "after rollback");
            try (Connection connection = connect(otherClientId)) {
                connection.start();
                try (var session = connection.createSession();
                     var subscriber = session.createDurableConsumer(written, otherSubscription)) {
                    var message = subscriber.receive(5000);
                    assertNotNull("The replacement's persistent message must survive reconnect", message);
                    assertEquals("after rollback", message.getBody(String.class));
                }
            }
        } finally {
            finishRollback.countDown();
            executor.shutdownNow();
        }
    }

    @Test(timeout = 30000)
    public void testRejectedAttachRollsBackTopicCreatedConcurrently() throws Exception {
        var topic = new ActiveMQTopic("racing.late");
        var composite = new ActiveMQTopic("racing.first,racing.second,racing.late");
        broker.getDestination(new ActiveMQTopic("racing.first"));
        broker.getDestination(new ActiveMQTopic("racing.second"));
        var race = new TopicCreationRace(topic);
        topicCreationRace = race;
        rejectAfterStoreAdd.set(true);
        var context = broker.getAdminConnectionContext().copy();
        context.setClientId(otherClientId);
        var rejectedInfo = new ConsumerInfo(new ConsumerId("rejected:1:1"));
        rejectedInfo.setDestination(composite);
        rejectedInfo.setSubscriptionName(otherSubscription);

        var executor = Executors.newFixedThreadPool(2);
        try {
            var rejection = executor.submit(() -> assertThrows(DurableSubscriptionConflictException.class,
                    () -> broker.getBroker().addConsumer(context, rejectedInfo)));
            Thread rejecting = race.rejection.entered.get(5, TimeUnit.SECONDS);
            var creation = executor.submit(() -> broker.getDestination(topic));
            Thread creating = race.attachment.entered.get(5, TimeUnit.SECONDS);
            race.rejection.resume.countDown();

            // The creator holds the region write lock. Let rejection reach that lock (or
            // finish without it) before the new topic can finish attaching the consumer.
            var threads = ManagementFactory.getThreadMXBean();
            assertTrue("Rejection did not reach rollback", Wait.waitFor(() -> {
                var thread = threads.getThreadInfo(rejecting.getId());
                return rejection.isDone() || (thread != null && thread.getLockOwnerId() == creating.getId());
            }, 5_000, 10));
            race.attachment.resume.countDown();

            var created = creation.get(5, TimeUnit.SECONDS);
            rejection.get(5, TimeUnit.SECONDS);
            rejectAfterStoreAdd.set(false);
            assertEquals("The new topic must not retain the rejected consumer", 0,
                    created.getDestinationStatistics().getConsumers().getCount());
            assertNull("The new topic must not retain the rejected store record",
                    adapter.createTopicMessageStore(topic).lookupSubscription(otherClientId, otherSubscription));
        } finally {
            race.rejection.resume.countDown();
            race.attachment.resume.countDown();
            executor.shutdownNow();
        }
    }

    @Test(timeout = 30000)
    public void testRejectedReattachRollsBackOnlyNewRecords() throws Exception {
        // An existing keep-active durable does not reopen its stores on reattach.
        assumeFalse(keepDurableSubsActive);

        ActiveMQTopic kept = new ActiveMQTopic("reattach.kept");
        ActiveMQTopic first = new ActiveMQTopic("reattach.first");
        ActiveMQTopic second = new ActiveMQTopic("reattach.second");
        ActiveMQTopic composite = new ActiveMQTopic("reattach.kept,reattach.first,reattach.second");
        broker.getDestination(kept);
        broker.getDestination(first);
        broker.getDestination(second);
        createOfflineSubscription(otherClientId, composite, otherSubscription);
        send(kept, "pending");

        // Keep the broker attachments so reactivation will recreate these two missing records.
        adapter.createTopicMessageStore(first).deleteSubscription(otherClientId, otherSubscription);
        adapter.createTopicMessageStore(second).deleteSubscription(otherClientId, otherSubscription);
        assertRejectedAfterStoreAdd(composite);

        for (ActiveMQTopic topic : Arrays.asList(first, second)) {
            assertNull("Rejected reattach must roll back the newly created store record for " + topic,
                    adapter.createTopicMessageStore(topic).lookupSubscription(otherClientId, otherSubscription));
        }
        TopicMessageStore keptStore = adapter.createTopicMessageStore(kept);
        assertNotNull("Rejected reattach must not delete a subscription that was stored before it",
                keptStore.lookupSubscription(otherClientId, otherSubscription));
        assertEquals("Rejected reattach must not delete the pending messages of that subscription",
                1, keptStore.getMessageCount(otherClientId, otherSubscription));

        try (Connection connection = connect(otherClientId)) {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (var subscriber = session.createDurableSubscriber(composite, otherSubscription)) {
                var message = subscriber.receive(5000);
                assertNotNull("The existing backlog must still be deliverable on retry", message);
                assertEquals("pending", message.getBody(String.class));
            }
        }
        for (ActiveMQTopic topic : Arrays.asList(first, second)) {
            assertNotNull("Retry must restore the subscription on " + topic,
                    adapter.createTopicMessageStore(topic).lookupSubscription(otherClientId, otherSubscription));
        }
    }

    private void assertRejectedAfterStoreAdd(ActiveMQTopic composite) throws Exception {
        rejectAfterStoreAdd.set(true);
        try (Connection connection = connect(otherClientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            assertThrows(JMSException.class, () -> session.createDurableSubscriber(composite, otherSubscription));
        } finally {
            rejectAfterStoreAdd.set(false);
        }
        assertNotNull("The rejected attempt must have created a store record first", addedBeforeRejection.get());
    }

    @Test(timeout = 30000)
    public void testUnsubscribeRemovesOnlyItsOwnSubscription() throws Exception {
        ActiveMQTopic ownerTopic = new ActiveMQTopic("unsubscribe.owner");
        ActiveMQTopic otherTopic = new ActiveMQTopic("unsubscribe.other");
        createOfflineSubscription(ownerClientId, ownerTopic, ownerSubscription);
        createOfflineSubscription(otherClientId, otherTopic, otherSubscription);
        send(ownerTopic, "pending");

        try (Connection connection = connect(otherClientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.unsubscribe(otherSubscription);
        }

        assertNull("Unsubscribe must delete the subscription from its own topic",
                adapter.createTopicMessageStore(otherTopic).lookupSubscription(otherClientId, otherSubscription));
        assertEquals("Unsubscribed subscription must not stay listed as an inactive durable subscriber",
                1, broker.getAdminView().getInactiveDurableTopicSubscribers().length);
        assertOwnerSubscriptionKept(ownerTopic);
    }

    @Test(timeout = 30000)
    public void testChangedSubscriptionReplacesOnlyItsOwnSubscription() throws Exception {
        ActiveMQTopic ownerTopic = new ActiveMQTopic("change.owner");
        ActiveMQTopic otherTopic = new ActiveMQTopic("change.other");
        createOfflineSubscription(ownerClientId, ownerTopic, ownerSubscription);
        createOfflineSubscription(otherClientId, otherTopic, otherSubscription);
        send(ownerTopic, "pending");

        // A different selector replaces the subscription, which deletes the old one first.
        String selector = "color = 'red'";
        try (Connection connection = connect(otherClientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createDurableSubscriber(otherTopic, otherSubscription, selector, false).close();
        }

        SubscriptionInfo replaced = adapter.createTopicMessageStore(otherTopic)
                .lookupSubscription(otherClientId, otherSubscription);
        assertNotNull("Changed subscription must be stored on its own topic", replaced);
        assertEquals(selector, replaced.getSelector());
        assertOwnerSubscriptionKept(ownerTopic);
    }

    @Test(timeout = 60000)
    public void testWildcardGetsTopicAfterRestartAndUnsubscribeOfTheOwner() throws Exception {
        // The order in which the broker loads the two topics depends on their names.
        for (String[] names : new String[][] {{"restart.ab.a", "restart.ab.b"}, {"restart.ba.b", "restart.ba.a"}}) {
            ActiveMQTopic own = new ActiveMQTopic(names[0]);
            ActiveMQTopic conflicting = new ActiveMQTopic(names[1]);
            ActiveMQTopic wildcard = new ActiveMQTopic(names[0].substring(0, names[0].length() - 1) + "*");
            broker.getDestination(own);
            createOfflineSubscription(ownerClientId, conflicting, ownerSubscription);
            createOfflineSubscription(otherClientId, wildcard, otherSubscription);

            stopBroker();
            startBroker();

            assertGetsConflictingTopicOnceOwnerIsGone(wildcard, own, conflicting);
        }
    }

    /** An older broker let the second subscription replace the record of the first one. */
    @Test(timeout = 60000)
    public void testCompositeGetsTopicAfterUnsubscribeOfTheOwner() throws Exception {
        for (String[] names : new String[][] {{"replaced.ab.a", "replaced.ab.b"}, {"replaced.ba.b", "replaced.ba.a"}}) {
            ActiveMQTopic own = new ActiveMQTopic(names[0]);
            ActiveMQTopic conflicting = new ActiveMQTopic(names[1]);
            ActiveMQTopic composite = new ActiveMQTopic(names[0] + "," + names[1]);
            broker.getDestination(own);
            broker.getDestination(conflicting);
            createOfflineSubscription(otherClientId, composite, otherSubscription);
            TopicMessageStore store = adapter.createTopicMessageStore(conflicting);
            store.deleteSubscription(otherClientId, otherSubscription);
            SubscriptionInfo owner = new SubscriptionInfo(ownerClientId, ownerSubscription);
            owner.setDestination(conflicting);
            owner.setSubscribedDestination(conflicting);
            store.addSubscription(owner, false);

            stopBroker();
            startBroker();

            assertGetsConflictingTopicOnceOwnerIsGone(composite, own, conflicting);
        }
    }

    @Test(timeout = 30000)
    public void testRemoveTopicWithCustomDestinationWrapper() throws Exception {
        send(wrappedTopic, "before removal");
        broker.getAdminView().removeTopic(wrappedTopic.getPhysicalName());

        assertFalse("Removal must unregister the wrapped topic",
                broker.getRegionBroker().getDestinationMap().containsKey(wrappedTopic));
        assertFalse("Removal must delete the wrapped topic's store",
                adapter.getDestinations().contains(wrappedTopic));

        createOfflineSubscription(otherClientId, wrappedTopic, otherSubscription);
        send(wrappedTopic, "after recreation");
        assertReceived(wrappedTopic, "after recreation");
    }

    @Test(timeout = 30000)
    public void testReconnectDoesNotAttachToRemovedTopic() throws Exception {
        var own = new ActiveMQTopic("reconnect.own");
        var wildcard = new ActiveMQTopic("reconnect.*");
        broker.getDestination(own);
        createOfflineSubscription(ownerClientId, reconnectTopic, ownerSubscription);
        createOfflineSubscription(otherClientId, wildcard, otherSubscription);
        try (Connection connection = connect(ownerClientId)) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).unsubscribe(ownerSubscription);
        }

        var pause = new Pause();
        pauseReconnect.set(pause);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var reconnect = executor.submit(() -> {
                createOfflineSubscription(otherClientId, wildcard, otherSubscription);
                return null;
            });
            pause.entered.get(5, TimeUnit.SECONDS);
            // The scan has selected this instance, but has not reached Topic.addSubscription.
            broker.getAdminView().removeTopic(reconnectTopic.getPhysicalName());
            pause.resume.countDown();
            reconnect.get(5, TimeUnit.SECONDS);
            assertTrue("Reconnect must not recreate the removed store",
                    !adapter.getDestinations().contains(reconnectTopic));

            broker.getDestination(reconnectTopic);
            createOfflineSubscription(otherClientId, wildcard, otherSubscription);
            send(reconnectTopic, "recreated");
            assertReceived(wildcard, "recreated");
        } finally {
            pause.resume.countDown();
            executor.shutdownNow();
        }
    }

    @Test(timeout = 30000)
    public void testTopicRemovalDetachesDurableThatReconnects() throws Exception {
        var wildcard = new ActiveMQTopic("reconnect.*");
        var first = new SubscriptionKey("reconnect-first", "first");
        var second = new SubscriptionKey("reconnect-second", "second");
        broker.getDestination(reconnectTopic);
        createOfflineSubscription(first.getClientId(), wildcard, first.getSubscriptionName());
        createOfflineSubscription(second.getClientId(), wildcard, second.getSubscriptionName());
        // After a restart a durable is not registered under a consumer id until its client connects.
        stopBroker();
        startBroker();

        var pause = new Pause();
        pauseRemoval.set(pause);
        var connection = new AtomicReference<Connection>();
        var executor = Executors.newFixedThreadPool(2);
        try {
            var removal = executor.submit(() -> {
                broker.getAdminView().removeTopic(reconnectTopic.getPhysicalName());
                return null;
            });
            pause.entered.get(5, TimeUnit.SECONDS);
            // The removal is past the registered subscriptions and is detaching the first durable.
            // The other durable reconnects, and is registered again before the removal gets to it.
            var reconnecting = first.equals(removalPausedOn.get()) ? second : first;
            var subscriber = executor.submit(() -> {
                connection.set(connect(reconnecting.getClientId()));
                connection.get().start();
                return connection.get().createSession(false, Session.AUTO_ACKNOWLEDGE)
                        .createDurableSubscriber(wildcard, reconnecting.getSubscriptionName());
            });
            var region = (AbstractRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
            assertTrue("Reconnect must register the durable while the removal is paused",
                    Wait.waitFor(() -> region.getSubscriptions().values().stream().anyMatch(
                            sub -> sub instanceof DurableTopicSubscription durable
                                    && reconnecting.equals(durable.getSubscriptionKey())), 5000, 10));
            pause.resume.countDown();
            removal.get(5, TimeUnit.SECONDS);
            subscriber.get(5, TimeUnit.SECONDS);
            connection.get().close();

            // The durable must be attached to the recreated topic like any other, and keep
            // what is published while its client is offline.
            broker.getDestination(reconnectTopic);
            createOfflineSubscription(reconnecting.getClientId(), wildcard, reconnecting.getSubscriptionName());
            send(reconnectTopic, "recreated");
            assertReceived(reconnecting.getClientId(), reconnecting.getSubscriptionName(), wildcard, "recreated");
        } finally {
            pause.resume.countDown();
            executor.shutdownNow();
            if (connection.get() != null) {
                connection.get().close();
            }
        }
    }

    @Test(timeout = 30000)
    public void testTopicRemovalDetachesEachDurableOnce() throws Exception {
        var wildcard = new ActiveMQTopic("reconnect.*");
        var restored = new SubscriptionKey("removal-restored", "restored");
        var offline = new SubscriptionKey("removal-offline", "offline");
        var connected = new SubscriptionKey("removal-connected", "connected");
        broker.getDestination(reconnectTopic);
        createOfflineSubscription(restored.getClientId(), wildcard, restored.getSubscriptionName());
        // After a restart this durable is not registered under a consumer id.
        stopBroker();
        startBroker();
        // These two are registered: one has disconnected, the other is still connected.
        createOfflineSubscription(offline.getClientId(), reconnectTopic, offline.getSubscriptionName());
        try (Connection connection = connect(connected.getClientId())) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE)
                    .createDurableSubscriber(wildcard, connected.getSubscriptionName());
            removals.clear();
            broker.getAdminView().removeTopic(reconnectTopic.getPhysicalName());
        }

        assertEquals("A destination wrapper must see each durable removed once",
                Map.of(restored, 1, offline, 1, connected, 1), removals);
    }

    @Test(timeout = 30000)
    public void testTopicRecreatedDuringReconnectIsActivated() throws Exception {
        // The cursor has counted what the store holds on the recreated topic, and the durable
        // is not active yet. What is sent now is not in that count.
        assertSentDuringActivationIsDelivered(pauseAfterCursorCount);
    }

    @Test(timeout = 30000)
    public void testMessageStoredBeforeCursorCountIsCountedOnce() throws Exception {
        // The cursor is about to count what the store holds on the recreated topic. What is
        // sent now is stored first, so it is in that count.
        assertSentDuringActivationIsDelivered(pauseBeforeCursorCount);
    }

    @Test(timeout = 30000)
    public void testAsyncWriteCompletesAfterActivation() throws Exception {
        assumeFalse(keepDurableSubsActive);
        stopBroker();
        startBroker(true);
        assertSentDuringActivationIsDelivered(pauseAfterCursorCount, true);
    }

    private void assertSentDuringActivationIsDelivered(AtomicReference<Pause> pauseCursor) throws Exception {
        assertSentDuringActivationIsDelivered(pauseCursor, false);
    }

    private void assertSentDuringActivationIsDelivered(AtomicReference<Pause> pauseCursor, boolean asyncStore)
            throws Exception {
        // With keepDurableSubsActive a durable is activated on a topic whenever it is attached.
        assumeFalse(keepDurableSubsActive);
        var wildcard = new ActiveMQTopic("reconnect.*");
        broker.getDestination(pausedTopic);
        broker.getDestination(reconnectTopic);
        createOfflineSubscription(otherClientId, wildcard, otherSubscription);

        var activation = new Pause();
        pauseActivation.set(activation);
        var cursor = new Pause();
        var write = new CountDownLatch(1);
        var connection = new AtomicReference<Connection>();
        var executor = Executors.newFixedThreadPool(2);
        try {
            var subscriber = executor.submit(() -> {
                connection.set(connect(otherClientId));
                connection.get().start();
                return connection.get().createSession(false, Session.AUTO_ACKNOWLEDGE)
                        .createDurableSubscriber(wildcard, otherSubscription);
            });
            activation.entered.get(5, TimeUnit.SECONDS);
            // The reconnect is activating the durable on its topics. Replace one of them meanwhile.
            broker.getAdminView().removeTopic(reconnectTopic.getPhysicalName());
            broker.getDestination(reconnectTopic);
            if (asyncStore) {
                var worker = new CountDownLatch(1);
                adapter.getStore().topicExecutor.submit(() -> {
                    worker.countDown();
                    return write.await(10, TimeUnit.SECONDS);
                });
                assertTrue("Async writer must be held before the send", worker.await(5, TimeUnit.SECONDS));
            }
            pauseCursor.set(cursor);
            activation.resume.countDown();

            cursor.entered.get(5, TimeUnit.SECONDS);
            var publisher = executor.submit(() -> {
                send(reconnectTopic, "recreated");
                return null;
            });
            if (asyncStore) {
                assertTrue("The send must reach the persistence wait before activation finishes",
                        waitingForWrite.await(5, TimeUnit.SECONDS));
                assertFalse("The async write must still be held", publisher.isDone());
            } else {
                publisher.get(5, TimeUnit.SECONDS);
            }
            cursor.resume.countDown();
            MessageConsumer consumer = subscriber.get(5, TimeUnit.SECONDS);
            write.countDown();
            publisher.get(5, TimeUnit.SECONDS);

            // No second send and no reconnect: the same consumer must get the message.
            var message = consumer.receive(5000);
            assertNotNull("Durable must receive what was sent to the recreated topic during its reconnect", message);
            assertEquals("recreated", message.getBody(String.class));

            var durable = ((TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion())
                    .lookupSubscription(otherSubscription, otherClientId);
            assertTrue("Cursor must count the message once, pending: " + durable.getPendingQueueSize(),
                    Wait.waitFor(() -> durable.getPendingQueueSize() == 0, 5000, 10));
        } finally {
            activation.resume.countDown();
            cursor.resume.countDown();
            write.countDown();
            executor.shutdownNow();
            if (connection.get() != null) {
                connection.get().close();
            }
        }
    }

    private void assertGetsConflictingTopicOnceOwnerIsGone(ActiveMQTopic subscribed, ActiveMQTopic own,
            ActiveMQTopic conflicting) throws Exception {
        // Both can connect while the owner has the record, the other one without the topic.
        createOfflineSubscription(otherClientId, subscribed, otherSubscription);
        createOfflineSubscription(ownerClientId, conflicting, ownerSubscription);
        assertNotNull(adapter.createTopicMessageStore(conflicting).lookupSubscription(ownerClientId, ownerSubscription));
        try (Connection connection = connect(ownerClientId)) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).unsubscribe(ownerSubscription);
        }

        createOfflineSubscription(otherClientId, subscribed, otherSubscription);
        send(own, "own");
        send(conflicting, "conflicting");
        assertReceived(subscribed, "conflicting", "own");
        try (Connection connection = connect(otherClientId)) {
            connection.createSession(false, Session.AUTO_ACKNOWLEDGE).unsubscribe(otherSubscription);
        }
    }

    private void assertReceived(ActiveMQTopic subscribed, String... expected) throws Exception {
        assertReceived(otherClientId, otherSubscription, subscribed, expected);
    }

    private void assertReceived(String clientId, String subscription, ActiveMQTopic subscribed, String... expected)
            throws Exception {
        var received = new TreeSet<String>();
        try (Connection connection = connect(clientId)) {
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (var subscriber = session.createDurableSubscriber(subscribed, subscription)) {
                for (int i = 0; i < expected.length; i++) {
                    var message = subscriber.receive(2000);
                    if (message != null) {
                        received.add(message.getBody(String.class));
                    }
                }
            }
        }
        assertEquals("Messages for " + subscribed, new TreeSet<>(Arrays.asList(expected)), received);
    }

    private static final class TopicCreationRace {
        final ActiveMQTopic topic;
        final Pause rejection = new Pause();
        final Pause attachment = new Pause();

        TopicCreationRace(ActiveMQTopic topic) {
            this.topic = topic;
        }
    }

    private static final class Pause {
        final CompletableFuture<Thread> entered = new CompletableFuture<>();
        final CountDownLatch resume = new CountDownLatch(1);

        void pause() throws IOException {
            entered.complete(Thread.currentThread());
            try {
                if (!resume.await(10, TimeUnit.SECONDS)) {
                    throw new IOException("Timed out waiting to resume durable attachment");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }
    }

    private void assertOwnerSubscriptionKept(ActiveMQTopic ownerTopic) throws Exception {
        TopicMessageStore ownerStore = adapter.createTopicMessageStore(ownerTopic);
        assertNotNull("Subscription with the same key on another topic must be kept",
                ownerStore.lookupSubscription(ownerClientId, ownerSubscription));
        assertEquals("Subscription with the same key on another topic must keep its pending messages",
                1, ownerStore.getMessageCount(ownerClientId, ownerSubscription));
    }

    private void send(ActiveMQTopic topic, String text) throws Exception {
        try (Connection connection = factory.createConnection()) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (MessageProducer producer = session.createProducer(topic)) {
                producer.send(session.createTextMessage(text));
            }
        }
    }

    private Connection connect(String clientId) throws Exception {
        Connection connection = factory.createConnection();
        connection.setClientID(clientId);
        return connection;
    }

    private void createOfflineSubscription(String clientId, ActiveMQTopic topic, String name) throws Exception {
        try (Connection connection = connect(clientId)) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createDurableSubscriber(topic, name).close();
        }
    }
}
