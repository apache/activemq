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
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.jms.DeliveryMode;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.store.kahadb.data.KahaSubscriptionCommand;
import org.apache.activemq.store.kahadb.disk.journal.Location;
import org.apache.activemq.util.Wait;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SubscriptionLifecycleConcurrencyTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final ActiveMQTopic topic = new ActiveMQTopic("subscription.lifecycle");

    @Test(timeout = 30000)
    public void testRepeatedDeletionDoesNotRecreateTopic() throws Exception {
        KahaDBStore store = new KahaDBStore();
        store.setDirectory(temporaryFolder.newFolder("empty-topic"));
        store.setBrokerService(new BrokerService());
        store.start();
        try {
            TopicMessageStore topicStore = store.createTopicMessageStore(topic);
            topicStore.addSubscription(subscription("client", "subscription"), false);
            topicStore.deleteSubscription("client", "subscription");
            assertFalse(store.getDestinations().contains(topic));

            topicStore.deleteSubscription("client", "subscription");
            assertFalse("Deleting a missing subscription must not recreate its topic",
                    store.getDestinations().contains(topic));
        } finally {
            store.stop();
        }
    }

    @Test(timeout = 30000)
    public void testDurableReceivesBacklogAfterLastSubscriptionIsRemoved() throws Exception {
        assertDurableReceivesBacklogAfterLastSubscriptionIsRemoved(false);
    }

    @Test(timeout = 30000)
    public void testKeepActiveDurableReceivesBacklogAfterLastSubscriptionIsRemoved() throws Exception {
        assertDurableReceivesBacklogAfterLastSubscriptionIsRemoved(true);
    }

    private void assertDurableReceivesBacklogAfterLastSubscriptionIsRemoved(boolean keepDurableSubsActive) throws Exception {
        var broker = new BrokerService();
        broker.setBrokerName("subscription-lifecycle");
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.setKeepDurableSubsActive(keepDurableSubsActive);
        broker.setDataDirectoryFile(temporaryFolder.getRoot());
        var adapter = new KahaDBPersistenceAdapter();
        adapter.setDirectory(temporaryFolder.newFolder("kahadb"));
        adapter.setEnableSubscriptionStatistics(true);
        broker.setPersistenceAdapter(adapter);

        try {
            broker.start();
            broker.waitUntilStarted();
            var factory = new ActiveMQConnectionFactory(broker.getVmConnectorURI());
            try (var connection = factory.createConnection()) {
                connection.setClientID("client");
                connection.start();
                try (var session = connection.createSession(); var producer = session.createProducer(topic)) {
                    session.createDurableConsumer(topic, "initial").close();
                    session.unsubscribe("initial");

                    // Keep using the same broker topic and publish while the replacement is offline.
                    session.createDurableConsumer(topic, "replacement").close();
                    producer.setDeliveryMode(DeliveryMode.PERSISTENT);
                    producer.send(session.createTextMessage("after unsubscribe"));

                    try (var subscriber = session.createDurableConsumer(topic, "replacement")) {
                        var message = subscriber.receive(2000);
                        assertNotNull("The replacement must receive its persistent backlog", message);
                        assertEquals("after unsubscribe", message.getBody(String.class));
                    }
                }
            }
        } finally {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 30000)
    public void testPersistentReplacementSurvivesConcurrentDeletionAndRecovery() throws Exception {
        File directory = temporaryFolder.newFolder("persistent");
        LookupGate gate = new LookupGate();
        KahaDBStore store = new KahaDBStore() {
            @Override
            Location store(JournalCommand<?> command, boolean sync, IndexAware before, Runnable after)
                    throws IOException {
                if (command instanceof KahaSubscriptionCommand
                        && !((KahaSubscriptionCommand) command).hasSubscriptionInfo()) {
                    gate.pauseOnce();
                }
                return super.store(command, sync, before, after);
            }
        };
        store.setDirectory(directory);
        store.setBrokerService(new BrokerService());
        store.setCheckpointInterval(0);
        store.setCleanupInterval(0);
        store.start();
        try {
            TopicMessageStore original = store.createTopicMessageStore(topic);
            original.addSubscription(subscription("initial", "subscription"), false);
            original.deleteSubscription("initial", "subscription");
            // Explicit destination removal evicts the store even if an existing caller still holds it.
            original.removeAllMessages(null);
            TopicMessageStore replacement = store.createTopicMessageStore(topic);
            assertNotSame(original, replacement);
            replaceDuringDeletion(original, replacement, gate, () -> {
                store.checkpoint(false);
                unrelatedLifecycleCompletes(replacement);
            });
        } finally {
            store.stop();
        }

        KahaDBStore recovered = new KahaDBStore();
        recovered.setDirectory(directory);
        recovered.setBrokerService(new BrokerService());
        recovered.setForceRecoverIndex(true);
        recovered.setCheckpointInterval(0);
        recovered.setCleanupInterval(0);
        recovered.start();
        try {
            assertReplacement(recovered.createTopicMessageStore(topic));
        } finally {
            recovered.stop();
        }
    }

    @Test(timeout = 30000)
    public void testTemporaryReplacementSurvivesConcurrentDeletion() throws Exception {
        TempKahaDBStore store = new TempKahaDBStore();
        store.setDirectory(temporaryFolder.newFolder("temporary"));
        store.start();
        try {
            LookupGate gate = new LookupGate();
            TopicMessageStore topicStore = store.new KahaDBTopicMessageStore(topic) {
                @Override
                public SubscriptionInfo lookupSubscription(String clientId, String subscriptionName) throws IOException {
                    SubscriptionInfo info = super.lookupSubscription(clientId, subscriptionName);
                    gate.pauseOnce();
                    return info;
                }
            };
            replaceDuringDeletion(topicStore, topicStore, gate, null);
        } finally {
            store.stop();
        }
    }

    private void unrelatedLifecycleCompletes(TopicMessageStore topicStore) throws Exception {
        FutureTask<Void> lifecycle = new FutureTask<>(() -> {
            topicStore.addSubscription(subscription("user3", "subscription"), false);
            SubscriptionInfo info = topicStore.lookupSubscription("user3", "subscription");
            assertNotNull("An unrelated subscription must be added while deletion is paused", info);
            assertEquals("user3", info.getClientId());
            assertEquals("subscription", info.getSubscriptionName());
            topicStore.deleteSubscription("user3", "subscription");
            assertNull(topicStore.lookupSubscription("user3", "subscription"));
            return null;
        });
        Thread thread = new Thread(lifecycle, "unrelated-subscription-lifecycle");
        try {
            thread.start();
            lifecycle.get(5, TimeUnit.SECONDS);
        } finally {
            thread.interrupt();
            thread.join(5000);
        }
    }

    private void replaceDuringDeletion(TopicMessageStore deleteStore, TopicMessageStore addStore,
                                       LookupGate gate, CheckedAction whilePaused) throws Exception {
        deleteStore.addSubscription(subscription("alpha", "beta:gamma"), false);
        gate.armed.set(true);
        FutureTask<Void> deletion = new FutureTask<>(() -> {
            deleteStore.deleteSubscription("alpha", "beta:gamma");
            return null;
        });
        FutureTask<Void> addition = new FutureTask<>(() -> {
            addStore.addSubscription(subscription("alpha:beta", "gamma"), false);
            return null;
        });
        Thread deleteThread = new Thread(deletion, "subscription-deletion");
        Thread addThread = new Thread(addition, "subscription-addition");
        try {
            deleteThread.start();
            assertTrue("Deletion must reach its completed lookup", gate.lookupComplete.await(5, TimeUnit.SECONDS));
            if (whilePaused != null) {
                // Checkpoint and unrelated subscriptions must progress while deletion holds its stripe.
                whilePaused.run();
            }
            addThread.start();
            // Let addition either reach the lifecycle lock or complete on the unfixed path.
            // Releasing deletion earlier would make the regression depend on thread scheduling.
            var threads = ManagementFactory.getThreadMXBean();
            assertTrue("Addition must attempt its update", Wait.waitFor(() -> {
                ThreadInfo info = threads.getThreadInfo(addThread.getId());
                return addition.isDone() || (info != null && info.getThreadState() == Thread.State.BLOCKED
                        && info.getLockOwnerId() == deleteThread.getId());
            }, 5000, 10));
            gate.resume.countDown();
            deletion.get(5, TimeUnit.SECONDS);
            addition.get(5, TimeUnit.SECONDS);
            assertReplacement(addStore);
        } finally {
            gate.resume.countDown();
            deleteThread.interrupt();
            addThread.interrupt();
            deleteThread.join(5000);
            addThread.join(5000);
        }
    }

    private SubscriptionInfo subscription(String clientId, String name) {
        SubscriptionInfo info = new SubscriptionInfo(clientId, name);
        info.setDestination(topic);
        return info;
    }

    private void assertReplacement(TopicMessageStore topicStore) throws IOException {
        SubscriptionInfo info = topicStore.lookupSubscription("alpha:beta", "gamma");
        assertNotNull("Deletion must not remove the concurrently added subscription", info);
        assertEquals("alpha:beta", info.getClientId());
        assertEquals("gamma", info.getSubscriptionName());
    }

    private interface CheckedAction {
        void run() throws Exception;
    }

    private static class LookupGate {
        final AtomicBoolean armed = new AtomicBoolean();
        final CountDownLatch lookupComplete = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);

        void pauseOnce() throws IOException {
            if (armed.compareAndSet(true, false)) {
                lookupComplete.countDown();
                try {
                    if (!resume.await(10, TimeUnit.SECONDS)) {
                        throw new IOException("Timed out waiting to resume subscription deletion");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while pausing subscription deletion", e);
                }
            }
        }
    }
}
