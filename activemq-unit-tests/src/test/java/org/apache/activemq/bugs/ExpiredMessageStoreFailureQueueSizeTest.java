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
package org.apache.activemq.bugs;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.advisory.AdvisorySupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.region.BaseDestination;
import org.apache.activemq.broker.region.Queue;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.broker.region.policy.SharedDeadLetterStrategy;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.store.ListenableFuture;
import org.apache.activemq.store.MessageStore;
import org.apache.activemq.store.ProxyMessageStore;
import org.apache.activemq.store.kahadb.KahaDBPersistenceAdapter;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.IOHelper;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * Expiry must be retried when removing the expired message from the store
 * fails, so that the queue size returns to zero.
 */
@Category(ParallelTest.class)
public class ExpiredMessageStoreFailureQueueSizeTest {

    private static final ActiveMQQueue QUEUE = new ActiveMQQueue("TEST.EXPIRY.STORE.FAIL");
    private static final ActiveMQQueue DLQ = new ActiveMQQueue(SharedDeadLetterStrategy.DEFAULT_DEAD_LETTER_QUEUE_NAME);

    private BrokerService broker;
    private Connection connection;
    private PolicyEntry policy;
    private File dataDir;

    /** Fails the next adds or removes, after giving the IOExceptionHandler a look like KahaDB and JDBC do */
    private static class FailingStore extends ProxyMessageStore {
        final AtomicInteger removesToFail = new AtomicInteger();
        final AtomicInteger addsToFail = new AtomicInteger();
        final AtomicInteger failures = new AtomicInteger();
        final BrokerService broker;
        volatile Runnable beforeFailure = () -> {};

        FailingStore(MessageStore delegate, BrokerService broker) {
            super(delegate);
            this.broker = broker;
        }

        private void maybeFail(AtomicInteger toFail) throws IOException {
            if (toFail.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                failures.incrementAndGet();
                beforeFailure.run();
                var noSpace = new IOException("No space left on device");
                broker.handleIOException(noSpace);
                throw noSpace;
            }
        }

        @Override
        public void removeMessage(ConnectionContext context, MessageAck ack) throws IOException {
            maybeFail(removesToFail);
            super.removeMessage(context, ack);
        }

        @Override
        public void removeAsyncMessage(ConnectionContext context, MessageAck ack) throws IOException {
            maybeFail(removesToFail);
            super.removeAsyncMessage(context, ack);
        }

        @Override
        public void addMessage(ConnectionContext context, Message message) throws IOException {
            maybeFail(addsToFail);
            super.addMessage(context, message);
        }

        @Override
        public ListenableFuture<Object> asyncAddQueueMessage(ConnectionContext context, Message message) throws IOException {
            maybeFail(addsToFail);
            return super.asyncAddQueueMessage(context, message);
        }

        @Override
        public ListenableFuture<Object> asyncAddQueueMessage(ConnectionContext context, Message message, boolean canOptimize) throws IOException {
            maybeFail(addsToFail);
            return super.asyncAddQueueMessage(context, message, canOptimize);
        }
    }

    @Before
    public void setUp() throws Exception {
        var baseDir = new File(IOHelper.getDefaultDataDirectory());
        Files.createDirectories(baseDir.toPath());
        dataDir = Files.createTempDirectory(baseDir.toPath(), "ExpiryStoreFail-").toFile();
        dataDir.deleteOnExit();

        policy = new PolicyEntry();
        policy.setQueue(">");
        policy.setUseCache(false);
        policy.setExpireMessagesPeriod(500);
        policy.setAdvisoryForConsumed(true);

        startBroker(new KahaDBPersistenceAdapter(), true);
    }

    private void startBroker(KahaDBPersistenceAdapter adapter, boolean deleteAllMessages) throws Exception {
        broker = new BrokerService();
        broker.setDataDirectoryFile(dataDir);
        broker.setUseJmx(false);
        broker.setDeleteAllMessagesOnStartup(deleteAllMessages);
        adapter.setDirectory(new File(dataDir, "kahadb"));
        broker.setPersistenceAdapter(adapter);
        var policyMap = new PolicyMap();
        policyMap.setDefaultEntry(policy);
        broker.setDestinationPolicy(policyMap);
        broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();

        connection = new ActiveMQConnectionFactory(
                broker.getTransportConnectors().get(0).getConnectUri()).createConnection();
        connection.start();
    }

    private void stopBroker() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @After
    public void tearDown() throws Exception {
        stopBroker();
        IOHelper.deleteFile(dataDir);
    }

    @Test(timeout = 60_000)
    public void testExpiryRetriedAfterStoreFailure() throws Exception {
        var queue = getQueue(QUEUE);
        var store = failingStore(queue);
        var expired = consumer(AdvisorySupport.getExpiredMessageTopic(QUEUE));

        send(1000);
        store.removesToFail.set(1);

        assertFailures(store, 1);
        assertQueueEmpty(queue);
        assertTrue("broker should still be running", broker.isStarted());
        assertEquals("expired count", 1, queue.getDestinationStatistics().getExpired().getCount());
        assertEquals("expired advisories", 1, drain(expired));
        assertNull("expired message must not be consumable", consumer(QUEUE).receive(500));
    }

    // The message leaves the cursor before it is expired, with nothing else to page in
    @Test(timeout = 60_000)
    public void testOnlyMessageExpiredWhenFirstPagedIn() throws Exception {
        var queue = getQueue(QUEUE);
        var store = failingStore(queue);
        expireWhilePaused(queue);

        store.removesToFail.set(1);
        queue.resumeDispatch();

        assertFailures(store, 1);
        assertQueueEmpty(queue);
        assertEquals("expired count", 1, queue.getDestinationStatistics().getExpired().getCount());
    }

    @Test(timeout = 60_000)
    public void testSentToDlqOnce() throws Exception {
        // the audit would hide a second send
        var strategy = new SharedDeadLetterStrategy();
        strategy.setEnableAudit(false);
        policy.setDeadLetterStrategy(strategy);

        var queue = getQueue(QUEUE);
        var store = failingStore(queue);
        var expired = consumer(AdvisorySupport.getExpiredMessageTopic(QUEUE));

        send(1000);
        store.removesToFail.set(1);

        assertFailures(store, 1);
        assertQueueEmpty(queue);
        assertEquals("expired advisories", 1, drain(expired));
        assertEquals("DLQ copies", 1, drain(consumer(DLQ)));
    }

    @Test(timeout = 60_000)
    public void testConsumedAdvisoryOnce() throws Exception {
        var queue = getQueue(QUEUE);
        var store = failingStore(queue);
        var consumed = consumer(AdvisorySupport.getMessageConsumedAdvisoryTopic((ActiveMQDestination) QUEUE));

        send(1000);
        store.removesToFail.set(1);

        assertFailures(store, 1);
        assertQueueEmpty(queue);
        assertEquals("consumed advisories", 1, drain(consumed));
    }

    private Queue getQueue(ActiveMQQueue destination) throws Exception {
        return (Queue) broker.getDestination(destination);
    }

    private void send(long timeToLive) throws JMSException {
        try (var session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
             var producer = session.createProducer(QUEUE)) {
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            producer.setTimeToLive(timeToLive);
            producer.send(session.createTextMessage("will-expire"));
        }
    }

    // A paused queue skips the expiry check, so the message stays in the store
    private void expireWhilePaused(Queue queue) throws Exception {
        queue.pauseDispatch();
        send(100);
        Thread.sleep(300);
        assertEquals("message should be counted", 1, queue.getDestinationStatistics().getMessages().getCount());
    }

    private MessageConsumer consumer(ActiveMQDestination destination) throws JMSException {
        return connection.createSession(false, Session.AUTO_ACKNOWLEDGE).createConsumer(destination);
    }

    private int drain(MessageConsumer consumer) throws JMSException {
        var count = 0;
        while (consumer.receive(1000) != null) {
            count++;
        }
        return count;
    }

    private void assertFailures(FailingStore store, int expected) throws Exception {
        assertTrue("store should have failed " + expected + " times",
                Wait.waitFor(() -> store.failures.get() == expected, 10_000, 50));
    }

    private void assertQueueEmpty(Queue queue) throws Exception {
        Wait.waitFor(() -> queue.getDestinationStatistics().getMessages().getCount() == 0, 5000, 50);
        assertEquals("queue size", 0, queue.getDestinationStatistics().getMessages().getCount());
        assertEquals("messages in store", 0, queue.getMessageStore().getMessageCount());
        assertEquals("queue memory usage", 0, queue.getMemoryUsage().getUsage());
    }

    private FailingStore failingStore(Queue queue) throws Exception {
        var storeField = BaseDestination.class.getDeclaredField("store");
        storeField.setAccessible(true);
        var failing = new FailingStore((MessageStore) storeField.get(queue), broker);
        storeField.set(queue, failing);
        return failing;
    }
}
