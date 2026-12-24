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

import org.apache.activemq.ActiveMQMessageAuditNoSync;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.command.ProducerId;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.store.kahadb.disk.journal.Journal;
import org.apache.activemq.util.ByteSequence;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.activemq.store.kahadb.disk.journal.Journal.DEFAULT_MAX_WRITE_BATCH_SIZE;
import static org.junit.Assert.*;

public class MessageDatabaseTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testCheckPointCleanupErrorBubblesUp() throws Exception {

        CountDownLatch traceCommandComplete = new CountDownLatch(1);
        KahaDBStore kaha = new KahaDBStore() {
            public Journal createJournal() {
                Journal journal = new Journal() {
                    public boolean isChecksum() {
                        // allow trace command on start

                        if (traceCommandComplete.getCount() > 0) {
                            traceCommandComplete.countDown();
                            return false;
                        }

                        // called from processQ, we can throw here to error out the async write
                        throw new RuntimeException("Fail with error on processQ");
                    }
                };
                journal.setDirectory(directory);
                return journal;
            }
        };
        kaha.setDirectory(new File(temporaryFolder.getRoot(), "kaha"));
        kaha.setCheckpointInterval(0l); // disable periodic checkpoint
        kaha.setBrokerService(new BrokerService() {
            public void handleIOException(IOException exception) {
                exception.printStackTrace();
            }
        });
        kaha.start();

        assertTrue(traceCommandComplete.await(5, TimeUnit.SECONDS));

        try {
            kaha.checkpoint(false);
            fail("expect error on first store from checkpoint");
        } catch (Exception expected) {
        }

        assertNull("audit location should be null", kaha.getMetadata().producerSequenceIdTrackerLocation);
    }

    @Test
    public void testRecoverCheckOnBatchBoundary() throws Exception {

        KahaDBStore kaha = new KahaDBStore();
        kaha.setDirectory(new File(temporaryFolder.getRoot(), "kaha2"));
        kaha.setCheckpointInterval(0l); // disable periodic checkpoint
        kaha.setCheckForCorruptJournalFiles(true);
        kaha.setChecksumJournalFiles(true);
        kaha.setMaxFailoverProducersToTrack(10);
        kaha.setBrokerService(new BrokerService() {
            public void handleIOException(IOException exception) {
                exception.printStackTrace();
            }
        });
        kaha.start();

        // track original metadata reference to ensure it is read from the journal on recovery
        ActiveMQMessageAuditNoSync auditToVerify = kaha.getMetadata().producerSequenceIdTracker;
        final String messsageId = "1:1:1:1";
        auditToVerify.isDuplicate(messsageId);

        ByteSequence byteSequence = new ByteSequence(new byte[DEFAULT_MAX_WRITE_BATCH_SIZE - 110]);
        kaha.getJournal().write(byteSequence, false);
        kaha.getJournal().write(byteSequence, false);

        kaha.stop();
        try {
            kaha.start();
            assertTrue("Value from journal recovered ok", kaha.getMetadata().producerSequenceIdTracker.isDuplicate(messsageId));
        } finally {
            kaha.stop();
        }
    }

    @Test
    public void testRestartPreservesNextSequenceAfterUnmatchedAcks() throws Exception {
        KahaDBStore kaha = new KahaDBStore();
        kaha.setDirectory(temporaryFolder.newFolder());
        ActiveMQTopic topic = new ActiveMQTopic("restart.sequence");
        ProducerId producerId = new ProducerId("restart:1:1");
        ActiveMQMessage next = new ActiveMQMessage();
        next.setDestination(topic);
        next.setPersistent(true);
        next.setMessageId(new MessageId(producerId, 4));

        kaha.start();
        try {
            TopicMessageStore topicStore = kaha.createTopicMessageStore(topic);
            topicStore.start();
            SubscriptionInfo subscription = new SubscriptionInfo("client", "sub");
            subscription.setDestination(topic);
            topicStore.addSubscription(subscription, false);

            MessageAck unmatched = new MessageAck();
            unmatched.setDestination(topic);
            unmatched.setAckType(MessageAck.UNMATCHED_ACK_TYPE);
            unmatched.setMessageCount(1);
            for (int i = 1; i <= 3; i++) {
                ActiveMQMessage message = new ActiveMQMessage();
                message.setDestination(topic);
                message.setPersistent(true);
                message.setMessageId(new MessageId(producerId, i));
                topicStore.addMessage(null, message);
                if (i > 1) {
                    unmatched.setLastMessageId(message.getMessageId());
                    topicStore.acknowledge(null, "client", "sub", message.getMessageId(), unmatched);
                }
            }
        } finally {
            kaha.stop();
        }

        kaha.start();
        try {
            TopicMessageStore topicStore = kaha.createTopicMessageStore(topic);
            topicStore.start();
            assertEquals(1, topicStore.getMessageCount("client", "sub"));
            topicStore.addMessage(null, next);
            assertEquals(3L, next.getMessageId().getFutureOrSequenceLong());
            assertEquals(2, topicStore.getMessageCount("client", "sub"));
        } finally {
            kaha.stop();
        }
    }

    @Test
    public void testKahaStartAndSizeCreatingStoreDirectoryConcurrently() throws Exception {
        // given mkdirs() will execute in parallel
        final CountDownLatch countDownLatch = new CountDownLatch(2);

        class ConcurrentMkdirsFile extends File {

            public ConcurrentMkdirsFile(File parent, String child) {
                super(parent, child);
            }

            @Override
            public boolean mkdirs() {
                countDownLatch.countDown();
                try {
                    countDownLatch.await(3, TimeUnit.SECONDS);
                    return super.mkdirs();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        }

        // and KahaDBStore is configured
        KahaDBStore kaha = new KahaDBStore();
        kaha.setDirectory(new ConcurrentMkdirsFile(temporaryFolder.getRoot(), "kaha3"));

        // when both start() and size() are performed concurrently
        final Future<Long> size = Executors.newSingleThreadExecutor()
                .submit(kaha::size);
        kaha.start();

        // then KahaDB should successfully start
        assertTrue(kaha.isStarted());
        assertTrue(size.get() > 0);
    }

}