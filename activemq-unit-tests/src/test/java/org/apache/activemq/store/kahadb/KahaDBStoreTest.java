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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Vector;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.command.ProducerId;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.util.MarshallingSupport;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;


import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class KahaDBStoreTest {

    KahaDBStore.KahaDBMessageStore underTest;
    KahaDBStore store;
    ActiveMQMessage message;
    ProducerId producerId = new ProducerId("1.1.1");
    private static final int MESSAGE_COUNT = 2000;
    private Vector<Throwable> exceptions = new Vector<Throwable>();

    @Before
    public void initStore() throws Exception {
        ActiveMQDestination destination = new ActiveMQQueue("Test");
        store = new KahaDBStore();
        store.setMaxAsyncJobs(100);
        store.setDeleteAllMessages(true);
        store.start();
        underTest = store.new KahaDBMessageStore(destination);
        underTest.start();
        message = new ActiveMQMessage();
        message.setDestination(destination);
    }

    @After
    public void destroyStore() throws Exception {
        if (store != null) {
            store.stop();
        }
    }

    @Test
    public void testConcurrentStoreAndDispatchQueue() throws Exception {

        ExecutorService executor = Executors.newCachedThreadPool();
        for (int i=0; i<MESSAGE_COUNT; i++) {
            final int id = ++i;
            executor.execute(new Runnable() {
                public void run() {
                    try {
                        Message msg = message.copy();
                        msg.setMessageId(new MessageId(producerId, id));
                        underTest.asyncAddQueueMessage(null, msg);
                    } catch (Exception e) {
                        exceptions.add(e);
                    }
                }
            });
        }

        ExecutorService executor2 = Executors.newCachedThreadPool();
        for (int i=0; i<MESSAGE_COUNT; i++) {
            final int id = ++i;
            executor2.execute(new Runnable() {
                public void run() {
                    try {
                        MessageAck ack = new MessageAck();
                        ack.setLastMessageId(new MessageId(producerId, id));
                        underTest.removeAsyncMessage(null, ack);
                    } catch (Exception e) {
                        exceptions.add(e);
                    }
                }
            });
        }

        executor.shutdown();
        executor.awaitTermination(60, TimeUnit.SECONDS);

        executor2.shutdown();
        executor2.awaitTermination(60, TimeUnit.SECONDS);

        assertTrue("no exceptions " + exceptions, exceptions.isEmpty());
    }

    @Test
    public void testTrackAndForgetRecoveredAcks() throws Exception {
        final ArrayList<MessageAck> acks = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            MessageAck ack = new MessageAck();
            ack.setLastMessageId(new MessageId(producerId, i));
            acks.add(ack);
        }

        // Add track 10 recovered acks and verify they are in the
        // ackedAndPreparedMap. There should be 1 entry for the dest
        // that contains a set of the ids
        underTest.trackRecoveredAcks(acks);
        assertEquals(1, underTest.ackedAndPreparedMap.size());
        assertEquals(10, underTest.ackedAndPreparedMap.get(
                underTest.getDestination().getPhysicalName()).size());

        // forget 5 of the recovered acks
        // there should now only be 5 remaining that are tracked
        underTest.forgetRecoveredAcks(new ArrayList<>(acks.subList(0, 5)), false);
        assertEquals(5, underTest.ackedAndPreparedMap.get(
                underTest.getDestination().getPhysicalName()).size());

        // forget the rest, the ackedAndPreparedMap should now be empty
        // because any entries that contain a set of size 0 should be removed
        // from the map entirely. Before AMQ-9823 this was keeping an empty set
        // in the map leading to a possible small memory leak
        underTest.forgetRecoveredAcks(new ArrayList<>(acks.subList(5, 10)), false);
        assertTrue(underTest.ackedAndPreparedMap.isEmpty());
    }

    @Test
    public void testDurableMessageRetainedUntilLastReferenceIsRemoved() throws Exception {
        ActiveMQTopic topic = new ActiveMQTopic("durable-ack-references");
        TopicMessageStore topicStore = store.createTopicMessageStore(topic);
        topicStore.start();
        for (String name : new String[] {"first", "removed", "last"}) {
            SubscriptionInfo subscription = new SubscriptionInfo("client", name);
            subscription.setDestination(topic);
            topicStore.addSubscription(subscription, false);
        }

        MessageAck ack = new MessageAck();
        ack.setDestination(topic);
        ack.setAckType(MessageAck.INDIVIDUAL_ACK_TYPE);
        ack.setMessageCount(1);
        for (int i = 1; i <= 2; i++) {
            ActiveMQMessage pending = new ActiveMQMessage();
            pending.setDestination(topic);
            pending.setPersistent(true);
            pending.setMessageId(new MessageId(producerId, i));
            topicStore.addMessage(null, pending);
            ack.setLastMessageId(pending.getMessageId());
            topicStore.acknowledge(null, "client", "first", pending.getMessageId(), ack);
        }

        MessageId first = new MessageId(producerId, 1);
        MessageId second = new MessageId(producerId, 2);
        ack.setLastMessageId(first);
        topicStore.acknowledge(null, "client", "last", first, ack);
        assertNotNull(topicStore.getMessage(first));

        topicStore.deleteSubscription("client", "removed");
        assertNull(topicStore.getMessage(first));
        assertNotNull(topicStore.getMessage(second));

        ack.setLastMessageId(second);
        topicStore.acknowledge(null, "client", "last", second, ack);
        assertNull(topicStore.getMessage(second));
    }

    @Test
    public void testSubscriptionKeyValidation() {
        assertEquals("client1:sub1", store.subscriptionKey("client1", "sub1"));
        Throwable error = assertThrows(IllegalArgumentException.class,
                () -> store.subscriptionKey("client1", "a".repeat(KahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH)));
        assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
        error = assertThrows(IllegalArgumentException.class,
                () -> store.subscriptionKey("a".repeat(KahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH), "subname"));
        assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
    }

    @Test
    public void testSubscriptionCommandValidation() throws IOException {
        TopicMessageStore topicStore = store.createTopicMessageStore(new ActiveMQTopic("test"));

        // check addSubscription, which creates KahaSubscriptionCommand, validates
        Throwable error = assertThrows(IllegalArgumentException.class,
                () -> topicStore.addSubscription(new SubscriptionInfo("client1",
                        "a".repeat(KahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH)), false));
        assertTrue(error.getMessage().contains("Subscription key exceeds max length"));

        // check deleteSubscription, which also creates KahaSubscriptionCommand, validates
        error = assertThrows(IllegalArgumentException.class, () -> topicStore.deleteSubscription(
                "client1", "a".repeat(KahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH)));
        assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
    }

    @Test
    public void testSubscriptionKeyValidationEncodedBoundaries() throws IOException {
        TopicMessageStore topicStore = store.createTopicMessageStore(new ActiveMQTopic("test"));
        // Modified UTF encodes NUL as two bytes and a surrogate pair as six bytes.
        for (String character : new String[] {"a", "\u0000", "\u00e9", "\u3042", "\ud83d\ude00"}) {
            int encodedSize = (int) MarshallingSupport.countUTFBytes(character);
            int remaining = KahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH - 2; // ':' and 's'
            String identifier = character.repeat(remaining / encodedSize) + "a".repeat(remaining % encodedSize);
            for (boolean longClientId : new boolean[] {true, false}) {
                String clientId = longClientId ? identifier : "s";
                String subscriptionName = longClientId ? "s" : identifier;
                String key = clientId + ":" + subscriptionName;
                assertEquals(KahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH, MarshallingSupport.countUTFBytes(key));
                assertEquals(key, store.subscriptionKey(clientId, subscriptionName));

                topicStore.addSubscription(new SubscriptionInfo(clientId, subscriptionName), false);
                assertEquals(subscriptionName, topicStore.lookupSubscription(clientId, subscriptionName).getSubscriptionName());
                topicStore.deleteSubscription(clientId, subscriptionName);

                assertThrows(IllegalArgumentException.class,
                        () -> store.subscriptionKey(clientId + "a", subscriptionName));
                assertThrows(IllegalArgumentException.class,
                        () -> store.subscriptionKey(clientId, subscriptionName + "a"));
            }
        }
    }

    @Test
    public void testSubscriptionCommandValidationMultiByte() throws IOException {
        TopicMessageStore topicStore = store.createTopicMessageStore(new ActiveMQTopic("test"));
        String identifier = "\u3042".repeat(21845);
        for (boolean longClientId : new boolean[] {true, false}) {
            String clientId = longClientId ? identifier : "s";
            String subscriptionName = longClientId ? "s" : identifier;
            assertThrows(IllegalArgumentException.class,
                    () -> topicStore.addSubscription(new SubscriptionInfo(clientId, subscriptionName), false));
            assertThrows(IllegalArgumentException.class,
                    () -> topicStore.lookupSubscription(clientId, subscriptionName));
            assertThrows(IllegalArgumentException.class,
                    () -> topicStore.deleteSubscription(clientId, subscriptionName));
        }
    }
}
