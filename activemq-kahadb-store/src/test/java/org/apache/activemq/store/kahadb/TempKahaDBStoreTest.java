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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.TopicMessageStore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TempKahaDBStoreTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testSubscriptionKeyValidation() {
        TempKahaDBStore store = new TempKahaDBStore();
        assertEquals("client1:sub1", store.subscriptionKey("client1", "sub1"));
        String subscriptionName = "a".repeat(TempKahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH - "client1:".length());
        assertEquals("client1:" + subscriptionName, store.subscriptionKey("client1", subscriptionName));
        Throwable error = assertThrows(IllegalArgumentException.class,
            () -> store.subscriptionKey("client1", "a".repeat(TempKahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH)));
        assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
        error = assertThrows(IllegalArgumentException.class,
            () -> store.subscriptionKey("a".repeat(TempKahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH), "subname"));
        assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
    }

    @Test(timeout = 30000)
    public void testSubscriptionCommandValidation() throws Exception {
        TempKahaDBStore store = new TempKahaDBStore();
        store.setDirectory(temporaryFolder.newFolder("temp-store"));
        store.start();
        try {
            TopicMessageStore topicStore = store.createTopicMessageStore(new ActiveMQTopic("test"));
            topicStore.addSubscription(new SubscriptionInfo("client1", "sub1"), false);
            String oversized = "a".repeat(TempKahaDBStore.MAX_SUBSCRIPTION_KEY_LENGTH);

            Throwable error = assertThrows(IllegalArgumentException.class,
                () -> topicStore.addSubscription(new SubscriptionInfo("client1", oversized), false));
            assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
            error = assertThrows(IllegalArgumentException.class,
                () -> topicStore.addSubscription(new SubscriptionInfo(oversized, "subname"), false));
            assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
            error = assertThrows(IllegalArgumentException.class,
                () -> topicStore.deleteSubscription("client1", oversized));
            assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
            error = assertThrows(IllegalArgumentException.class,
                () -> topicStore.deleteSubscription(oversized, "subname"));
            assertTrue(error.getMessage().contains("Subscription key exceeds max length"));

            assertNotNull(topicStore.lookupSubscription("client1", "sub1"));
            assertEquals(1, topicStore.getAllSubscriptions().length);
            topicStore.deleteSubscription("client1", "sub1");
            assertNull(topicStore.lookupSubscription("client1", "sub1"));
        } finally {
            store.stop();
        }
    }
}
