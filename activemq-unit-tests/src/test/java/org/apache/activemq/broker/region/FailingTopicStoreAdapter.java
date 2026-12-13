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

import java.io.IOException;

import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.MessageRecoveryListener;
import org.apache.activemq.store.ProxyTopicMessageStore;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.store.memory.MemoryPersistenceAdapter;

/**
 * A memory store whose calls for a durable subscription fail on demand.
 */
class FailingTopicStoreAdapter extends MemoryPersistenceAdapter {

    static final String ADD_SUBSCRIPTION = "addSubscription";
    static final String RECOVER_NEXT_MESSAGES = "recoverNextMessages";
    static final String EVERY_CALL = "every call";

    private volatile String failing;

    void fail(String storeCall) {
        failing = storeCall;
    }

    void recover() {
        failing = null;
    }

    private void failIfSet(String storeCall) throws IOException {
        final String current = failing;
        if (storeCall.equals(current) || EVERY_CALL.equals(current)) {
            throw new IOException("the store fails on " + storeCall);
        }
    }

    @Override
    public TopicMessageStore createTopicMessageStore(ActiveMQTopic destination) throws IOException {
        return new ProxyTopicMessageStore(super.createTopicMessageStore(destination)) {
            @Override
            public SubscriptionInfo lookupSubscription(String clientId, String subscriptionName) throws IOException {
                failIfSet("lookupSubscription");
                return super.lookupSubscription(clientId, subscriptionName);
            }

            @Override
            public void addSubscription(SubscriptionInfo info, boolean retroactive) throws IOException {
                failIfSet(ADD_SUBSCRIPTION);
                super.addSubscription(info, retroactive);
            }

            @Override
            public void deleteSubscription(String clientId, String subscriptionName) throws IOException {
                failIfSet("deleteSubscription");
                super.deleteSubscription(clientId, subscriptionName);
            }

            @Override
            public int getMessageCount(String clientId, String subscriptionName) throws IOException {
                failIfSet("getMessageCount");
                return super.getMessageCount(clientId, subscriptionName);
            }

            @Override
            public void recoverNextMessages(String clientId, String subscriptionName, int maxReturned,
                    MessageRecoveryListener listener) throws Exception {
                failIfSet(RECOVER_NEXT_MESSAGES);
                super.recoverNextMessages(clientId, subscriptionName, maxReturned, listener);
            }
        };
    }
}
