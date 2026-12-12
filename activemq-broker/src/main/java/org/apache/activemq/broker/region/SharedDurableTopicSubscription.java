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

import jakarta.jms.JMSException;

import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.MessagePull;
import org.apache.activemq.command.Response;
import org.apache.activemq.usage.SystemUsage;
import org.apache.activemq.util.SubscriptionKey;

/**
 * Durable topic subscription that dispatches messages queue-style across
 * multiple consumers sharing the same subscription name.
 *
 * <p>The parent {@link DurableTopicSubscription} assumes a single consumer.
 * This subclass keeps the attached consumers in a
 * {@link SharedSubscriptionConsumers} and overrides {@code dispatch()} to give
 * each message to exactly one of them.
 */
public class SharedDurableTopicSubscription extends DurableTopicSubscription {

    private final SubscriptionKey storedKey;
    private final SharedSubscriptionConsumers consumers = new SharedSubscriptionConsumers(this);

    public SharedDurableTopicSubscription(Broker broker, SystemUsage usageManager,
            ConnectionContext context, ConsumerInfo info, boolean keepDurableSubsActive)
            throws JMSException {
        super(broker, usageManager, context, info, keepDurableSubsActive);
        consumers.add(context, info);
        String clientId = context.getClientId() != null ? context.getClientId() : "";
        this.storedKey = new SubscriptionKey(clientId, info.getSubscriptionName());
    }

    @Override
    public SubscriptionKey getSubscriptionKey() {
        return storedKey;
    }

    public void addConsumer(ConnectionContext ctx, ConsumerInfo consumerInfo) throws IOException {
        if (!isActive() && !consumers.isEmpty()) {
            // drops the placeholder consumer of a subscription restored at broker start
            consumers.removeAll();
        }
        consumers.add(ctx, consumerInfo);
        dispatchPending();
    }

    public void removeConsumer(ConsumerId consumerId) throws Exception {
        consumers.remove(consumerId);
    }

    public void setPrefetchSize(ConsumerId consumerId, int prefetchSize) throws IOException {
        consumers.setPrefetchSize(consumerId, prefetchSize);
    }

    public int getConsumerCount() {
        return consumers.size();
    }

    public boolean hasConsumers() {
        return !consumers.isEmpty();
    }

    @Override
    protected boolean dispatch(MessageReference node) throws IOException {
        return consumers.dispatch(node, n -> super.dispatch(n));
    }

    @Override
    public boolean isFull() {
        return !isActive() || consumers.isFull();
    }

    @Override
    public int countBeforeFull() {
        return consumers.countBeforeFull();
    }

    @Override
    public Response pullMessage(ConnectionContext context, MessagePull pull) throws Exception {
        consumers.pull(pull);
        return null;
    }

    @Override
    protected boolean isDispatchedTo(ConsumerId consumerId, MessageReference node) {
        return consumers.isDispatchedTo(consumerId, node.getMessageId());
    }

    @Override
    protected void decrementPrefetchCounter(MessageReference node) {
        super.decrementPrefetchCounter(node);
        consumers.release(node.getMessageId());
    }
}
