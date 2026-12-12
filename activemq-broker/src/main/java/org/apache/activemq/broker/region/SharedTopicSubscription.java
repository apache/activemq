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
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.MessagePull;
import org.apache.activemq.command.Response;
import org.apache.activemq.usage.SystemUsage;

/**
 * Non-durable topic subscription that dispatches messages queue-style across
 * multiple consumers sharing the same subscription name.
 *
 * <p>Uses an in-memory cursor (no store persistence). The subscription is
 * removed when the last consumer detaches.
 */
public class SharedTopicSubscription extends PrefetchSubscription {

    private final SharedSubscriptionConsumers consumers = new SharedSubscriptionConsumers(this);

    public SharedTopicSubscription(Broker broker, SystemUsage usageManager,
            ConnectionContext context, ConsumerInfo info) throws JMSException {
        super(broker, usageManager, context, info);
        consumers.add(context, info);
    }

    public void addConsumer(ConnectionContext ctx, ConsumerInfo consumerInfo) throws IOException {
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
        return consumers.isFull();
    }

    @Override
    public int countBeforeFull() {
        return consumers.countBeforeFull();
    }

    @Override
    protected boolean canDispatch(MessageReference node) throws IOException {
        return true;
    }

    @Override
    protected boolean isDropped(MessageReference node) {
        return false;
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

    @Override
    protected void acknowledge(ConnectionContext ctx, MessageAck ack,
            MessageReference node) throws IOException {
        this.setTimeOfLastMessageAck(System.currentTimeMillis());
        Destination regionDestination = (Destination) node.getRegionDestination();
        regionDestination.acknowledge(ctx, this, ack, node);
        node.decrementReferenceCount();
    }

    @Override
    public void destroy() {
        synchronized (pendingLock) {
            try {
                pending.reset();
                while (pending.hasNext()) {
                    MessageReference node = pending.next();
                    node.decrementReferenceCount();
                }
            } finally {
                pending.release();
                pending.clear();
            }
        }
        synchronized (dispatchLock) {
            for (MessageReference node : dispatched) {
                node.decrementReferenceCount();
            }
            dispatched.clear();
        }
        consumers.clear();
        setSlowConsumer(false);
    }
}
