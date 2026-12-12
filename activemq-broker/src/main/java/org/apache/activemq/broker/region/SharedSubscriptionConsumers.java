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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.MessageDispatch;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.command.MessagePull;
import org.apache.activemq.transaction.Synchronization;

/**
 * The consumers attached to one shared topic subscription, and which of them
 * each dispatched message went to.
 *
 * <p>Each message goes to exactly one consumer. Consumers are picked
 * round-robin, skipping any whose prefetch is full. A consumer with a prefetch
 * of zero gets a message only when it has pulled one.
 *
 * <p>{@link SharedTopicSubscription} and {@link SharedDurableTopicSubscription}
 * have different base classes, so each holds one of these instead of
 * inheriting the logic.
 *
 * <p>The subscription checks for room with its pending lock held, and takes
 * its dispatch lock to call {@link #dispatch}. Consumers are taken off the
 * list under both locks, so a consumer that was found to have room is still
 * there when the message is given to it.
 */
final class SharedSubscriptionConsumers {

    /**
     * The owning subscription's own dispatch of a message to the consumer it
     * currently points at.
     */
    interface Dispatcher {
        boolean dispatch(MessageReference node) throws IOException;
    }

    private final PrefetchSubscription subscription;
    private final CopyOnWriteArrayList<ConsumerState> consumers = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<MessageId, ConsumerId> dispatchedTo = new ConcurrentHashMap<>();
    private int nextConsumerIndex;

    SharedSubscriptionConsumers(PrefetchSubscription subscription) {
        this.subscription = subscription;
    }

    void add(ConnectionContext context, ConsumerInfo info) {
        consumers.add(new ConsumerState(context, info));
    }

    /**
     * Detaches a consumer. Messages it had not acknowledged go back to the
     * front of the pending list for the remaining consumers, and the
     * subscription is pointed at the first remaining consumer.
     */
    void remove(ConsumerId consumerId) throws Exception {
        List<MessageReference> toRequeue = new ArrayList<>();
        boolean consumersRemain;

        synchronized (subscription.pendingLock) {
            synchronized (subscription.dispatchLock) {
                ConsumerState removed = null;
                for (ConsumerState cs : consumers) {
                    if (cs.info.getConsumerId().equals(consumerId)) {
                        removed = cs;
                        consumers.remove(cs);
                        break;
                    }
                }
                if (removed == null) {
                    return;
                }

                for (MessageReference ref : subscription.dispatched) {
                    if (consumerId.equals(dispatchedTo.get(ref.getMessageId()))) {
                        toRequeue.add(ref);
                    }
                }
                for (MessageReference ref : toRequeue) {
                    subscription.dispatched.remove(ref);
                    dispatchedTo.remove(ref.getMessageId());
                }

                consumersRemain = !consumers.isEmpty();
                if (consumersRemain) {
                    ConsumerState first = consumers.get(0);
                    subscription.context = first.context;
                    subscription.info = first.info;
                }
            }

            Collections.reverse(toRequeue);
            for (MessageReference ref : toRequeue) {
                ref.incrementRedeliveryCounter();
                subscription.pending.addMessageFirst(ref);
            }
        }

        if (consumersRemain) {
            subscription.dispatchPending();
        }
    }

    /**
     * Forgets the attached consumers but keeps the record of dispatched
     * messages.
     */
    void removeAll() {
        synchronized (subscription.pendingLock) {
            synchronized (subscription.dispatchLock) {
                consumers.clear();
            }
        }
    }

    void clear() {
        synchronized (subscription.pendingLock) {
            synchronized (subscription.dispatchLock) {
                dispatchedTo.clear();
                consumers.clear();
            }
        }
    }

    int size() {
        return consumers.size();
    }

    boolean isEmpty() {
        return consumers.isEmpty();
    }

    /**
     * Picks the next consumer and has the subscription dispatch the message
     * to it. Returns false when every consumer is full. Called with the
     * subscription's dispatch lock held.
     */
    boolean dispatch(MessageReference node, Dispatcher dispatcher) throws IOException {
        ConsumerState target = select();
        if (target == null) {
            return false;
        }

        ConnectionContext savedContext = subscription.context;
        ConsumerInfo savedInfo = subscription.info;
        subscription.context = target.context;
        subscription.info = target.info;
        try {
            boolean result = dispatcher.dispatch(node);
            if (result) {
                dispatchedTo.put(node.getMessageId(), target.info.getConsumerId());
                target.dispatched++;
                if (target.pullCredit > 0) {
                    target.pullCredit--;
                    target.pulled++;
                }
            }
            return result;
        } finally {
            subscription.context = savedContext;
            subscription.info = savedInfo;
        }
    }

    boolean isDispatchedTo(ConsumerId consumerId, MessageId messageId) {
        return consumerId.equals(dispatchedTo.get(messageId));
    }

    /**
     * Releases the prefetch slot of the consumer the message was dispatched
     * to. A message acknowledged in a transaction stays with its consumer
     * until the commit, as it stays in the dispatched list until then.
     * Called with the subscription's dispatch lock held.
     */
    void acknowledged(ConnectionContext context, MessageId messageId) {
        if (!context.isInTransaction()) {
            release(messageId);
            return;
        }
        context.getTransaction().addSynchronization(new Synchronization() {
            @Override
            public void afterCommit() throws Exception {
                synchronized (subscription.dispatchLock) {
                    release(messageId);
                }
                subscription.dispatchPending();
            }
        });
    }

    private void release(MessageId messageId) {
        ConsumerId cid = dispatchedTo.remove(messageId);
        if (cid != null) {
            ConsumerState cs = find(cid);
            if (cs != null) {
                cs.dispatched--;
            }
        }
    }

    private ConsumerState find(ConsumerId consumerId) {
        for (ConsumerState cs : consumers) {
            if (cs.info.getConsumerId().equals(consumerId)) {
                return cs;
            }
        }
        return null;
    }

    /**
     * A pull from a consumer with a prefetch of zero. The consumer may take
     * the messages the pull asks for. A pull that ends without a message is
     * answered with an empty dispatch, which the client is waiting for.
     */
    void pull(MessagePull pull) throws IOException {
        final ConsumerState cs = find(pull.getConsumerId());
        if (cs == null || !cs.isPull()) {
            return;
        }

        final long pulledBefore;
        synchronized (subscription.pendingLock) {
            pulledBefore = cs.pulled;
            cs.pullCredit = pull.getQuantity();
        }
        subscription.dispatchPending();

        final boolean alwaysSignalDone = pull.isAlwaysSignalDone();
        if (cs.pulled == pulledBefore || alwaysSignalDone) {
            // a timeout of -1 is a receiveNoWait
            if (pull.getTimeout() == -1) {
                endPull(cs, pulledBefore, alwaysSignalDone);
            } else if (pull.getTimeout() > 0) {
                subscription.scheduler.executeAfterDelay(
                        () -> endPull(cs, pulledBefore, alwaysSignalDone), pull.getTimeout());
            }
        }
    }

    private void endPull(ConsumerState cs, long pulledBefore, boolean alwaysSignalDone) {
        synchronized (subscription.pendingLock) {
            if (!consumers.contains(cs) || (cs.pulled != pulledBefore && !alwaysSignalDone)) {
                return;
            }
            cs.pullCredit = 0;
            MessageDispatch md = new MessageDispatch();
            md.setConsumerId(cs.info.getConsumerId());
            if (cs.info.isDispatchAsync()) {
                cs.context.getConnection().dispatchAsync(md);
            } else {
                cs.context.getConnection().dispatchSync(md);
            }
        }
    }

    /**
     * True when there is no consumer that can take another message.
     */
    boolean isFull() {
        List<ConsumerState> snapshot = consumers;
        if (snapshot.isEmpty()) {
            return true;
        }
        for (ConsumerState cs : snapshot) {
            if (!cs.isFull()) {
                return false;
            }
        }
        return true;
    }

    int countBeforeFull() {
        int total = 0;
        for (ConsumerState cs : consumers) {
            total += cs.countBeforeFull();
        }
        return total;
    }

    /**
     * Round-robin over the consumers, skipping the full ones. Called with the
     * subscription's dispatch lock held.
     */
    ConsumerState select() {
        List<ConsumerState> snapshot = consumers;
        int size = snapshot.size();
        if (size == 0) {
            return null;
        }
        for (int i = 0; i < size; i++) {
            int idx = (nextConsumerIndex + i) % size;
            ConsumerState cs = snapshot.get(idx);
            if (!cs.isFull()) {
                nextConsumerIndex = (idx + 1) % size;
                return cs;
            }
        }
        return null;
    }

    static final class ConsumerState {
        final ConnectionContext context;
        final ConsumerInfo info;
        int dispatched;
        // of a consumer with a prefetch of zero: the messages its pull may
        // still take, and the messages it has pulled so far
        int pullCredit;
        long pulled;

        ConsumerState(ConnectionContext context, ConsumerInfo info) {
            this.context = context;
            this.info = info;
        }

        boolean isPull() {
            return info.getPrefetchSize() == 0;
        }

        boolean isFull() {
            return isPull() ? pullCredit == 0 : dispatched >= info.getPrefetchSize();
        }

        int countBeforeFull() {
            return isPull() ? pullCredit : Math.max(0, info.getPrefetchSize() - dispatched);
        }
    }
}
