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
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Stream;

import jakarta.jms.InvalidDestinationException;
import jakarta.jms.JMSException;

import org.apache.activemq.ActiveMQErrorCode;
import org.apache.activemq.advisory.AdvisorySupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.ConsumerBrokerExchange;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.CommandTypes;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConsumerControl;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.RemoveSubscriptionInfo;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.NoLocalSubscriptionAware;
import org.apache.activemq.store.PersistenceAdapter;
import org.apache.activemq.store.SharedSubscriptionAware;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.usage.SystemUsage;
import org.apache.activemq.util.JMSExceptionSupport;
import org.apache.activemq.util.LongSequenceGenerator;
import org.apache.activemq.util.SubscriptionKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 */
public class TopicRegion extends AbstractRegion {
    private static final Logger LOG = LoggerFactory.getLogger(TopicRegion.class);
    protected final ConcurrentMap<SubscriptionKey, DurableTopicSubscription> durableSubscriptions = new ConcurrentHashMap<SubscriptionKey, DurableTopicSubscription>();
    private final LongSequenceGenerator recoveredDurableSubIdGenerator = new LongSequenceGenerator();
    private final SessionId recoveredDurableSubSessionId = new SessionId(new ConnectionId("OFFLINE"), recoveredDurableSubIdGenerator.getNextSequenceId());
    private boolean keepDurableSubsActive;

    // Shared subscriptions, where the consumers of one subscription name share
    // its messages. A shared durable subscription is also in durableSubscriptions.
    private final ConcurrentMap<SubscriptionKey, SharedDurableTopicSubscription> sharedDurableSubs = new ConcurrentHashMap<>();
    private final ConcurrentMap<SubscriptionKey, SharedTopicSubscription> sharedNonDurableSubs = new ConcurrentHashMap<>();
    private final ConcurrentMap<ConsumerId, SubscriptionKey> consumerToSharedKey = new ConcurrentHashMap<>();
    // Creating, joining, leaving, removing and converting a shared subscription
    // happen one at a time for a subscription name. The locks are striped by
    // name, and their count is a power of two for the choice by mask.
    private final Object[] sharedSubscriptionLocks = Stream.generate(Object::new).limit(64).toArray();
    private boolean topicSubscriptionUpgradeEnabled;
    private boolean topicSubscriptionDowngradeEnabled;

    private Timer cleanupTimer;
    private TimerTask cleanupTask;

    public TopicRegion(RegionBroker broker, DestinationStatistics destinationStatistics, SystemUsage memoryManager, TaskRunnerFactory taskRunnerFactory,
                       DestinationFactory destinationFactory) {
        super(broker, destinationStatistics, memoryManager, taskRunnerFactory, destinationFactory);
        if (broker.getBrokerService().getOfflineDurableSubscriberTaskSchedule() != -1 && broker.getBrokerService().getOfflineDurableSubscriberTimeout() != -1) {
            this.cleanupTimer = new Timer("ActiveMQ Durable Subscriber Cleanup Timer", true);
            this.cleanupTask = new TimerTask() {
                @Override
                public void run() {
                    doCleanup();
                }
            };
            this.cleanupTimer.schedule(cleanupTask, broker.getBrokerService().getOfflineDurableSubscriberTaskSchedule(), broker.getBrokerService().getOfflineDurableSubscriberTaskSchedule());
        }
    }

    @Override
    public void stop() throws Exception {
        super.stop();
        if (cleanupTimer != null) {
            cleanupTimer.cancel();
        }
    }

    public void doCleanup() {
        long now = System.currentTimeMillis();
        for (Map.Entry<SubscriptionKey, DurableTopicSubscription> entry : durableSubscriptions.entrySet()) {
            DurableTopicSubscription sub = entry.getValue();
            if (!sub.isActive()) {
                long offline = sub.getOfflineTimestamp();
                if (offline != -1 && now - offline >= broker.getBrokerService().getOfflineDurableSubscriberTimeout()) {
                    LOG.info("Destroying durable subscriber due to inactivity: {}", sub);
                    try {
                        RemoveSubscriptionInfo info = new RemoveSubscriptionInfo();
                        info.setClientId(entry.getKey().getClientId());
                        info.setSubscriptionName(entry.getKey().getSubscriptionName());
                        ConnectionContext context = new ConnectionContext();
                        context.setBroker(broker);
                        context.setClientId(entry.getKey().getClientId());
                        removeSubscription(context, info);
                    } catch (Exception e) {
                        LOG.error("Failed to remove inactive durable subscriber", e);
                    }
                }
            }
        }
    }

    @Override
    public Subscription addConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
        if (!isLocalSharedConsumer(info)) {
            if (info.isDurable() && !sharedDurableSubs.isEmpty()) {
                downgradeForUnsharedConsumer(context, info);
            }
            return doAddConsumer(context, info);
        }

        if (info.getSubscriptionName() == null || info.getSubscriptionName().isEmpty()) {
            throw new JMSException("Shared subscription name cannot be null or empty",
                    ActiveMQErrorCode.INVALID_SUBSCRIPTION_NAME);
        }
        final int prefetch = policyPrefetch(info.getDestination(), info.isDurable(), info.getPrefetchSize());
        if (prefetch != info.getPrefetchSize()) {
            info.setPrefetchSize(prefetch);
            if (prefetch == 0) {
                tellConsumerToPull(context, info.getConsumerId());
            }
        }
        final SubscriptionKey sharedKey = sharedKey(effectiveClientId(context, info), info.getSubscriptionName());
        synchronized (sharedSubscriptionLock(info.getSubscriptionName())) {
            if (info.isDurable()) {
                return addSharedDurableConsumer(context, info, sharedKey);
            } else {
                return addSharedNonDurableConsumer(context, info, sharedKey);
            }
        }
    }

    private Subscription addSharedDurableConsumer(ConnectionContext context, ConsumerInfo info,
            SubscriptionKey sharedKey) throws Exception {
        normalizeClientId(context);

        SubscriptionKey joinKey = sharedKey;
        SharedDurableTopicSubscription existing = sharedDurableSubs.get(sharedKey);
        if (existing == null) {
            checkStoreKeepsSharedFlag(info);
            // an unshared subscription of this name and client id is converted, when that is allowed, and then joined
            existing = upgradeForSharedConsumer(context, info);
            if (existing != null) {
                joinKey = sharedKey(context.getClientId(), info.getSubscriptionName());
            }
        }
        if (existing != null) {
            validateSharedSubscriptionMatch(info, existing.getConsumerInfo());
            try {
                existing.addConsumer(context, info);
                subscriptions.put(info.getConsumerId(), existing);
                consumerToSharedKey.put(info.getConsumerId(), joinKey);
                if (!existing.isActive()) {
                    synchronized (existing.lifecycleLock) {
                        existing.activate(usageManager, context, info, broker);
                    }
                    onSharedDurableReactivated(context, existing);
                }
            } catch (Exception e) {
                // no remove follows a consumer that was not added
                consumerToSharedKey.remove(info.getConsumerId());
                try {
                    removeSharedDurableConsumer(context, info, joinKey);
                } catch (Exception removeFailure) {
                    e.addSuppressed(removeFailure);
                }
                throw e;
            }
            LOG.debug("Consumer {} joined shared durable subscription '{}'", info.getConsumerId(), joinKey);
            return existing;
        }

        LOG.debug("Consumer {} creating new shared durable subscription '{}'", info.getConsumerId(), sharedKey);
        Subscription sub = doAddConsumer(context, info);
        consumerToSharedKey.put(info.getConsumerId(), sharedKey);
        return sub;
    }

    private Subscription addSharedNonDurableConsumer(ConnectionContext context, ConsumerInfo info,
            SubscriptionKey sharedKey) throws Exception {
        normalizeClientId(context);

        SharedTopicSubscription existing = sharedNonDurableSubs.get(sharedKey);
        if (existing != null) {
            validateSharedSubscriptionMatch(info, existing.getConsumerInfo());
            existing.addConsumer(context, info);
            subscriptions.put(info.getConsumerId(), existing);
            consumerToSharedKey.put(info.getConsumerId(), sharedKey);
            LOG.debug("Consumer {} joined shared non-durable subscription '{}'", info.getConsumerId(), sharedKey);
            return existing;
        }

        final Subscription sub;
        try {
            sub = doAddConsumer(context, info);
        } catch (Exception e) {
            // a subscription that could not be created is not left for the next consumer to join
            final SharedTopicSubscription created = sharedNonDurableSubs.remove(sharedKey);
            if (created != null) {
                onSharedNonDurableDestroyed(created);
                created.destroy();
            }
            throw e;
        }
        consumerToSharedKey.put(info.getConsumerId(), sharedKey);
        return sub;
    }

    private Subscription doAddConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
        if (info.isDurable()) {
            if (broker.getBrokerService().isRejectDurableConsumers()) {
                throw new JMSException("Durable Consumers are not allowed");
            }
            ActiveMQDestination destination = info.getDestination();
            if (!destination.isPattern()) {
                // Make sure the destination is created.
                lookup(context, destination,true);
            }
            String clientId = context.getClientId();
            String subscriptionName = info.getSubscriptionName();
            SubscriptionKey key = new SubscriptionKey(clientId, subscriptionName);
            DurableTopicSubscription sub = durableSubscriptions.get(key);
            if (sub != null) {
                checkDurableConsumerInUse(context, sub, key);
                if (hasDurableSubChanged(info, sub.getConsumerInfo())) {
                    // Recreate the subscription instead of handing off this instance. Stale cleanup
                    // can only deactivate the old instance, so no lifecycle lock is needed here.
                    // Keep it out of destination deletion, which holds the destinations read lock.
                    durableSubscriptions.remove(key);
                    destinationsLock.readLock().lock();
                    try {
                        for (Destination dest : destinations.values()) {
                            // Account for virtual destinations
                            if (dest instanceof Topic){
                                Topic topic = (Topic)dest;
                                topic.deleteSubscription(context, key);
                            }
                        }
                    } finally {
                        destinationsLock.readLock().unlock();
                    }
                    super.removeConsumer(context, sub.getConsumerInfo());
                    return createDurableSubscription(context, info, key);
                } else {
                    // Reuse the same subscription. Hold the guard through activation so stale
                    // disconnect cleanup cannot overlap the handoff. Take it without destinationsLock:
                    // activation and cleanup can wait for dispatch, which may need to create a topic.
                    synchronized (sub.lifecycleLock) {
                        if (durableSubscriptions.get(key) != sub) {
                            throw new JMSException("Durable subscription changed during reattach: " + key);
                        }
                        checkDurableConsumerInUse(context, sub, key);
                        // Change the consumer id key of the durable sub.
                        if (sub.getConsumerInfo().getConsumerId() != null) {
                            subscriptions.remove(sub.getConsumerInfo().getConsumerId());
                        }
                        // set the info and context to the new ones.
                        // this is set in the activate() call below, but
                        // that call is a NOP if it is already active.
                        // hence need to set here and deactivate it first
                        if ((sub.context != context) || (sub.info != info)) {
                            sub.info = info;
                            sub.context = context;
                            sub.deactivate(keepDurableSubsActive, info.getLastDeliveredSequenceId());
                        }
                        //If NoLocal we need to update the NoLocal selector with the new connectionId
                        //Simply setting the selector with the current one will trigger a
                        //refresh of of the connectionId for the NoLocal expression
                        if (info.isNoLocal()) {
                            sub.setSelector(sub.getSelector());
                        }
                        subscriptions.put(info.getConsumerId(), sub);
                        try {
                            sub.activate(usageManager, context, info, broker);
                        } catch (Exception e) {
                            // no remove follows a consumer that was not added
                            try {
                                sub.deactivate(keepDurableSubsActive, info.getLastDeliveredSequenceId());
                            } catch (Exception deactivateFailure) {
                                e.addSuppressed(deactivateFailure);
                            }
                            throw e;
                        }
                        return sub;
                    }
                }
            } else {
                return createDurableSubscription(context, info, key);
            }
        } else {
            return super.addConsumer(context, info);
        }
    }

    private DurableTopicSubscription createDurableSubscription(ConnectionContext context, ConsumerInfo info,
            SubscriptionKey key) throws Exception {
        try {
            super.addConsumer(context, info);
            final DurableTopicSubscription sub = durableSubscriptions.get(key);
            if (sub == null) {
                throw new JMSException("Cannot use the same consumerId: " + info.getConsumerId() +
                                       " for two different durable subscriptions clientID: " + key.getClientId() +
                                       " subscriberName: " + key.getSubscriptionName());
            }
            sub.activate(usageManager, context, info, broker);
            return sub;
        } catch (Exception e) {
            removeFailedDurableSubscription(context, info, key);
            throw e;
        }
    }

    // No remove follows a consumer that was not added. A subscription that
    // could not be created is removed here, the way an unsubscribe removes it.
    // The store may be what failed, so a step that fails does not stop the rest.
    private void removeFailedDurableSubscription(ConnectionContext context, ConsumerInfo info, SubscriptionKey key) {
        final DurableTopicSubscription sub = durableSubscriptions.get(key);
        if (sub == null || sub.getConsumerInfo() != info) {
            return;
        }
        durableSubscriptions.remove(key, sub);
        sharedDurableSubs.values().removeIf(shared -> shared == sub);
        destinationsLock.readLock().lock();
        try {
            for (Destination dest : destinations.values()) {
                try {
                    if (dest instanceof Topic) {
                        ((Topic) dest).deleteSubscription(context, key);
                    } else if (dest instanceof DestinationFilter) {
                        ((DestinationFilter) dest).deleteSubscription(context, key);
                    }
                } catch (Exception e) {
                    LOG.warn("Failed to delete durable subscription {} that could not be created from {}",
                            key, dest.getActiveMQDestination(), e);
                }
            }
        } finally {
            destinationsLock.readLock().unlock();
        }
        try {
            if (subscriptions.get(info.getConsumerId()) == sub) {
                super.removeConsumer(context, info);
            } else {
                destroySubscription(sub);
            }
        } catch (Exception e) {
            LOG.warn("Failed to remove durable subscription {} that could not be created", key, e);
        }
    }

    private void checkDurableConsumerInUse(ConnectionContext context, DurableTopicSubscription sub,
            SubscriptionKey key) throws JMSException {
        // throw this exception only if link stealing is off
        if (!context.isAllowLinkStealing() && sub.isActive()) {
            throw new JMSException("Durable consumer is in use for client: " + key.getClientId() +
                                   " and subscriptionName: " + key.getSubscriptionName());
        }
    }

    @Override
    public void removeConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
        final SubscriptionKey sharedKey = consumerToSharedKey.remove(info.getConsumerId());
        if (sharedKey == null) {
            doRemoveConsumer(context, info);
        } else {
            synchronized (sharedSubscriptionLock(sharedKey.getSubscriptionName())) {
                if (info.isDurable()) {
                    removeSharedDurableConsumer(context, info, sharedKey);
                } else {
                    removeSharedNonDurableConsumer(context, info, sharedKey);
                }
            }
        }
        // the consumer that created a durable or a shared subscription was added with a guard
        synchronized (consumerChangeMutexMap) {
            consumerChangeMutexMap.remove(info.getConsumerId());
        }
    }

    private void removeSharedDurableConsumer(ConnectionContext context, ConsumerInfo info,
            SubscriptionKey sharedKey) throws Exception {
        SharedDurableTopicSubscription sub = sharedDurableSubs.get(sharedKey);
        if (sub == null) {
            doRemoveConsumer(context, info);
            return;
        }

        subscriptions.remove(info.getConsumerId());
        sub.removeConsumer(info.getConsumerId());
        LOG.debug("Consumer {} left shared durable subscription '{}', {} remaining",
                info.getConsumerId(), sharedKey, sub.getConsumerCount());

        if (!sub.hasConsumers()) {
            synchronized (sub.lifecycleLock) {
                sub.deactivate(keepDurableSubsActive, info.getLastDeliveredSequenceId());
            }
        }
    }

    private void removeSharedNonDurableConsumer(ConnectionContext context, ConsumerInfo info,
            SubscriptionKey sharedKey) throws Exception {
        SharedTopicSubscription sub = sharedNonDurableSubs.get(sharedKey);
        if (sub == null) {
            doRemoveConsumer(context, info);
            return;
        }

        subscriptions.remove(info.getConsumerId());
        sub.removeConsumer(info.getConsumerId());

        // a shared non-durable subscription goes away with its last consumer
        if (!sub.hasConsumers()) {
            sharedNonDurableSubs.remove(sharedKey);
            destinationsLock.readLock().lock();
            try {
                for (Destination dest : (Set<Destination>) destinationMap.unsynchronizedGet(info.getDestination())) {
                    dest.removeSubscription(context, sub, info.getLastDeliveredSequenceId());
                }
            } finally {
                destinationsLock.readLock().unlock();
            }
            onSharedNonDurableDestroyed(sub);
            sub.destroy();
        }
    }

    private void doRemoveConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
        if (info.isDurable()) {
            SubscriptionKey key = new SubscriptionKey(context.getClientId(), info.getSubscriptionName());
            DurableTopicSubscription sub = durableSubscriptions.get(key);
            if (sub != null) {
                synchronized (sub.lifecycleLock) {
                    // Check ownership and deactivate together so a stale close cannot stop the replacement.
                    if (sub.getContext() == context && info.getConsumerId().equals(sub.getConsumerInfo().getConsumerId())) {
                        sub.deactivate(keepDurableSubsActive, info.getLastDeliveredSequenceId());
                    }
                }
            }
        } else {
            super.removeConsumer(context, info);
        }
    }

    @Override
    public void processConsumerControl(ConsumerBrokerExchange consumerExchange, ConsumerControl control) {
        final Subscription sub = subscriptions.get(control.getConsumerId());
        final boolean durable = sub instanceof SharedDurableTopicSubscription;
        if (!durable && !(sub instanceof SharedTopicSubscription)) {
            super.processConsumerControl(consumerExchange, control);
            return;
        }

        // a shared subscription has a prefetch for each of its consumers
        final int prefetch = policyPrefetch(control.getDestination(), durable, control.getPrefetch());
        try {
            if (durable) {
                ((SharedDurableTopicSubscription) sub).setPrefetchSize(control.getConsumerId(), prefetch);
            } else {
                ((SharedTopicSubscription) sub).setPrefetchSize(control.getConsumerId(), prefetch);
            }
        } catch (IOException e) {
            LOG.warn("Failed to dispatch after the prefetch change of consumer {}", control.getConsumerId(), e);
        }
        if (prefetch == 0 && control.getPrefetch() != 0) {
            tellConsumerToPull(consumerExchange.getConnectionContext(), control.getConsumerId());
        }
    }

    // A consumer of a shared subscription that comes with the client's default
    // prefetch is given the prefetch of the destination policy, as the
    // consumer of an ordinary subscription is.
    private int policyPrefetch(ActiveMQDestination destination, boolean durable, int prefetch) {
        if (destination != null && broker.getDestinationPolicy() != null) {
            final PolicyEntry entry = broker.getDestinationPolicy().getEntryFor(destination);
            if (entry != null) {
                return entry.sharedConsumerPrefetch(durable, prefetch);
            }
        }
        return prefetch;
    }

    // with a prefetch of zero the consumer has to pull its messages
    private static void tellConsumerToPull(ConnectionContext context, ConsumerId consumerId) {
        if (context != null && context.getConnection() != null && context.getConnection().isManageable()) {
            final ConsumerControl control = new ConsumerControl();
            control.setConsumerId(consumerId);
            control.setPrefetch(0);
            context.getConnection().dispatchAsync(control);
        }
    }

    @Override
    public void removeSubscription(ConnectionContext context, RemoveSubscriptionInfo info) throws Exception {
        if (sharedDurableSubs.isEmpty() || isUnsharedDurableSubscription(context.getClientId(), info.getSubscriptionName())) {
            doRemoveSubscription(context, info);
            return;
        }
        synchronized (sharedSubscriptionLock(info.getSubscriptionName())) {
            doRemoveSharedSubscription(context, info);
        }
    }

    private void doRemoveSharedSubscription(ConnectionContext context, RemoveSubscriptionInfo info) throws Exception {
        // A subscription of the client id comes first. Only a connection
        // without a client id of its own means the shared durable
        // subscription that is known by its name alone.
        final DurableTopicSubscription own = durableSubscriptions.get(
                sharedKey(context.getClientId(), info.getSubscriptionName()));
        final SharedDurableTopicSubscription sharedSub;
        if (own instanceof SharedDurableTopicSubscription) {
            sharedSub = (SharedDurableTopicSubscription) own;
        } else if (own == null && info.isClientIdGenerated()) {
            sharedSub = sharedDurableSubs.get(sharedKey("", info.getSubscriptionName()));
        } else {
            sharedSub = null;
        }
        if (sharedSub == null) {
            doRemoveSubscription(context, info);
            return;
        }

        if (sharedSub.isActive()) {
            throw new JMSException("Shared durable consumer is in use", ActiveMQErrorCode.SUBSCRIPTION_IN_USE);
        }

        sharedDurableSubs.values().removeIf(sub -> sub == sharedSub);

        final SubscriptionKey durableKey = sharedSub.getSubscriptionKey();
        if (durableSubscriptions.remove(durableKey, sharedSub)) {
            destinationsLock.readLock().lock();
            try {
                Set<Destination> dests = destinationMap.unsynchronizedGet(sharedSub.getConsumerInfo().getDestination());
                if (dests != null) {
                    for (Destination dest : dests) {
                        if (dest instanceof Topic) {
                            ((Topic) dest).deleteSubscription(context, durableKey);
                        } else if (dest instanceof DestinationFilter) {
                            ((DestinationFilter) dest).deleteSubscription(context, durableKey);
                        }
                    }
                }
            } finally {
                destinationsLock.readLock().unlock();
            }
        }
        destroySubscription(sharedSub);
    }

    private boolean isUnsharedDurableSubscription(String clientId, String subscriptionName) {
        DurableTopicSubscription sub = durableSubscriptions.get(sharedKey(clientId, subscriptionName));
        return sub != null && !(sub instanceof SharedDurableTopicSubscription);
    }

    private void doRemoveSubscription(ConnectionContext context, RemoveSubscriptionInfo info) throws Exception {
        // clientId from connection context
        final String clientId = context.getClientId();
        SubscriptionKey key = new SubscriptionKey(clientId, info.getSubscriptionName());
        DurableTopicSubscription sub = durableSubscriptions.get(key);
        if (sub == null) {
            throw new InvalidDestinationException("No durable subscription exists for clientID: " +
                                                  clientId + " and subscriptionName: " +
                                                  info.getSubscriptionName());
        }
        if (sub.isActive()) {
            throw new JMSException("Durable consumer is in use");
        } else {
            durableSubscriptions.remove(key);
        }

        destinationsLock.readLock().lock();
        try {
            for (Destination dest : destinations.values()) {
                if (dest instanceof Topic){
                    Topic topic = (Topic)dest;
                    topic.deleteSubscription(context, key);
                } else if (dest instanceof DestinationFilter) {
                    DestinationFilter filter = (DestinationFilter) dest;
                    filter.deleteSubscription(context, key);
                }
            }
        } finally {
            destinationsLock.readLock().unlock();
        }

        if (subscriptions.get(sub.getConsumerInfo().getConsumerId()) != null) {
            super.removeConsumer(context, sub.getConsumerInfo());
        } else {
            // try destroying inactive subscriptions
            destroySubscription(sub);
        }
    }

    @Override
    public String toString() {
        return "TopicRegion: destinations=" + destinations.size() + ", subscriptions=" + subscriptions.size() + ", memory=" + usageManager.getMemoryUsage().getPercentUsage() + "%";
    }

    @Override
    protected List<Subscription> addSubscriptionsForDestination(ConnectionContext context, Destination dest) throws Exception {
        List<Subscription> rc = super.addSubscriptionsForDestination(context, dest);
        Set<Subscription> dupChecker = new HashSet<Subscription>(rc);

        TopicMessageStore store = (TopicMessageStore)dest.getMessageStore();
        // Eagerly recover the durable subscriptions
        if (store != null) {
            SubscriptionInfo[] infos = store.getAllSubscriptions();
            for (int i = 0; i < infos.length; i++) {

                SubscriptionInfo info = infos[i];
                LOG.debug("Restoring durable subscription: {}", info);
                SubscriptionKey key = new SubscriptionKey(info);

                // A single durable sub may be subscribing to multiple topics.
                // so it might exist already.
                DurableTopicSubscription sub = durableSubscriptions.get(key);
                ConsumerInfo consumerInfo = createInactiveConsumerInfo(info);
                if (sub == null) {
                    ConnectionContext c = new ConnectionContext();
                    c.setBroker(context.getBroker());
                    c.setClientId(key.getClientId());
                    c.setConnectionId(consumerInfo.getConsumerId().getParentId().getParentId());
                    sub = (DurableTopicSubscription)createSubscription(c, consumerInfo);
                    sub.setOfflineTimestamp(System.currentTimeMillis());
                }

                if (dupChecker.contains(sub)) {
                    continue;
                }

                dupChecker.add(sub);
                rc.add(sub);
                dest.addSubscription(context, sub);
            }

            // Now perhaps there other durable subscriptions (via wild card)
            // that would match this destination..
            for (DurableTopicSubscription sub : durableSubscriptions.values()) {
                // Skip over subscriptions that we already added..
                if (dupChecker.contains(sub)) {
                    continue;
                }

                if (sub.matches(dest.getActiveMQDestination())) {
                    rc.add(sub);
                    dest.addSubscription(context, sub);
                }
            }
        }
        return rc;
    }

    public ConsumerInfo createInactiveConsumerInfo(SubscriptionInfo info) {
        ConsumerInfo rc = new ConsumerInfo();
        rc.setSelector(info.getSelector());
        rc.setSubscriptionName(info.getSubscriptionName());
        rc.setDestination(info.getSubscribedDestination());
        rc.setConsumerId(createConsumerId());
        rc.setNoLocal(info.isNoLocal());
        if (info.isShared()) {
            rc.setShared(true);
            rc.setDurable(true);
            rc.setUserSpecifiedClientId(info.isUserSpecifiedClientId());
        }
        return rc;
    }

    private ConsumerId createConsumerId() {
        return new ConsumerId(recoveredDurableSubSessionId, recoveredDurableSubIdGenerator.getNextSequenceId());
    }

    protected void configureTopic(Topic topic, ActiveMQDestination destination) {
        if (broker.getDestinationPolicy() != null) {
            PolicyEntry entry = broker.getDestinationPolicy().getEntryFor(destination);
            if (entry != null) {
                entry.configure(broker,topic);
            }
        }
    }

    @Override
    protected Subscription createSubscription(ConnectionContext context, ConsumerInfo info) throws JMSException {
        ActiveMQDestination destination = info.getDestination();

        if (isLocalSharedConsumer(info)) {
            return info.isDurable()
                ? createSharedDurableSubscription(context, info, destination)
                : createSharedNonDurableSubscription(context, info, destination);
        }

        if (info.isDurable()) {
            if (AdvisorySupport.isAdvisoryTopic(info.getDestination())) {
                throw new JMSException("Cannot create a durable subscription for an advisory Topic");
            }
            SubscriptionKey key = new SubscriptionKey(context.getClientId(), info.getSubscriptionName());
            DurableTopicSubscription sub = durableSubscriptions.get(key);

            if (sub == null) {

                sub = new DurableTopicSubscription(broker, usageManager, context, info, keepDurableSubsActive);

                if (destination != null && broker.getDestinationPolicy() != null) {
                    PolicyEntry entry = broker.getDestinationPolicy().getEntryFor(destination);
                    if (entry != null) {
                        entry.configure(broker, usageManager, sub);
                    }
                }
                durableSubscriptions.put(key, sub);
            } else {
                throw new JMSException("Durable subscription is already active for clientID: " +
                                       context.getClientId() + " and subscriptionName: " +
                                       info.getSubscriptionName());
            }
            return sub;
        }
        try {
            TopicSubscription answer = new TopicSubscription(broker, context, info, usageManager);
            // lets configure the subscription depending on the destination
            if (destination != null && broker.getDestinationPolicy() != null) {
                PolicyEntry entry = broker.getDestinationPolicy().getEntryFor(destination);
                if (entry != null) {
                    entry.configure(broker, usageManager, answer);
                }
            }
            answer.init();
            return answer;
        } catch (Exception e) {
            LOG.debug("Failed to create TopicSubscription ", e);
            JMSException jmsEx = new JMSException("Couldn't create TopicSubscription");
            jmsEx.setLinkedException(e);
            throw jmsEx;
        }
    }

    private Subscription createSharedDurableSubscription(ConnectionContext context, ConsumerInfo info,
            ActiveMQDestination destination) throws JMSException {
        final SubscriptionKey sharedKey = sharedKey(effectiveClientId(context, info), info.getSubscriptionName());
        final SubscriptionKey key = sharedKey(context.getClientId(), info.getSubscriptionName());

        if (durableSubscriptions.containsKey(key)) {
            throw new JMSException("Shared durable subscription is already active: " + info.getSubscriptionName(),
                    ActiveMQErrorCode.SUBSCRIPTION_ALREADY_EXISTS);
        }

        SharedDurableTopicSubscription sub = new SharedDurableTopicSubscription(broker, usageManager, context, info,
                keepDurableSubsActive);
        if (destination != null && broker.getDestinationPolicy() != null) {
            PolicyEntry entry = broker.getDestinationPolicy().getEntryFor(destination);
            if (entry != null) {
                entry.configure(broker, usageManager, sub);
            }
        }
        durableSubscriptions.put(key, sub);
        sharedDurableSubs.put(sharedKey, sub);
        return sub;
    }

    private Subscription createSharedNonDurableSubscription(ConnectionContext context, ConsumerInfo info,
            ActiveMQDestination destination) throws JMSException {
        try {
            final SubscriptionKey sharedKey = sharedKey(effectiveClientId(context, info), info.getSubscriptionName());
            SharedTopicSubscription sub = new SharedTopicSubscription(broker, usageManager, context, info);
            sharedNonDurableSubs.put(sharedKey, sub);
            return sub;
        } catch (Exception e) {
            JMSException jmsEx = new JMSException("Couldn't create shared TopicSubscription");
            jmsEx.setLinkedException(e);
            throw jmsEx;
        }
    }

    /**
     * Changes what the store has recorded about an existing durable
     * subscription being shared. Its position, and so the messages waiting
     * for it, stays as it is.
     */
    private static void recordSharedFlag(TopicMessageStore store, String clientId, String subscriptionName,
            boolean shared, boolean userSpecifiedClientId) throws IOException {
        SubscriptionInfo stored = store.lookupSubscription(clientId, subscriptionName);
        if (stored == null
                || (stored.isShared() == shared && stored.isUserSpecifiedClientId() == userSpecifiedClientId)) {
            return;
        }
        stored.setShared(shared);
        stored.setUserSpecifiedClientId(userSpecifiedClientId);
        // A store that holds on to the object it was given has the change
        // already. One that keeps its own copy needs it written again.
        SubscriptionInfo current = store.lookupSubscription(clientId, subscriptionName);
        if (current != null
                && (current.isShared() != shared || current.isUserSpecifiedClientId() != userSpecifiedClientId)) {
            store.addSubscription(stored, false);
        }
    }

    /**
     * Converts a durable subscription between shared and unshared. This is
     * the one place a conversion happens, whether an administrator asked for
     * it or a connecting client caused it. The conversion switches are not
     * consulted here: they decide what a client may cause and are checked
     * before this is called for one.
     * <p>
     * The subscription keeps its entry in the store and the messages waiting
     * for it. Only the object that represents it in the broker is replaced.
     *
     * @return true when the subscription was converted, false when it was
     *         already of the requested kind
     * @throws JMSException when there is no such subscription, when it has an
     *         active consumer, when the store cannot record a shared
     *         subscription, or when a shared subscription that does not belong
     *         to a client id is to become unshared
     */
    public boolean convertDurableSubscription(SubscriptionKey key, boolean shared) throws Exception {
        synchronized (sharedSubscriptionLock(key.getSubscriptionName())) {
            return doConvertDurableSubscription(key, shared);
        }
    }

    private boolean doConvertDurableSubscription(SubscriptionKey key, boolean shared) throws Exception {
        final DurableTopicSubscription existing = durableSubscriptions.get(key);
        if (existing == null) {
            throw new InvalidDestinationException("No durable subscription exists for clientID: " + key.getClientId()
                    + " and subscriptionName: " + key.getSubscriptionName());
        }
        final boolean wasShared = existing instanceof SharedDurableTopicSubscription;
        if (wasShared == shared) {
            return false;
        }
        if (existing.isActive()) {
            throw new JMSException("Cannot convert durable subscription '" + key.getSubscriptionName()
                    + "' while it has an active consumer.", ActiveMQErrorCode.SUBSCRIPTION_IN_USE);
        }
        final ConsumerInfo existingInfo = existing.getConsumerInfo();
        if (shared) {
            checkStoreKeepsSharedFlag(existingInfo);
        } else if (!existingInfo.isUserSpecifiedClientId()) {
            // As an unshared subscription it would belong to a client id the
            // broker generated, and no subscriber could ever reconnect to it.
            throw new JMSException("Cannot convert shared durable subscription '" + key.getSubscriptionName()
                    + "' to an unshared subscription: it does not belong to a client identifier."
                    + " Destroy the subscription instead.");
        }

        // an unshared durable subscription always belongs to its client id
        final SubscriptionInfo replacementInfo = new SubscriptionInfo(key.getClientId(), key.getSubscriptionName());
        replacementInfo.setSelector(existingInfo.getSelector());
        replacementInfo.setSubscribedDestination(existingInfo.getDestination());
        replacementInfo.setNoLocal(existingInfo.isNoLocal());
        replacementInfo.setShared(shared);
        replacementInfo.setUserSpecifiedClientId(shared);

        durableSubscriptions.remove(key);
        sharedDurableSubs.values().removeIf(sub -> sub == existing);
        destinationsLock.readLock().lock();
        try {
            for (Destination dest : destinations.values()) {
                Destination target = dest;
                while (target instanceof DestinationFilter) {
                    target = ((DestinationFilter) target).getNext();
                }
                if (target instanceof Topic) {
                    Topic topic = (Topic) target;
                    topic.detachDurableSubscription(key);
                    TopicMessageStore store = (TopicMessageStore) topic.getMessageStore();
                    if (store != null) {
                        recordSharedFlag(store, key.getClientId(), key.getSubscriptionName(), shared, shared);
                    }
                }
            }
        } finally {
            destinationsLock.readLock().unlock();
        }
        if (existingInfo.getConsumerId() != null) {
            subscriptions.remove(existingInfo.getConsumerId());
        }
        destroySubscription(existing);

        // put an inactive subscription of the other kind in its place, the way one is restored at startup
        final ConsumerInfo replacementConsumer = createInactiveConsumerInfo(replacementInfo);
        final ConnectionContext context = new ConnectionContext();
        context.setBroker(broker);
        context.setClientId(key.getClientId());
        context.setConnectionId(replacementConsumer.getConsumerId().getParentId().getParentId());
        final DurableTopicSubscription replacement = (DurableTopicSubscription) createSubscription(context, replacementConsumer);
        replacement.setOfflineTimestamp(existing.getOfflineTimestamp());
        destinationsLock.readLock().lock();
        try {
            Set<Destination> dests = destinationMap.unsynchronizedGet(replacementConsumer.getDestination());
            if (dests != null) {
                for (Destination dest : dests) {
                    dest.addSubscription(context, replacement);
                }
            }
        } finally {
            destinationsLock.readLock().unlock();
        }
        LOG.info("Converted durable subscription {} to {}", key, shared ? "shared" : "unshared");
        return true;
    }

    /**
     * Converts every shared durable subscription to an unshared one, for an
     * administrator preparing to move to a broker without shared
     * subscriptions. A subscription that cannot be converted is left as it is.
     *
     * @return one line for each shared durable subscription, saying whether
     *         it was converted or why it was skipped
     */
    public List<String> downgradeSharedDurableSubscriptions() {
        final List<String> report = new ArrayList<>();
        for (Map.Entry<SubscriptionKey, DurableTopicSubscription> entry : new ArrayList<>(durableSubscriptions.entrySet())) {
            if (!(entry.getValue() instanceof SharedDurableTopicSubscription)) {
                continue;
            }
            try {
                convertDurableSubscription(entry.getKey(), false);
                report.add("converted " + entry.getKey());
            } catch (Exception e) {
                report.add("skipped " + entry.getKey() + ": " + e.getMessage());
            }
        }
        return report;
    }

    /**
     * A shared durable subscription is only allowed where the store can
     * record that it is shared. Otherwise it would come back as an ordinary
     * durable subscription after a restart. An adapter that implements
     * {@link SharedSubscriptionAware} says so itself. Any other adapter stores
     * the SubscriptionInfo with its wire format, which carries the shared flag
     * from OpenWire v13.
     */
    private void checkStoreKeepsSharedFlag(ConsumerInfo info) throws JMSException {
        final BrokerService brokerService = broker.getBrokerService();
        if (!brokerService.isPersistent()) {
            return;
        }
        final PersistenceAdapter adapter;
        try {
            adapter = brokerService.getPersistenceAdapter();
        } catch (IOException e) {
            throw JMSExceptionSupport.create(e);
        }
        if (adapter instanceof SharedSubscriptionAware) {
            if (!((SharedSubscriptionAware) adapter).isPersistShared()) {
                throw new JMSException("Cannot create shared durable subscription '" + info.getSubscriptionName()
                        + "': the persistence adapter " + adapter + " cannot record that a subscription is shared");
            }
            return;
        }
        if (brokerService.getStoreOpenWireVersion() < CommandTypes.PROTOCOL_VERSION_SHARED_SUBSCRIPTION) {
            throw new JMSException("Cannot create shared durable subscription '" + info.getSubscriptionName()
                    + "': it requires storeOpenWireVersion " + CommandTypes.PROTOCOL_VERSION_SHARED_SUBSCRIPTION
                    + " or higher but the store uses version " + brokerService.getStoreOpenWireVersion());
        }
    }

    /**
     * A shared durable subscription and an unshared one may not have the same
     * name and client identifier. When a shared consumer asks for the name
     * and client id of an unshared subscription, that subscription is
     * converted if topicSubscriptionUpgradeEnabled allows it.
     *
     * @return the converted subscription for the consumer to join, or null
     *         when there was no unshared subscription in the way
     */
    private SharedDurableTopicSubscription upgradeForSharedConsumer(ConnectionContext context, ConsumerInfo info)
            throws Exception {
        final SubscriptionKey key = sharedKey(context.getClientId(), info.getSubscriptionName());
        final DurableTopicSubscription existing = durableSubscriptions.get(key);
        if (existing == null || existing instanceof SharedDurableTopicSubscription) {
            return null;
        }
        if (!topicSubscriptionUpgradeEnabled) {
            throw new JMSException(
                    "A shared durable subscription and an unshared durable subscription " +
                    "may not have the same name and client identifier. " +
                    "Subscription '" + info.getSubscriptionName() +
                    "' exists as an unshared durable subscription.",
                    ActiveMQErrorCode.SUBSCRIPTION_TYPE_CONFLICT);
        }
        // checked before anything changes, as the consumer has to be able to join the result
        validateSharedSubscriptionMatch(info, existing.getConsumerInfo());
        convertDurableSubscription(key, true);
        return (SharedDurableTopicSubscription) durableSubscriptions.get(key);
    }

    /**
     * The reverse of {@link #upgradeForSharedConsumer}: an ordinary durable
     * subscriber asks for the name and client id of a shared subscription,
     * which is converted if topicSubscriptionDowngradeEnabled allows it. The
     * subscriber then takes it up like any inactive durable subscription.
     */
    private void downgradeForUnsharedConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
        final SubscriptionKey key = sharedKey(context.getClientId(), info.getSubscriptionName());
        if (!(durableSubscriptions.get(key) instanceof SharedDurableTopicSubscription)) {
            return;
        }
        if (!topicSubscriptionDowngradeEnabled) {
            throw new JMSException(
                    "A shared durable subscription and an unshared durable subscription " +
                    "may not have the same name and client identifier. " +
                    "Subscription '" + info.getSubscriptionName() +
                    "' exists as a shared durable subscription.",
                    ActiveMQErrorCode.SUBSCRIPTION_TYPE_CONFLICT);
        }
        convertDurableSubscription(key, false);
    }

    // A consumer may only join a shared subscription that has the same topic
    // and selector. A different topic is an attempt to create a subscription
    // under a name that is already in use.
    private void validateSharedSubscriptionMatch(ConsumerInfo incoming, ConsumerInfo existing) throws JMSException {
        if (existing.getDestination() != null && !existing.getDestination().equals(incoming.getDestination())) {
            throw new JMSException(
                    "Topic mismatch for shared subscription '" + incoming.getSubscriptionName() +
                    "': existing='" + existing.getDestination() + "', incoming='" + incoming.getDestination() + "'",
                    ActiveMQErrorCode.TOPIC_MISMATCH);
        }
        String incomingSelector = incoming.getSelector();
        String existingSelector = existing.getSelector();
        if (incomingSelector == null && existingSelector == null) {
            return;
        }
        if (incomingSelector == null || !incomingSelector.equals(existingSelector)) {
            throw new JMSException(
                    "Selector mismatch for shared subscription '" + incoming.getSubscriptionName() +
                    "': existing='" + existingSelector + "', incoming='" + incomingSelector + "'",
                    ActiveMQErrorCode.SELECTOR_MISMATCH);
        }
    }

    /**
     * Called when a consumer joins a shared durable subscription that had no
     * consumers.
     */
    protected void onSharedDurableReactivated(ConnectionContext context, Subscription sub) {
    }

    /**
     * Called when the last consumer of a shared non-durable subscription has
     * left and the subscription is about to be destroyed.
     */
    protected void onSharedNonDurableDestroyed(Subscription sub) {
    }

    // A consumer forwarded by a network bridge stands for a subscriber on
    // another broker. It gets an ordinary subscription of its own here.
    private static boolean isLocalSharedConsumer(ConsumerInfo info) {
        return info.isShared() && info.getNetworkConsumerIds().isEmpty();
    }

    private Object sharedSubscriptionLock(String subscriptionName) {
        final int hash = Objects.hashCode(subscriptionName);
        return sharedSubscriptionLocks[(hash ^ (hash >>> 16)) & (sharedSubscriptionLocks.length - 1)];
    }

    private static SubscriptionKey sharedKey(String clientId, String subscriptionName) {
        return new SubscriptionKey(clientId != null ? clientId : "", subscriptionName);
    }

    private static void normalizeClientId(ConnectionContext context) {
        if (context.getClientId() == null) {
            context.setClientId("");
        }
    }

    // A shared subscription only belongs to a client id that the application set.
    private static String effectiveClientId(ConnectionContext context, ConsumerInfo info) {
        if (!info.isUserSpecifiedClientId()) {
            return "";
        }
        return context.getClientId() != null ? context.getClientId() : "";
    }

    private boolean hasDurableSubChanged(ConsumerInfo info1, ConsumerInfo info2) throws IOException {
        if (info1.getSelector() != null ^ info2.getSelector() != null) {
            return true;
        }
        if (info1.getSelector() != null && !info1.getSelector().equals(info2.getSelector())) {
            return true;
        }
        //Not all persistence adapters store the noLocal value for a subscription
        PersistenceAdapter adapter = broker.getBrokerService().getPersistenceAdapter();
        if (adapter instanceof NoLocalSubscriptionAware) {
            if (info1.isNoLocal() ^ info2.isNoLocal()) {
                return true;
            }
        }
        return !info1.getDestination().equals(info2.getDestination());
    }

    @Override
    protected Set<ActiveMQDestination> getInactiveDestinations() {
        Set<ActiveMQDestination> inactiveDestinations = super.getInactiveDestinations();
        for (Iterator<ActiveMQDestination> iter = inactiveDestinations.iterator(); iter.hasNext();) {
            ActiveMQDestination dest = iter.next();
            if (!dest.isTopic()) {
                iter.remove();
            }
        }
        return inactiveDestinations;
    }

    public DurableTopicSubscription lookupSubscription(String subscriptionName, String clientId) {
        SubscriptionKey key = new SubscriptionKey(clientId, subscriptionName);
        if (durableSubscriptions.containsKey(key)) {
            return durableSubscriptions.get(key);
        }

        return null;
    }

    public List<DurableTopicSubscription> lookupSubscriptions(String clientId) {
        List<DurableTopicSubscription> result = new ArrayList<DurableTopicSubscription>();

        for (Map.Entry<SubscriptionKey, DurableTopicSubscription> subscriptionEntry : durableSubscriptions.entrySet()) {
            if (subscriptionEntry.getKey().getClientId().equals(clientId)) {
                result.add(subscriptionEntry.getValue());
            }
        }

        return result;
    }

    public boolean isKeepDurableSubsActive() {
        return keepDurableSubsActive;
    }

    public void setKeepDurableSubsActive(boolean keepDurableSubsActive) {
        this.keepDurableSubsActive = keepDurableSubsActive;
    }

    public boolean isTopicSubscriptionUpgradeEnabled() {
        return topicSubscriptionUpgradeEnabled;
    }

    /**
     * Whether an unshared durable subscription becomes a shared one when a
     * shared consumer asks for the same name and client identifier. When
     * false, which is the default, that request is rejected. A subscription
     * with an active consumer is never converted.
     */
    public void setTopicSubscriptionUpgradeEnabled(boolean topicSubscriptionUpgradeEnabled) {
        this.topicSubscriptionUpgradeEnabled = topicSubscriptionUpgradeEnabled;
    }

    public boolean isTopicSubscriptionDowngradeEnabled() {
        return topicSubscriptionDowngradeEnabled;
    }

    /**
     * Whether a shared durable subscription becomes an unshared one when an
     * ordinary durable subscriber asks for the same name and client
     * identifier. When false, which is the default, that request is rejected.
     * A subscription with active consumers is never converted.
     */
    public void setTopicSubscriptionDowngradeEnabled(boolean topicSubscriptionDowngradeEnabled) {
        this.topicSubscriptionDowngradeEnabled = topicSubscriptionDowngradeEnabled;
    }

    public boolean durableSubscriptionExists(SubscriptionKey key) {
        return this.durableSubscriptions.containsKey(key);
    }

    public DurableTopicSubscription getDurableSubscription(SubscriptionKey key) {
        return durableSubscriptions.get(key);
    }

    public Map<SubscriptionKey, DurableTopicSubscription> getDurableSubscriptions() {
        return durableSubscriptions;
    }
}
