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
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import jakarta.jms.InvalidDestinationException;
import jakarta.jms.JMSException;

import org.apache.activemq.advisory.AdvisorySupport;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.RemoveSubscriptionInfo;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.store.DurableSubscriptionConflictException;
import org.apache.activemq.store.NoLocalSubscriptionAware;
import org.apache.activemq.store.PersistenceAdapter;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.usage.SystemUsage;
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
    // Reserve the identity until attach, rollback, or unsubscribe has finished.
    private final ConcurrentMap<SubscriptionKey, DurableChange> durableChanges = new ConcurrentHashMap<>();
    // Keep the original topic's lock even if an interceptor replaces its wrapper.
    private final ConcurrentMap<ActiveMQDestination, Object> topicLifecycleLocks = new ConcurrentHashMap<>();
    private final LongSequenceGenerator recoveredDurableSubIdGenerator = new LongSequenceGenerator();
    private final SessionId recoveredDurableSubSessionId = new SessionId(new ConnectionId("OFFLINE"), recoveredDurableSubIdGenerator.getNextSequenceId());
    private boolean keepDurableSubsActive;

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
        if (!info.isDurable()) {
            return super.addConsumer(context, info);
        }
        if (broker.getBrokerService().isRejectDurableConsumers()) {
            throw new JMSException("Durable Consumers are not allowed");
        }
        SubscriptionKey key = new SubscriptionKey(context.getClientId(), info.getSubscriptionName());
        DurableChange change = beginDurableChange(key, true, context.isAllowLinkStealing());
        try {
            ActiveMQDestination destination = info.getDestination();
            if (!destination.isPattern()) {
                // Make sure the destination is created.
                lookup(context, destination,true);
            }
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
                            addMissingTopics(context, sub);
                            sub.activate(usageManager, context, info, broker);
                        } catch (DurableSubscriptionConflictException conflict) {
                            subscriptions.remove(info.getConsumerId(), sub);
                            // Undo dispatch attachment, not the existing offline durable registration.
                            try {
                                sub.deactivate(keepDurableSubsActive, info.getLastDeliveredSequenceId());
                            } catch (Exception cleanupFailure) {
                                conflict.addSuppressed(cleanupFailure);
                            }
                            sub.rollbackAddedStoreSubscriptions(conflict);
                            throw conflict;
                        }
                        return sub;
                    }
                }
            }
            try {
                super.addConsumer(context, info);
                sub = durableSubscriptions.get(key);
                if (sub == null) {
                    throw new JMSException("Cannot use the same consumerId: " + info.getConsumerId() +
                                           " for two different durable subscriptions clientID: " + key.getClientId() +
                                           " subscriberName: " + key.getSubscriptionName());
                }
                sub.activate(usageManager, context, info, broker);
                return sub;
            } catch (DurableSubscriptionConflictException conflict) {
                rollbackRejectedDurable(context, info, key, conflict);
                throw conflict;
            }
        } finally {
            endDurableChange(key, change);
        }
    }

    private void rollbackRejectedDurable(ConnectionContext context, ConsumerInfo info, SubscriptionKey key,
            DurableSubscriptionConflictException conflict) {
        DurableTopicSubscription sub;
        // Topic creation holds the write lock while attaching from either map. Drain any
        // in-flight attachment and unpublish from both maps before inspecting the attachments.
        destinationsLock.readLock().lock();
        try {
            sub = durableSubscriptions.get(key);
            if (sub == null || sub.getConsumerInfo() != info || !durableSubscriptions.remove(key, sub)) {
                return;
            }
            subscriptions.remove(info.getConsumerId(), sub);
        } finally {
            destinationsLock.readLock().unlock();
        }

        // Do not unsubscribe or hold destinationsLock while touching cursors and stores.
        sub.rollbackDurableAttachments(context, conflict);
        sub.rollbackAddedStoreSubscriptions(conflict);
        try {
            destroySubscription(sub);
        } catch (RuntimeException cleanupFailure) {
            conflict.addSuppressed(cleanupFailure);
        } finally {
            synchronized (consumerChangeMutexMap) {
                consumerChangeMutexMap.remove(info.getConsumerId());
            }
        }
    }

    private DurableChange beginDurableChange(SubscriptionKey key, boolean attaching, boolean allowLinkStealing)
            throws JMSException, InterruptedException {
        DurableChange change = new DurableChange(attaching);
        DurableChange current;
        while ((current = durableChanges.putIfAbsent(key, change)) != null) {
            // Only a permitted handoff can wait for an attach. The durable is not registered while
            // a changed one replaces it, so that does not matter here.
            // A broker callback on the owning thread cannot wait for its own attach.
            if (!allowLinkStealing || !current.attaching || current.owner == change.owner) {
                throw new JMSException("Durable subscription change already in progress: " + key);
            }
            synchronized (current) {
                while (durableChanges.get(key) == current) {
                    current.wait();
                }
            }
        }
        return change;
    }

    private void endDurableChange(SubscriptionKey key, DurableChange change) {
        synchronized (change) {
            durableChanges.remove(key);
            change.notifyAll();
        }
    }

    private static final class DurableChange {
        private final Thread owner = Thread.currentThread();
        private final boolean attaching;

        private DurableChange(boolean attaching) {
            this.attaching = attaching;
        }
    }

    /**
     * Attaches the topics that the durable does not have yet. It was skipped on them before, or
     * the broker loaded them before the durable when it started.
     */
    private void addMissingTopics(ConnectionContext context, DurableTopicSubscription sub) throws Exception {
        List<Destination> matching = new ArrayList<>();
        destinationsLock.readLock().lock();
        try {
            for (Object dest : destinationMap.unsynchronizedGet(sub.getConsumerInfo().getDestination())) {
                matching.add((Destination) dest);
            }
        } finally {
            destinationsLock.readLock().unlock();
        }
        for (Destination dest : matching) {
            // A composite name has a topic of its own, which matches each of its parts.
            if (!dest.getActiveMQDestination().isComposite() && !sub.hasDurableDestination(dest.getActiveMQDestination())) {
                // Through the destination wrapper, so the current read ACL is applied. A conflict
                // skips the topic with a warning, and the next reattach tries it again. Refusing the
                // attach would also refuse the subscription that has the record.
                tryAddSubscription(context, dest, sub);
            }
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
    public void removeSubscription(ConnectionContext context, RemoveSubscriptionInfo info) throws Exception {
        // clientId from connection context
        final String clientId = context.getClientId();
        SubscriptionKey key = new SubscriptionKey(clientId, info.getSubscriptionName());
        DurableChange change = beginDurableChange(key, false, false);
        try {
            removeDurableSubscription(context, key);
        } finally {
            endDurableChange(key, change);
        }
    }

    private void removeDurableSubscription(ConnectionContext context, SubscriptionKey key) throws Exception {
        DurableTopicSubscription sub = durableSubscriptions.get(key);
        if (sub == null) {
            throw new InvalidDestinationException("No durable subscription exists for clientID: " +
                                                  key.getClientId() + " and subscriptionName: " +
                                                  key.getSubscriptionName());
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
        // Do not retry durables that the first pass already accepted or denied.
        Set<Subscription> checked = new HashSet<>();
        List<Subscription> rc = super.addSubscriptionsForDestination(context, dest, checked);
        checked.addAll(rc);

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

                if (checked.add(sub)) {
                    addDurableSubscriptionForDestination(context, dest, sub, rc);
                }
            }

            // Check remaining durable matches not resolved by the earlier passes.
            for (DurableTopicSubscription sub : durableSubscriptions.values()) {
                if (!checked.contains(sub) && sub.matches(dest.getActiveMQDestination())) {
                    addDurableSubscriptionForDestination(context, dest, sub, rc);
                }
            }
        }
        return rc;
    }

    private void addDurableSubscriptionForDestination(ConnectionContext context, Destination dest,
            DurableTopicSubscription sub, List<Subscription> added) throws Exception {
        // Newly registered durables have a subscriber context before activation.
        boolean live = sub.isActive() || sub.getOfflineTimestamp() == -1;
        if (tryAddSubscription(live ? sub.getContext() : context, dest, sub)) {
            added.add(sub);
        }
    }

    @Override
    void clearDestinations() {
        super.clearDestinations();
        topicLifecycleLocks.clear();
    }

    @Override
    void onDestinationAdded(ActiveMQDestination destination, Destination original) {
        topicLifecycleLocks.put(destination, original instanceof Topic topic ? topic.durableLifecycleLock : new Object());
    }

    @Override
    void onDestinationRemoved(ActiveMQDestination destination) {
        topicLifecycleLocks.remove(destination);
    }

    @Override
    public void removeDestination(ConnectionContext context, ActiveMQDestination destination, long timeout) throws Exception {
        Object lock;
        while ((lock = topicLifecycleLocks.get(destination)) != null) {
            // Wait before taking destinationsLock: durable attachment can wait for dispatch,
            // which may need the region lock to create another destination.
            synchronized (lock) {
                if (topicLifecycleLocks.get(destination) == lock) {
                    super.removeDestination(context, destination, timeout);
                    return;
                }
            }
        }
    }

    @Override
    void removeSubscriptionsForDestination(ConnectionContext context, Destination dest) throws Exception {
        super.removeSubscriptionsForDestination(context, dest);
        // The scan above goes by the subscriptions map. A durable that was restored from the store
        // is not in it until its client connects, and a reconnect takes the durable out and puts it
        // back under its new consumer id, so that scan can miss a durable that is in the map again
        // by now. Detach every durable that is still attached.
        for (DurableTopicSubscription sub : durableSubscriptions.values()) {
            if (sub.hasDurableDestination(dest.getActiveMQDestination())) {
                dest.removeSubscription(context, sub, 0L);
            }
        }
    }

    public ConsumerInfo createInactiveConsumerInfo(SubscriptionInfo info) {
        ConsumerInfo rc = new ConsumerInfo();
        rc.setSelector(info.getSelector());
        rc.setSubscriptionName(info.getSubscriptionName());
        rc.setDestination(info.getSubscribedDestination());
        rc.setConsumerId(createConsumerId());
        rc.setNoLocal(info.isNoLocal());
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
