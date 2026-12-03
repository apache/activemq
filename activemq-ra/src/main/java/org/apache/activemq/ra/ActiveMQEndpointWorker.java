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
package org.apache.activemq.ra;

import java.lang.reflect.Method;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;

import jakarta.jms.Connection;
import jakarta.jms.ConnectionConsumer;
import jakarta.jms.ExceptionListener;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageListener;
import jakarta.jms.Session;
import jakarta.jms.Topic;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import jakarta.resource.ResourceException;
import jakarta.resource.spi.BootstrapContext;
import jakarta.resource.spi.UnavailableException;
import jakarta.resource.spi.endpoint.MessageEndpointFactory;
import jakarta.resource.spi.work.Work;
import jakarta.resource.spi.work.WorkException;
import jakarta.resource.spi.work.WorkManager;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionConsumer;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *  $Date$
 */
public class ActiveMQEndpointWorker {

    public static final Method ON_MESSAGE_METHOD;
    private static final Logger LOG = LoggerFactory.getLogger(ActiveMQEndpointWorker.class);

    static final long INITIAL_RETRY_DELAY = 1000; // 1 second.
    static final long MAX_RETRY_DELAY = 1000 * 30; // 30 seconds.
    private static final ThreadLocal<Session> THREAD_LOCAL = new ThreadLocal<Session>();

    static {
        try {
            ON_MESSAGE_METHOD = MessageListener.class.getMethod("onMessage", new Class[] {
                Message.class
            });
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    protected final ActiveMQEndpointActivationKey endpointActivationKey;
    protected final MessageEndpointFactory endpointFactory;
    protected final WorkManager workManager;
    protected final boolean transacted;

    private final MessageResourceAdapter adapter;
    private final BootstrapContext bootstrapContext;
    private final ActiveMQDestination dest;
    private final Object connectionLock = new Object();
    private boolean connecting; // Guarded by connectionLock.
    private final Object shutdownMutex = new String("shutdownMutex");
    private final Object workRetryLock = new Object();
    private Timer workRetryTimer; // Guarded by workRetryLock.
    private ExecutorService workRetryExecutor; // Guarded by workRetryLock.
    
    private ActiveMQConnection connection;
    private ActiveMQConnectionConsumer consumer;
    private ServerSessionPoolImpl serverSessionPool;
    private volatile boolean running;

    protected ActiveMQEndpointWorker(final MessageResourceAdapter adapter, ActiveMQEndpointActivationKey key) throws ResourceException {
        this.adapter = adapter;
        this.endpointActivationKey = key;
        this.endpointFactory = endpointActivationKey.getMessageEndpointFactory();
        this.bootstrapContext = adapter.getBootstrapContext();
        this.workManager = bootstrapContext.getWorkManager();
        try {
            this.transacted = endpointFactory.isDeliveryTransacted(ON_MESSAGE_METHOD);
        } catch (NoSuchMethodException e) {
            throw new ResourceException("Endpoint does not implement the onMessage method.");
        }

        MessageActivationSpec activationSpec = endpointActivationKey.getActivationSpec();
        if (activationSpec.isUseJndi()) {
            try {
                InitialContext initialContext = new InitialContext();
                dest = (ActiveMQDestination) initialContext.lookup(activationSpec.getDestination());
            } catch (NamingException exc) {
                throw new ResourceException("JNDI lookup failed for " + activationSpec.getDestination());
            }
        } else if ("jakarta.jms.Queue".equals(activationSpec.getDestinationType())) {
            dest = new ActiveMQQueue(activationSpec.getDestination());
        } else if ("jakarta.jms.Topic".equals(activationSpec.getDestinationType())) {
            dest = new ActiveMQTopic(activationSpec.getDestination());
        } else {
            throw new ResourceException("Unknown destination type: " + activationSpec.getDestinationType());
        }
    }

    private Work createConnectWork(ServerSessionPoolImpl pool) {
        return new Work() {

            public void release() {
                //
            }

            public void run() {
                long currentReconnectDelay = INITIAL_RETRY_DELAY;
                MessageActivationSpec activationSpec = endpointActivationKey.getActivationSpec();
                if (LOG.isInfoEnabled()) {
                    LOG.info("Establishing connection to broker [" + adapter.getInfo().getServerUrl() + "]");
                }

                while (isConnecting(pool)) {
                    try {
                        ActiveMQConnection candidate = adapter.makeConnection(activationSpec);
                        if (!publishConnection(pool, candidate)) {
                            safeClose(candidate);
                            return;
                        }
                        candidate.setExceptionListener(new ExceptionListener() {
                            public void onException(JMSException error) {
                                synchronized (connectionLock) {
                                    if (!running || serverSessionPool != pool || connection != candidate || pool.isClosing()) {
                                        return;
                                    }
                                    LOG.error("Connection to broker failed: " + error.getMessage(), error);
                                    if (connecting) {
                                        LOG.info("Connection attempt already in progress, ignoring connection exception");
                                        return;
                                    }
                                    connecting = true;
                                }
                                disconnect(pool);
                                pool.closeSessions();
                                reconnect(pool, INITIAL_RETRY_DELAY);
                            }
                        });
                        candidate.start();

                        ActiveMQConnectionConsumer candidateConsumer;
                        if (activationSpec.isDurableSubscription()) {
                            candidateConsumer = (ActiveMQConnectionConsumer) candidate.createDurableConnectionConsumer(
                                    (Topic) dest,
                                    activationSpec.getSubscriptionName(),
                                    emptyToNull(activationSpec.getMessageSelector()),
                                    pool,
                                    candidate.getPrefetchPolicy().getDurableTopicPrefetch(),
                                    activationSpec.getNoLocalBooleanValue());
                        } else {
                            candidateConsumer = (ActiveMQConnectionConsumer) candidate.createConnectionConsumer(
                                    dest,
                                    emptyToNull(activationSpec.getMessageSelector()),
                                    pool,
                                    getPrefetch(activationSpec, candidate, dest),
                                    activationSpec.getNoLocalBooleanValue());
                        }

                        synchronized (connectionLock) {
                            if (isConnecting(pool)) {
                                consumer = candidateConsumer;
                                connecting = false;
                                LOG.info("Successfully established connection to broker [{}]", adapter.getInfo().getServerUrl());
                                if (candidateConsumer.getConsumerInfo().getCurrentPrefetchSize() == 0) {
                                    LOG.error("Endpoint " + activationSpec + " will not receive any messages due to broker 'zero prefetch' configuration for: " + dest);
                                }
                                return;
                            }
                        }
                        safeClose(candidateConsumer);
                        return;

                    } catch (JMSException error) {
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("Failed to connect: " + error.getMessage(), error);
                        }
                        disconnect(pool);
                        pause(error, currentReconnectDelay);
                        currentReconnectDelay = nextRetryDelay(currentReconnectDelay);
                    }
                }
            }

            private int getPrefetch(MessageActivationSpec activationSpec, ActiveMQConnection connection, ActiveMQDestination destination) {
                if (destination.isTopic()) {
                    return connection.getPrefetchPolicy().getTopicPrefetch();
                } else if (destination.isQueue()) {
                    return connection.getPrefetchPolicy().getQueuePrefetch();
                } else {
                    return activationSpec.getMaxMessagesPerSessionsIntValue() * activationSpec.getMaxSessionsIntValue();
                }
            }
            
            private void pause(JMSException error, long currentReconnectDelay) {
                if (currentReconnectDelay == MAX_RETRY_DELAY) {
                    LOG.error("Failed to connect to broker [" + adapter.getInfo().getServerUrl() + "]: " 
                            + error.getMessage(), error);
                    LOG.error("Endpoint will try to reconnect to the JMS broker in " + (MAX_RETRY_DELAY / 1000) + " seconds");
                }
                try {
                    synchronized ( shutdownMutex ) {
                        // Don't sleep if stop notified us before we reached the wait.
                        if (isConnecting(pool)) {
                            shutdownMutex.wait(currentReconnectDelay);
                        }
                    }
                } catch ( InterruptedException e ) {
                    Thread.interrupted();
                }
            }
        };
    }

    /**
     * @param c
     */
    public static void safeClose(Connection c) {
        try {
            if (c != null) {
                LOG.debug("Closing connection to broker");
                c.close();
            }
        } catch (JMSException e) {
            LOG.trace("failed to close c {}", c, e);
        }
    }

    /**
     * @param cc
     */
    public static void safeClose(ConnectionConsumer cc) {
        try {
            if (cc != null) {
                LOG.debug("Closing ConnectionConsumer");
                cc.close();
            }
        } catch (JMSException e) {
            LOG.trace("failed to close cc {}", cc, e);
        }
    }

    /**
     * 
     */
    public void start() throws ResourceException {
        ServerSessionPoolImpl pool;
        synchronized (shutdownMutex) {
            synchronized (connectionLock) {
                if (running) {
                    return;
                }
                LOG.info("Starting");
                pool = new ServerSessionPoolImpl(this, endpointActivationKey.getActivationSpec().getMaxSessionsIntValue());
                serverSessionPool = pool;
                connecting = true;
                running = true;
            }
        }
        try {
            connect(pool, INITIAL_RETRY_DELAY);
        } catch (ResourceException failure) {
            synchronized (connectionLock) {
                if (serverSessionPool == pool) {
                    running = false;
                }
            }
            throw failure;
        }
    }

    /**
     * 
     */
    public void stop() throws InterruptedException {
        synchronized (shutdownMutex) {
            ServerSessionPoolImpl pool;
            synchronized (connectionLock) {
                if (!running) {
                    return;
                }
                running = false;
                connecting = false;
                pool = serverSessionPool;
            }
            synchronized (workRetryLock) {
                if (workRetryTimer != null) {
                    workRetryTimer.cancel();
                    workRetryTimer = null;
                }
                if (workRetryExecutor != null) {
                    workRetryExecutor.shutdown();
                    workRetryExecutor = null;
                }
            }
            LOG.info("Stopping");
            // wake up pausing reconnect attempt
            shutdownMutex.notifyAll();
            try {
                pool.close();
            } catch (Throwable ignored) {
                LOG.debug("Unexpected error on server session pool close", ignored);
            }
            disconnect(pool);
        }
    }

    private void reconnect(ServerSessionPoolImpl pool, long retryDelay) {
        try {
            connect(pool, retryDelay);
        } catch (ResourceException failure) {
            LOG.error("Endpoint could not reconnect", failure);
        }
    }

    private boolean isConnecting(ServerSessionPoolImpl pool) {
        synchronized (connectionLock) {
            // A stopped worker can be restarted while a previous submission is still in flight.
            return running && connecting && serverSessionPool == pool;
        }
    }

    private boolean publishConnection(ServerSessionPoolImpl pool, ActiveMQConnection candidate) {
        synchronized (connectionLock) {
            if (!isConnecting(pool)) {
                return false;
            }
            connection = candidate;
            return true;
        }
    }

    private void connect(ServerSessionPoolImpl pool, long retryDelay) throws ResourceException {
        if (!isConnecting(pool)) {
            return;
        }

        // Some containers block in scheduleWork. Don't hold a lock needed by stop or disconnect.
        try {
            WorkSubmission.schedule(workManager, createConnectWork(pool), failure -> {
                try {
                    handleConnectFailure(pool, failure, retryDelay);
                } catch (ResourceException error) {
                    LOG.error("Endpoint connection work failed", error);
                }
            });
        } catch (WorkException | RejectedExecutionException failure) {
            handleConnectFailure(pool, failure, retryDelay);
        }
    }

    private void handleConnectFailure(ServerSessionPoolImpl pool, Exception failure, long retryDelay) throws ResourceException {
        synchronized (connectionLock) {
            if (!isConnecting(pool)) {
                return;
            }
            if (WorkSubmission.isRetryable(failure)) {
                // Keep connecting set during backoff so the exception listener cannot start a parallel reconnect.
                try {
                    if (scheduleWorkRetry(() -> reconnect(pool, nextRetryDelay(retryDelay)), retryDelay)) {
                        if (retryDelay == MAX_RETRY_DELAY) {
                            LOG.warn("WorkManager is still rejecting connection work for {}; retrying in {} ms", dest, retryDelay, failure);
                        } else {
                            LOG.debug("WorkManager rejected endpoint connection work; retrying in {} ms", retryDelay, failure);
                        }
                    }
                    return;
                } catch (UnavailableException timerFailure) {
                    connecting = false;
                    ResourceException error = new ResourceException("No timer available to retry rejected endpoint connection work", timerFailure);
                    error.addSuppressed(failure);
                    throw error;
                }
            }
            connecting = false;
            throw new ResourceException("WorkManager did not accept endpoint connection work", failure);
        }
    }

    static long nextRetryDelay(long delay) {
        return Math.min(delay * 2, MAX_RETRY_DELAY);
    }

    boolean scheduleWorkRetry(Runnable retry, long delay) throws UnavailableException {
        synchronized (workRetryLock) {
            if (!running) {
                return false;
            }
            if (workRetryTimer == null) {
                workRetryTimer = createWorkRetryTimer();
            }
            workRetryTimer.schedule(new TimerTask() {
                @Override
                public void run() {
                    submitWorkRetry(retry);
                }
            }, delay);
            return true;
        }
    }

    private void submitWorkRetry(Runnable retry) {
        synchronized (workRetryLock) {
            // A timer callback may already have been dequeued when stop cancels the timer.
            if (!running) {
                return;
            }
            if (workRetryExecutor == null) {
                workRetryExecutor = Executors.newCachedThreadPool(task -> {
                    Thread thread = new Thread(task, "ActiveMQ RA retry submission");
                    thread.setDaemon(true);
                    return thread;
                });
            }
            try {
                // At most one retry chain per reserved session, plus one for reconnect.
                // Some containers block scheduleWork; keep that off the shared timer.
                workRetryExecutor.execute(retry);
                return;
            } catch (SecurityException restricted) {
                LOG.debug("Cannot create a retry submission thread; using the timer thread", restricted);
            }
        }
        // Containers that prohibit adapter-owned threads can still use their managed timer.
        retry.run();
    }

    private Timer createWorkRetryTimer() throws UnavailableException {
        try {
            Timer timer = bootstrapContext.createTimer();
            if (timer != null) {
                return timer;
            }
        } catch (UnavailableException | UnsupportedOperationException failure) {
            LOG.debug("Container work retry timer unavailable", failure);
        }

        // The daemon only resubmits work; the WorkManager still runs delivery and connection work.
        try {
            return new Timer("ActiveMQ RA work retry", true);
        } catch (SecurityException failure) {
            throw new UnavailableException("Container timer unavailable and adapter cannot create a retry timer", failure);
        }
    }

    private void disconnect(ServerSessionPoolImpl pool) {
        ActiveMQConnectionConsumer oldConsumer;
        ActiveMQConnection oldConnection;
        synchronized (connectionLock) {
            if (serverSessionPool != pool) {
                return;
            }
            oldConsumer = consumer;
            oldConnection = connection;
            consumer = null;
            connection = null;
        }
        safeClose(oldConsumer);
        safeClose(oldConnection);
    }

    protected void registerThreadSession(Session session) {
        THREAD_LOCAL.set(session);
    }

    protected void unregisterThreadSession(Session session) {
        THREAD_LOCAL.set(null);
    }

    // for testing
    public void setConnection(ActiveMQConnection activeMQConnection) {
        synchronized (connectionLock) {
            this.connection = activeMQConnection;
        }
    }

    protected ActiveMQConnection getConnection() {
        synchronized (connectionLock) {
            return connection;
        }
    }

    private String emptyToNull(String value) {
        if (value == null || value.length() == 0) {
            return null;
        }
        return value;
    }

}
