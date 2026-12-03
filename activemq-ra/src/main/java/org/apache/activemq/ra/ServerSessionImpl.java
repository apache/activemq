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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageListener;
import jakarta.jms.MessageProducer;
import jakarta.jms.ServerSession;
import jakarta.jms.Session;
import jakarta.resource.spi.UnavailableException;
import jakarta.resource.spi.endpoint.MessageEndpoint;
import jakarta.resource.spi.work.Work;
import jakarta.resource.spi.work.WorkException;
import jakarta.resource.spi.work.WorkManager;

import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.ActiveMQSession.DeliveryListener;
import org.apache.activemq.TransactionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 
 */
public class ServerSessionImpl implements ServerSession, InboundContext, Work, DeliveryListener {

    public static final Method ON_MESSAGE_METHOD;
    private static int nextLogId;

    static {
        try {
            ON_MESSAGE_METHOD = MessageListener.class.getMethod("onMessage", new Class[] {
                Message.class
            });
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }


    private final Logger log = LoggerFactory.getLogger(ServerSessionImpl.class);

    private ActiveMQSession session;
    private WorkManager workManager;
    private MessageEndpoint endpoint;
    private MessageProducer messageProducer;
    private final ServerSessionPoolImpl pool;

    // Pool membership and changes to running are coordinated under the pool's sessionLock.
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * True if an error was detected that cause this session to be stale. When a
     * session is stale, it should not be used again for processing.
     */
    private boolean stale;
    /**
     * Does the TX commit need to be managed by the RA?
     */
    private final boolean useRAManagedTx;
    /**
     * The maximum number of messages to batch
     */
    private final int batchSize;
    /**
     * The current number of messages in the batch
     */
    private int currentBatchSize;

    public ServerSessionImpl(ServerSessionPoolImpl pool, ActiveMQSession session, WorkManager workManager, MessageEndpoint endpoint, boolean useRAManagedTx, int batchSize) throws JMSException {
        this.pool = pool;
        this.session = session;
        this.workManager = workManager;
        this.endpoint = endpoint;
        this.useRAManagedTx = useRAManagedTx;
        this.batchSize = batchSize;

        // Ideally we would do that in the start() method, such as we don't stack messages in the session while it's not
        // yet started.
        this.session.setMessageListener((MessageListener)endpoint);
        this.session.setDeliveryListener(this);
    }

    private static synchronized int getNextLogId() {
        return nextLogId++;
    }

    public Session getSession() throws JMSException {
        return session;
    }

    protected boolean isStale() {
        return stale || !session.isRunning();
    }

    boolean isClosed() {
        return session.isClosed();
    }

    protected boolean isRunning() {
        return running.get();
    }

    void setRunning(boolean running) {
        this.running.set(running);
    }

    boolean hasUnconsumedMessages() {
        return session.hasUncomsumedMessages();
    }

    public MessageProducer getMessageProducer() throws JMSException {
        if (messageProducer == null) {
            messageProducer = getSession().createProducer(null);
        }
        return messageProducer;
    }

    /**
     * @see jakarta.jms.ServerSession#start()
     */
    public void start() throws JMSException {

        if (!pool.startSession(this)) {
            log.debug("Start request ignored, already running.");
            return; // already running
        }

        scheduleWork(this, ActiveMQEndpointWorker.INITIAL_RETRY_DELAY);
    }

    private void scheduleWork(Work work, long retryDelay) throws JMSException {
        try {
            WorkSubmission.schedule(workManager, work, failure -> {
                try {
                    handleSchedulingFailure(failure, retryDelay);
                } catch (JMSException error) {
                    // Late rejection cannot be thrown back through the submission call.
                    session.getConnection().onAsyncException(error);
                }
            });
        } catch (WorkException | RejectedExecutionException failure) {
            handleSchedulingFailure(failure, retryDelay);
        }
    }

    private void handleSchedulingFailure(Exception failure, long retryDelay) throws JMSException {
        if (!pool.canRetry(this)) {
            return;
        }
        if (WorkSubmission.isRetryable(failure)) {
            try {
                // running also reserves the session while a retry is pending, so later
                // dispatches enqueue messages without submitting another worker.
                if (pool.retryWork(() -> retryWork(retryDelay), retryDelay)) {
                    if (retryDelay == ActiveMQEndpointWorker.MAX_RETRY_DELAY) {
                        log.warn("WorkManager is still rejecting delivery work for {}; retrying in {} ms", this, retryDelay, failure);
                    } else {
                        log.debug("WorkManager rejected session work; retrying in {} ms", retryDelay, failure);
                    }
                    return;
                }
            } catch (UnavailableException timerFailure) {
                failure.addSuppressed(timerFailure);
                log.error("Unable to retry rejected session work", failure);
            }
        }
        throw schedulingFailed(failure);
    }

    private JMSException schedulingFailed(Exception failure) {
        log.warn("Failed to schedule work for session {}, marking not running", this, failure);
        pool.workSchedulingFailed(this);
        return (JMSException) new JMSException("Start failed: " + failure).initCause(failure);
    }

    private void retryWork(long delay) {
        if (!pool.canRetry(this)) {
            return;
        }
        try {
            scheduleWork(new Work() {
                @Override
                public void run() {
                    // A submission already in flight cannot be recalled. Check again at
                    // execution so a closed or removed session cannot start delivery.
                    if (pool.canRetry(ServerSessionImpl.this)) {
                        ServerSessionImpl.this.run();
                    }
                }

                @Override
                public void release() {
                    ServerSessionImpl.this.release();
                }
            }, ActiveMQEndpointWorker.nextRetryDelay(delay));
        } catch (JMSException failure) {
            session.getConnection().onAsyncException(failure);
        }
    }

    /**
     * @see java.lang.Runnable#run()
     */
    public void run() {
        log.debug("{} Running", this);
        currentBatchSize = 0;
        while (true) {
            log.debug("{} run loop", this);
            try {
                InboundContextSupport.register(this);
                if (session.isClosed()) {
                    stale = true;
                } else if (session.isRunning() ) {
                    session.run();
                } else {
                    log.debug("JMS Session {} with unconsumed {} is no longer running (maybe due to loss of connection?), marking ServerSession as stale", session, session.getUnconsumedMessages().size());
                    stale = true;
                }
            } catch (Throwable e) {
                stale = true;
                if ( log.isDebugEnabled() ) {
                    log.debug("Endpoint {} failed to process message.", this, e);
                } else if ( log.isInfoEnabled() ) {
                    log.info("Endpoint {} failed to process message. Reason: {}", this, e.getMessage());
                }
            } finally {
                InboundContextSupport.unregister(this);
                log.debug("run loop end");
                // This endpoint may have gone stale due to error
                if (stale) {
                    log.debug("Session {} stale, removing from pool", this);
                    pool.removeFromPool(this);
                    break;
                }
                if (pool.returnToPoolIfIdle(this)) {
                    log.debug("Session {} has no unconsumed message, returning to pool", this);
                    break;
                } else {
                    log.debug("Session {} has more work to do b/c of unconsumed", this);
                }
            }
        }
        log.debug("{} Run finished", this);
    }

    /**
     * The ActiveMQSession's run method will call back to this method before
     * dispactching a message to the MessageListener.
     */
    public void beforeDelivery(ActiveMQSession session, Message msg) {
        if (currentBatchSize == 0) {
            try {
                endpoint.beforeDelivery(ON_MESSAGE_METHOD);
            } catch (Throwable e) {
                throw new RuntimeException("Endpoint before delivery notification failure", e);
            }
        }
    }

    /**
     * The ActiveMQSession's run method will call back to this method after
     * dispactching a message to the MessageListener.
     */
    public void afterDelivery(ActiveMQSession session, Message msg) {
        if (++currentBatchSize >= batchSize || !session.hasUncomsumedMessages()) {
            currentBatchSize = 0;
            try {
                endpoint.afterDelivery();
            } catch (Throwable e) {
                throw new RuntimeException("Endpoint after delivery notification failure: " + e, e);
            } finally {
                TransactionContext transactionContext = session.getTransactionContext();
                if (transactionContext != null && transactionContext.isInLocalTransaction()) {
                    if (!useRAManagedTx) {
                        // Sanitiy Check: If the local transaction has not been
                        // commited..
                        // Commit it now.
                        log.warn("Local transaction had not been commited. Commiting now.");
                    }
                    try {
                        session.commit();
                    } catch (JMSException e) {
                        log.info("Commit failed:", e);
                    }
                }
            }
        }
    }

    /**
     * @see javax.resource.spi.work.Work#release()
     */
    public void release() {
        log.debug("release called");
    }

    /**
     * @see java.lang.Object#toString()
     */
    @Override
    public String toString() {
        return "ServerSessionImpl:{" + session +"}";
    }

    public void close() {
        try {
            endpoint.release();
        } catch (Throwable e) {
            log.debug("Endpoint did not release properly: " + e.getMessage(), e);
        }
        try {
            session.close();
        } catch (Throwable e) {
            log.debug("Session did not close properly: " + e.getMessage(), e);
        }
    }

}
