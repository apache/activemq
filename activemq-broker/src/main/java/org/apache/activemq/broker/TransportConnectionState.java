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
package org.apache.activemq.broker;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.TransactionId;
import org.apache.activemq.state.TransactionState;

/**
 * 
 */

public class TransportConnectionState extends org.apache.activemq.state.ConnectionState {

    private ConnectionContext context;
    private final TransportConnection connection;
    // Captured before publication in the broker map; removal can clear the context's security context.
    private String takeoverIdentity;
    private boolean takeoverSecurityContext;
    private AtomicInteger referenceCounter = new AtomicInteger();

    /**
     * The most begins refused by an open transaction limit that a connection
     * remembers. A client that keeps beginning transactions without finishing
     * them must not grow the record without bound; for older refusals the
     * client is told the transaction has not been started.
     */
    static final int MAX_REFUSED_TRANSACTIONS = 100;

    /** Outcome of {@link #addTransactionStateWithinLimit(TransactionId, int)}. */
    public enum TransactionStateAdd {
        ADDED,
        /** The transaction is already open, for example a replayed BEGIN. */
        ALREADY_OPEN,
        LIMIT_REACHED
    }

    // Makes the per-connection limit check and the add one step. Commands for one
    // connection can run at the same time on some transports (the HTTP tunnel runs
    // each request on its own thread). Removals do not take it: they only lower
    // the count, so they cannot let a begin past the limit.
    private final Object transactionLimitLock = new Object();
    // Open local transactions, kept beside the transaction states because XA
    // states share that map but are not limited per connection.
    private final AtomicInteger openLocalTransactions = new AtomicInteger();

    // Begins refused by an open transaction limit, with the reason, so that later
    // commands in the transaction report the refusal. The JMS client sends BEGIN
    // one way and only learns of the refusal from its exception listener.
    private final Map<TransactionId, String> refusedTransactions = new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<TransactionId, String> eldest) {
            return size() > MAX_REFUSED_TRANSACTIONS;
        }
    };

    public TransportConnectionState(ConnectionInfo info, TransportConnection transportConnection) {
        super(info);
        connection = transportConnection;
    }

    public ConnectionContext getContext() {
        return context;
    }

    public TransportConnection getConnection() {
        return connection;
    }

    public void setContext(ConnectionContext context) {
        this.context = context;
    }

    String getTakeoverIdentity() {
        return takeoverIdentity;
    }

    boolean hasTakeoverSecurityContext() {
        return takeoverSecurityContext;
    }

    void setTakeoverIdentity(String identity, boolean hasSecurityContext) {
        takeoverIdentity = identity;
        takeoverSecurityContext = hasSecurityContext;
    }

    public int incrementReference() {
        return referenceCounter.incrementAndGet();
    }

    public int decrementReference() {
        return referenceCounter.decrementAndGet();
    }

	public AtomicInteger getReferenceCounter() {
		return referenceCounter;
	}

	public void setReferenceCounter(AtomicInteger referenceCounter) {
		this.referenceCounter = referenceCounter;
	}

    /**
     * Adds the state of a transaction being begun. A local transaction is refused
     * if the connection already holds {@code localLimit} open local transactions;
     * XA transactions are not limited per connection.
     *
     * @param localLimit the per-connection limit on local transactions, or
     *        {@link BrokerService#OPEN_TRANSACTION_LIMIT_DISABLED}
     */
    public TransactionStateAdd addTransactionStateWithinLimit(TransactionId transactionId, int localLimit) {
        boolean local = !transactionId.isXATransaction();
        synchronized (transactionLimitLock) {
            if (getTransactionState(transactionId) != null) {
                return TransactionStateAdd.ALREADY_OPEN;
            }
            if (local && localLimit != BrokerService.OPEN_TRANSACTION_LIMIT_DISABLED
                    && openLocalTransactions.get() >= localLimit) {
                return TransactionStateAdd.LIMIT_REACHED;
            }
            addTransactionState(transactionId);
            if (local) {
                openLocalTransactions.incrementAndGet();
            }
            return TransactionStateAdd.ADDED;
        }
    }

    @Override
    public TransactionState removeTransactionState(TransactionId transactionId) {
        TransactionState removed = super.removeTransactionState(transactionId);
        // The map hands back a removed state once, so each local transaction is
        // released once.
        if (removed != null && !transactionId.isXATransaction()) {
            openLocalTransactions.decrementAndGet();
        }
        return removed;
    }

    @Override
    public void reset(ConnectionInfo info) {
        synchronized (transactionLimitLock) {
            super.reset(info);
            openLocalTransactions.set(0);
        }
    }

    /**
     * @return the number of open local transactions, the count the per-connection
     * limit applies to
     */
    public int getOpenLocalTransactionCount() {
        return openLocalTransactions.get();
    }

    /**
     * Records that the begin of a transaction was refused by an open transaction limit.
     */
    public void addRefusedTransaction(TransactionId transactionId, String reason) {
        synchronized (refusedTransactions) {
            refusedTransactions.put(transactionId, reason);
        }
    }

    /**
     * @return why the begin of the transaction was refused, or null if it was not
     */
    public String getRefusedTransaction(TransactionId transactionId) {
        synchronized (refusedTransactions) {
            return refusedTransactions.get(transactionId);
        }
    }

    /**
     * Forgets a refused begin.
     *
     * @return why the begin of the transaction was refused, or null if it was not
     */
    public String removeRefusedTransaction(TransactionId transactionId) {
        synchronized (refusedTransactions) {
            return refusedTransactions.remove(transactionId);
        }
    }
}
