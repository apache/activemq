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

import java.io.IOException;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.activemq.broker.region.MessageReference;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.TransactionId;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.filter.MessageEvaluationContext;
import org.apache.activemq.filter.NonCachedMessageEvaluationContext;
import org.apache.activemq.security.MessageAuthorizationPolicy;
import org.apache.activemq.security.SecurityContext;
import org.apache.activemq.state.ConnectionState;
import org.apache.activemq.transaction.Transaction;
import org.apache.activemq.util.IdGenerator;

/**
 * Used to hold context information needed to process requests sent to a broker.
 *
 *
 */
public class ConnectionContext {

    // The numbers below the int range are for transactions of the broker. Clients count up, and
    // one that counts in an int, as the .NET client does, gets to all the numbers in that range.
    // One sequence for all contexts, because more than one can belong to a connection.
    private static final AtomicLong INTERNAL_TRANSACTION_SEQUENCE = newInternalTransactionSequence();
    // For transactions that the broker begins without a connection.
    private static final ConnectionId BROKER_CONNECTION_ID = new ConnectionId(new IdGenerator("broker-tx").generateId());

    /**
     * The sequence starts at another place in every JVM. A client keeps its connection id when the
     * broker restarts, and an id that is used again could meet what an earlier transaction with
     * the same id left in the journal of a store.
     */
    static AtomicLong newInternalTransactionSequence() {
        return new AtomicLong(ThreadLocalRandom.current().nextLong(Long.MIN_VALUE / 2, Integer.MIN_VALUE));
    }

    private Connection connection;
    private Connector connector;
    private Broker broker;
    private boolean inRecoveryMode;
    private boolean internalTransaction;
    private Transaction transaction;
    private ConcurrentMap<TransactionId, Transaction> transactions;
    private SecurityContext securityContext;
    private ConnectionId connectionId;
    private String clientId;
    private String userName;
    private boolean reconnect;
    private WireFormatInfo wireFormatInfo;
    private Object longTermStoreContext;
    private boolean producerFlowControl = true;
    private MessageAuthorizationPolicy messageAuthorizationPolicy;
    private boolean networkConnection;
    private boolean faultTolerant;
    private final AtomicBoolean stopping;
    private final MessageEvaluationContext messageEvaluationContext;
    private boolean dontSendReponse;
    private boolean clientMaster = true;
    private ConnectionState connectionState;
    private XATransactionId xid;
    private final AtomicBoolean xaOwnerMismatchWarned = new AtomicBoolean();

    public ConnectionContext() {
        this(new NonCachedMessageEvaluationContext());
    }

    public ConnectionContext(MessageEvaluationContext messageEvaluationContext) {
        this(messageEvaluationContext, new AtomicBoolean());
    }

    private ConnectionContext(MessageEvaluationContext messageEvaluationContext, AtomicBoolean stopping) {
        this.messageEvaluationContext = messageEvaluationContext;
        this.stopping = stopping;
    }

    public ConnectionContext(ConnectionInfo info) {
        this();
        setClientId(info.getClientId());
        setUserName(info.getUserName());
        setConnectionId(info.getConnectionId());
    }

    /**
     * Used by the TransactionBroker to warn once per connection about requests for another
     * user's XA transaction.
     *
     * @return true the first time it is called
     */
    boolean markXaOwnerMismatchWarned() {
        return xaOwnerMismatchWarned.compareAndSet(false, true);
    }

    public ConnectionContext copy() {
        return copy(this.messageEvaluationContext);
    }

    /**
     * Copies this connection context using the supplied message evaluation context.
     * A separate evaluation context allows the copy to evaluate messages independently.
     *
     * @param messageEvaluationContext the evaluation context to use in the copy
     * @return a copy with the supplied message evaluation context
     */
    public ConnectionContext copy(MessageEvaluationContext messageEvaluationContext) {
        // The flag is shared, so that work with a copy notices when the connection stops.
        ConnectionContext rc = new ConnectionContext(messageEvaluationContext, this.stopping);
        rc.connection = this.connection;
        rc.connector = this.connector;
        rc.broker = this.broker;
        rc.inRecoveryMode = this.inRecoveryMode;
        rc.internalTransaction = this.internalTransaction;
        rc.transaction = this.transaction;
        rc.transactions = this.transactions;
        rc.securityContext = this.securityContext;
        rc.connectionId = this.connectionId;
        rc.clientId = this.clientId;
        rc.userName = this.userName;
        rc.reconnect = this.reconnect;
        rc.wireFormatInfo = this.wireFormatInfo;
        rc.longTermStoreContext = this.longTermStoreContext;
        rc.producerFlowControl = this.producerFlowControl;
        rc.messageAuthorizationPolicy = this.messageAuthorizationPolicy;
        rc.networkConnection = this.networkConnection;
        rc.faultTolerant = this.faultTolerant;
        rc.dontSendReponse = this.dontSendReponse;
        rc.clientMaster = this.clientMaster;
        return rc;
    }


    public SecurityContext getSecurityContext() {
        return securityContext;
    }

    public void setSecurityContext(SecurityContext subject) {
        this.securityContext = subject;
        if (subject != null) {
            setUserName(subject.getUserName());
        } else {
            setUserName(null);
        }
    }

    /**
     * @return the broker being used.
     */
    public Broker getBroker() {
        return broker;
    }

    /**
     * @param broker being used
     */
    public void setBroker(Broker broker) {
        this.broker = broker;
    }

    /**
     * @return the connection being used
     */
    public Connection getConnection() {
        return connection;
    }

    /**
     * @param connection being used
     */
    public void setConnection(Connection connection) {
        this.connection = connection;
    }

    /**
     * @return the transaction being used.
     */
    public Transaction getTransaction() {
        return transaction;
    }

    /**
     * @param transaction being used.
     */
    public void setTransaction(Transaction transaction) {
        this.transaction = transaction;
    }

    /**
     * @return the connector being used.
     */
    public Connector getConnector() {
        return connector;
    }

    /**
     * @param connector being used.
     */
    public void setConnector(Connector connector) {
        this.connector = connector;
    }

    public MessageAuthorizationPolicy getMessageAuthorizationPolicy() {
        return messageAuthorizationPolicy;
    }

    /**
     * Sets the policy used to decide if the current connection is authorized to
     * consume a given message
     */
    public void setMessageAuthorizationPolicy(MessageAuthorizationPolicy messageAuthorizationPolicy) {
        this.messageAuthorizationPolicy = messageAuthorizationPolicy;
    }

    /**
     * @return true if in recovery mode.
     */
    public boolean isInRecoveryMode() {
        return inRecoveryMode;
    }

    public void setInRecoveryMode(boolean inRecoveryMode) {
        this.inRecoveryMode = inRecoveryMode;
    }

    /**
     * @return true if transactions begun with this context are started by the
     * broker for its own work rather than by a client.
     */
    public boolean isInternalTransaction() {
        return internalTransaction;
    }

    /**
     * Marks transactions begun with this context as started by the broker for its
     * own work, such as a virtual topic fan-out, rather than by a client. They are
     * counted as open transactions but are not refused by the open transaction
     * limits. Set it on a copy of a shared context so that client transactions
     * begun on the original context are not affected.
     */
    public void setInternalTransaction(boolean internalTransaction) {
        this.internalTransaction = internalTransaction;
    }

    /**
     * Creates the id for a local transaction that the broker or a plugin begins by itself. The
     * number is below the int range. The transport connection refuses such an id in every command
     * of a client, also when the connection id is the client's own, so only the broker uses the
     * transaction. An id that a plugin makes up itself can be the same as the id of a client.
     *
     * @return an id with the connection id of this context, or with one of the broker if the
     *         context does not belong to a connection, for example when the broker sends a
     *         scheduled message
     */
    public LocalTransactionId nextInternalTransactionId() {
        return new LocalTransactionId(connectionId != null ? connectionId : BROKER_CONNECTION_ID,
                INTERNAL_TRANSACTION_SEQUENCE.decrementAndGet());
    }

    /**
     * @return true if the id has a number that is reserved for transactions of the broker
     */
    static boolean isInternalTransactionId(LocalTransactionId transactionId) {
        return transactionId.getValue() < Integer.MIN_VALUE;
    }

    public ConcurrentMap<TransactionId, Transaction> getTransactions() {
        return transactions;
    }

    public void setTransactions(ConcurrentMap<TransactionId, Transaction> transactions) {
        this.transactions = transactions;
    }

    public boolean isInTransaction() {
        return transaction != null;
    }

    public String getClientId() {
        return clientId;
    }

    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    public boolean isReconnect() {
        return reconnect;
    }

    public void setReconnect(boolean reconnect) {
        this.reconnect = reconnect;
    }

    public WireFormatInfo getWireFormatInfo() {
        return wireFormatInfo;
    }

    public void setWireFormatInfo(WireFormatInfo wireFormatInfo) {
        this.wireFormatInfo = wireFormatInfo;
    }

    public ConnectionId getConnectionId() {
        return connectionId;
    }

    public void setConnectionId(ConnectionId connectionId) {
        this.connectionId = connectionId;
    }

    public String getUserName() {
        return userName;
    }

    protected void setUserName(String userName) {
        this.userName = userName;
    }

    public MessageEvaluationContext getMessageEvaluationContext() {
        return messageEvaluationContext;
    }

    public Object getLongTermStoreContext() {
        return longTermStoreContext;
    }

    public void setLongTermStoreContext(Object longTermStoreContext) {
        this.longTermStoreContext = longTermStoreContext;
    }

    public boolean isProducerFlowControl() {
        return producerFlowControl;
    }

    public void setProducerFlowControl(boolean disableProducerFlowControl) {
        this.producerFlowControl = disableProducerFlowControl;
    }

    public boolean isAllowedToConsume(MessageReference n) throws IOException {
        if (messageAuthorizationPolicy != null) {
            return messageAuthorizationPolicy.isAllowedToConsume(this, n.getMessage());
        }
        return true;
    }

    public synchronized boolean isNetworkConnection() {
        return networkConnection;
    }

    public synchronized void setNetworkConnection(boolean networkConnection) {
        this.networkConnection = networkConnection;
    }

    public AtomicBoolean getStopping() {
        return stopping;
    }

    public void setDontSendReponse(boolean b) {
        this.dontSendReponse = b;
    }

    public boolean isDontSendReponse() {
        return dontSendReponse;
    }

    /**
     * @return the clientMaster
     */
    public boolean isClientMaster() {
        return this.clientMaster;
    }

    /**
     * @param clientMaster the clientMaster to set
     */
    public void setClientMaster(boolean clientMaster) {
        this.clientMaster = clientMaster;
    }

    public boolean isFaultTolerant() {
        return faultTolerant;
    }

    public void setFaultTolerant(boolean faultTolerant) {
        this.faultTolerant = faultTolerant;
    }

    public void setConnectionState(ConnectionState connectionState) {
        this.connectionState = connectionState;
    }

    public ConnectionState getConnectionState() {
        return this.connectionState;
    }

    public void setXid(XATransactionId id) {
        this.xid = id;
    }

    public XATransactionId getXid() {
        return xid;
    }

    public boolean isAllowLinkStealing(){
       return connector != null && connector.isAllowLinkStealing();
    }
}
