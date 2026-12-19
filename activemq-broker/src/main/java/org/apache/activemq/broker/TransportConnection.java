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

import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;

import org.apache.activemq.advisory.AdvisorySupport;
import org.apache.activemq.broker.region.BaseDestination;
import org.apache.activemq.broker.region.ConnectionStatistics;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.BrokerInfo;
import org.apache.activemq.command.BrokerSubscriptionInfo;
import org.apache.activemq.command.Command;
import org.apache.activemq.command.CommandTypes;
import org.apache.activemq.command.ConnectionControl;
import org.apache.activemq.command.ConnectionError;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerControl;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.ControlCommand;
import org.apache.activemq.command.DataArrayResponse;
import org.apache.activemq.command.DestinationInfo;
import org.apache.activemq.command.ExceptionResponse;
import org.apache.activemq.command.FlushCommand;
import org.apache.activemq.command.IntegerResponse;
import org.apache.activemq.command.KeepAliveInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.MessageDispatch;
import org.apache.activemq.command.MessageDispatchNotification;
import org.apache.activemq.command.MessagePull;
import org.apache.activemq.command.ProducerAck;
import org.apache.activemq.command.ProducerId;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.RemoveInfo;
import org.apache.activemq.command.RemoveSubscriptionInfo;
import org.apache.activemq.command.Response;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.ShutdownInfo;
import org.apache.activemq.command.TransactionId;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.network.DemandForwardingBridge;
import org.apache.activemq.network.MBeanNetworkListener;
import org.apache.activemq.network.NetworkBridgeConfiguration;
import org.apache.activemq.network.NetworkBridgeFactory;
import org.apache.activemq.network.NetworkConnector;
import org.apache.activemq.security.MessageAuthorizationPolicy;
import org.apache.activemq.security.SecurityContext;
import org.apache.activemq.state.CommandVisitor;
import org.apache.activemq.state.ConnectionState;
import org.apache.activemq.state.ConsumerState;
import org.apache.activemq.state.ProducerState;
import org.apache.activemq.state.SessionState;
import org.apache.activemq.state.TransactionState;
import org.apache.activemq.thread.Task;
import org.apache.activemq.thread.TaskRunner;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.transaction.Transaction;
import org.apache.activemq.transport.DefaultTransportListener;
import org.apache.activemq.transport.ResponseCorrelator;
import org.apache.activemq.transport.TransmitCallback;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportDisposedIOException;
import org.apache.activemq.transport.tcp.SslTransport;
import org.apache.activemq.util.ExceptionUtils;
import org.apache.activemq.ActiveMQMessageFormatException;
import org.apache.activemq.util.IntrospectionSupport;
import org.apache.activemq.util.MarshallingSupport;
import org.apache.activemq.util.NetworkBridgeUtils;
import org.apache.activemq.util.XASupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.slf4j.event.Level;


public class TransportConnection implements Connection, Task, CommandVisitor {
    private static final Logger LOG = LoggerFactory.getLogger(TransportConnection.class);
    private static final Logger TRANSPORTLOG = LoggerFactory.getLogger(TransportConnection.class.getName() + ".Transport");
    private static final Logger SERVICELOG = LoggerFactory.getLogger(TransportConnection.class.getName() + ".Service");
    private static final String INVALID_CONNECTION_ID = "Invalid connection id.";
    private static final String INVALID_TRANSACTION_ID = "Invalid transaction id.";
    // Control characters and the Unicode line and paragraph separators.
    private static final Pattern LOG_CONTROL_CHARACTERS = Pattern.compile("[\\p{Cc}\\p{Zl}\\p{Zp}]");
    // A whole pair is one character for the pattern, so this matches only a half without the other.
    private static final Pattern HALF_SURROGATE_PAIR = Pattern.compile("\\p{Cs}");
    private static final int MAX_LOGGED_CLIENT_TEXT = 128;
    // Keeps track of the broker and connector that created this connection.
    protected final Broker broker;
    protected final BrokerService brokerService;
    protected final TransportConnector connector;
    // Keeps track of the state of the connections.
    // protected final ConcurrentHashMap localConnectionStates=new
    // ConcurrentHashMap();
    protected final Map<ConnectionId, ConnectionState> brokerConnectionStates;
    // The broker and wireformat info that was exchanged.
    protected BrokerInfo brokerInfo;
    protected final List<Command> dispatchQueue = new LinkedList<>();
    protected TaskRunner taskRunner;
    protected final AtomicReference<Throwable> transportException = new AtomicReference<>();
    protected AtomicBoolean dispatchStopped = new AtomicBoolean(false);
    private final Transport transport;
    private MessageAuthorizationPolicy messageAuthorizationPolicy;
    private WireFormatInfo wireFormatInfo;
    // Cached connector URI for the MDC tag; connector.getUri() is stable once started.
    private String connectorUriString = "unset";
    // Used to do async dispatch.. this should perhaps be pushed down into the
    // transport layer..
    private boolean inServiceException;
    // Set once a begin on this connection is refused by an open transaction limit;
    // until then commands skip the refused transaction lookup.
    private volatile boolean beginRefused;
    private final AtomicBoolean invalidTransactionIdWarned = new AtomicBoolean();
    private final AtomicBoolean invalidConnectionIdWarned = new AtomicBoolean();
    private final ConnectionStatistics statistics = new ConnectionStatistics();
    private boolean manageable;
    private boolean slow;
    private boolean markedCandidate;
    private boolean blockedCandidate;
    private boolean blocked;
    private boolean connected;
    // Set once the connect is refused because its connection id is in use. A later connect can
    // be accepted, so the commands that follow are not answered with errors until this
    // connection is closed. A failover client then sends them again when it reconnects.
    private volatile boolean connectionIdInUse;
    private boolean active;

    // state management around pending stop
    private static final int NEW           = 0;
    private static final int STARTING      = 1;
    private static final int STARTED       = 2;
    private static final int PENDING_STOP  = 3;
    private final AtomicInteger status = new AtomicInteger(NEW);

    private long timeStamp;
    // Set once the cleanup has a thread. A stop that finds none leaves the connection as it was.
    private final AtomicBoolean stopping = new AtomicBoolean(false);
    // Released when the cleanup has run, and not when a stop finds no thread to run on.
    private final CountDownLatch stopped = new CountDownLatch(1);
    // Released when a stop ends, with or without the cleanup. A stop that finds no thread
    // leaves the connection open, and puts a new latch here for the stop that tries again.
    // The lock keeps the latch and stopAsked in step.
    private CountDownLatch stopAttempt = new CountDownLatch(1);
    private boolean stopAsked;
    private final Object stopAttemptLock = new Object();
    private final AtomicBoolean asyncException = new AtomicBoolean(false);
    private final Map<ProducerId, ProducerBrokerExchange> producerExchanges = new HashMap<>();
    private final Map<ConsumerId, ConsumerBrokerExchange> consumerExchanges = new HashMap<>();
    private final CountDownLatch dispatchStoppedLatch = new CountDownLatch(1);
    private ConnectionContext context;
    private boolean networkConnection;
    private boolean faultTolerantConnection;
    private final AtomicInteger protocolVersion = new AtomicInteger(CommandTypes.PROTOCOL_VERSION);
    private DemandForwardingBridge duplexBridge;
    private final TaskRunnerFactory taskRunnerFactory;
    private final TaskRunnerFactory stopTaskRunnerFactory;
    private TransportConnectionStateRegister connectionStateRegister = new SingleTransportConnectionStateRegister();
    // The connects of this transport that the broker has not answered yet. Guarded by this.
    private final Set<ConnectionId> connecting = new HashSet<>();
    private final ReentrantReadWriteLock serviceLock = new ReentrantReadWriteLock();
    private String duplexNetworkConnectorId;
    private final long connectedTimestamp;

    /**
     * @param taskRunnerFactory - can be null if you want direct dispatch to the transport
     *                          else commands are sent async.
     * @param stopTaskRunnerFactory - can <b>not</b> be null, used for stopping this connection.
     */
    public TransportConnection(TransportConnector connector, final Transport transport, Broker broker,
                               TaskRunnerFactory taskRunnerFactory, TaskRunnerFactory stopTaskRunnerFactory) {
        this.connector = connector;
        this.broker = broker;
        this.brokerService = broker.getBrokerService();

        RegionBroker rb = (RegionBroker) broker.getAdaptor(RegionBroker.class);
        brokerConnectionStates = rb.getConnectionStates();
        if (connector != null) {
            this.statistics.setParent(connector.getStatistics());
            this.messageAuthorizationPolicy = connector.getMessageAuthorizationPolicy();
        }
        this.taskRunnerFactory = taskRunnerFactory;
        this.stopTaskRunnerFactory = stopTaskRunnerFactory;
        this.transport = transport;
        if( this.transport instanceof BrokerServiceAware ) {
            ((BrokerServiceAware)this.transport).setBrokerService(brokerService);
        }
        this.transport.setTransportListener(new DefaultTransportListener() {
            @Override
            public void onCommand(Object o) {
                serviceLock.readLock().lock();
                try {
                    if (!(o instanceof Command)) {
                        throw new RuntimeException("Protocol violation - Command corrupted: " + o.toString());
                    }
                    Command command = (Command) o;
                    if (!brokerService.isStopping()) {
                        Response response = service(command);
                        if (response != null && !brokerService.isStopping()) {
                            dispatchSync(response);
                        }
                    } else {
                        throw new BrokerStoppedException("Broker " + brokerService + " is being stopped");
                    }
                } finally {
                    serviceLock.readLock().unlock();
                }
            }

            @Override
            public void onException(IOException exception) {
                serviceLock.readLock().lock();
                try {
                    serviceTransportException(exception);
                } finally {
                    serviceLock.readLock().unlock();
                }
            }
        });
        connected = true;
        connectedTimestamp = System.currentTimeMillis();
    }

    /**
     * Returns the number of messages to be dispatched to this connection
     *
     * @return size of dispatch queue
     */
    @Override
    public int getDispatchQueueSize() {
        synchronized (dispatchQueue) {
            return dispatchQueue.size();
        }
    }

    public void serviceTransportException(IOException e) {
        if (!stopping.get() && status.get() != PENDING_STOP) {
            transportException.set(e);
            if (TRANSPORTLOG.isDebugEnabled()) {
                TRANSPORTLOG.debug("{} failed: {}", this, e.getMessage(), e);
            } else if (TRANSPORTLOG.isWarnEnabled() && !suppressed(e)) {
                if (connector.isDisplayStackTrace()) {
                    TRANSPORTLOG.warn("{} failed", this, e);
                } else {
                    TRANSPORTLOG.warn("{} failed: {}", this, e.getMessage());
                }
            }
            stopAsync(e);
        }
    }

    private boolean suppressed(IOException e) {
        return (!connector.isWarnOnRemoteClose()) && ((e instanceof SocketException && e.getMessage().indexOf("reset") != -1) || e instanceof EOFException);
    }

    /**
     * Calls the serviceException method in an async thread. Since handling a
     * service exception closes a socket, we should not tie up broker threads
     * since client sockets may hang or cause deadlocks.
     */
    @Override
    public void serviceExceptionAsync(final IOException e) {
        if (asyncException.compareAndSet(false, true)) {
            new Thread("Async Exception Handler") {
                @Override
                public void run() {
                    serviceException(e);
                }
            }.start();
        }
    }

    /**
     * Closes a clients connection due to a detected error. Errors are ignored
     * if: the client is closing or broker is closing. Otherwise, the connection
     * error transmitted to the client before stopping it's transport.
     */
    @Override
    public void serviceException(Throwable e) {
        // are we a transport exception such as not being able to dispatch
        // synchronously to a transport
        if (e instanceof IOException) {
            serviceTransportException((IOException) e);
        } else if (e.getClass() == BrokerStoppedException.class) {
            // Handle the case where the broker is stopped
            // But the client is still connected.
            if (!stopping.get()) {
                SERVICELOG.debug("Broker has been stopped.  Notifying client and closing his connection.");
                ConnectionError ce = new ConnectionError();
                ce.setException(e);
                dispatchSync(ce);
                // Record the error that caused the transport to stop
                transportException.set(e);
                // Wait a little bit to try to get the output buffer to flush
                // the exception notification to the client.
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                // Worst case is we just kill the connection before the
                // notification gets to him.
                stopAsync();
            }
        } else if (!stopping.get() && !inServiceException) {
            inServiceException = true;
            try {
                if (BrokerService.isOpenTransactionLimitExceeded(e) || isInvalidTransactionId(e) || isInvalidConnectionId(e)) {
                    // Counted or already warned of by the broker; a client can repeat a refused
                    // command at will, so do not warn on every attempt.
                    SERVICELOG.debug("Async error occurred: {}", e.getMessage());
                } else if (SERVICELOG.isDebugEnabled()) {
                    SERVICELOG.debug("Async error occurred: {}", e.getMessage(), e);
                } else {
                    SERVICELOG.warn("Async error occurred: {}", e.getMessage());
                }
                ConnectionError ce = new ConnectionError();
                ce.setException(e);
                if (status.get() == PENDING_STOP) {
                    dispatchSync(ce);
                } else {
                    dispatchAsync(ce);
                }
            } finally {
                inServiceException = false;
            }
        }
    }

    @Override
    public Response service(Command command) {
        // MDC entries are copy-on-write maps in log4j2 — a put per command is a
        // full thread-context map copy per message. Put only when this thread's
        // tag actually changes and leave it sticky between commands (same
        // lifecycle-scoped pattern as the activemq.broker MDC entry), so the
        // steady-state per-command cost is a single allocation-free MDC.get.
        if (!connectorUriString.equals(MDC.get("activemq.connector"))) {
            MDC.put("activemq.connector", connectorUriString);
        }
        if (connectionIdInUse) {
            return null;
        }
        Response response = null;
        boolean responseRequired = command.isResponseRequired();
        int commandId = command.getCommandId();
        try {
            if (status.get() != PENDING_STOP) {
                response = command.visit(this);
            } else {
                response = new ExceptionResponse(transportException.get());
            }
        } catch (Throwable e) {
            if (SERVICELOG.isDebugEnabled() && e.getClass() != BrokerStoppedException.class) {
                SERVICELOG.debug("Error occurred while processing {} command: {}, exception: {}",
                        (responseRequired ? "sync" : "async"),
                        command,
                        e.getMessage(),
                        e);
            }

            if (e instanceof SuppressReplyException || (e.getCause() instanceof SuppressReplyException)) {
                LOG.info("Suppressing reply to: {} on: {}, cause: {}", command, e, e.getCause());
                responseRequired = false;
            }

            if (responseRequired) {
                if (e instanceof SecurityException || e.getCause() instanceof SecurityException) {
                    SERVICELOG.warn("Security Error occurred on connection to: {}, {}",
                            transport.getRemoteAddress(), e.getMessage());
                }
                response = new ExceptionResponse(e);
            } else {
                forceRollbackOnlyOnFailedAsyncTransactionOp(e, command);
                serviceException(e);
            }
        }
        if (responseRequired) {
            if (response == null) {
                response = new Response();
            }
            response.setCorrelationId(commandId);
        }
        // The context may have been flagged so that the response is not
        // sent.
        ConnectionContext context = this.context;
        if (context != null) {
            if (context.isDontSendReponse()) {
                context.setDontSendReponse(false);
                response = null;
            }
            this.context = null;
        }
        return response;
    }

    private void forceRollbackOnlyOnFailedAsyncTransactionOp(Throwable e, Command command) {
        // A refused id does not name a transaction of the client, so there is none to mark.
        if (brokerService.isRollbackOnlyOnAsyncException() && !(e instanceof IOException) && !isInvalidTransactionId(e)
                && isInTransaction(command)) {
            Transaction transaction = getActiveTransaction(command);
            if (transaction != null && !transaction.isRollbackOnly()) {
                LOG.debug("on async exception, force rollback of transaction for: {}", command, e);
                transaction.setRollbackOnly(e);
            }
        }
    }

    private Transaction getActiveTransaction(Command command) {
        Transaction transaction = null;
        try {
            if (command instanceof Message) {
                Message messageSend = (Message) command;
                ProducerId producerId = messageSend.getProducerId();
                ProducerBrokerExchange producerExchange = getProducerBrokerExchange(producerId);
                transaction = findTransaction(producerExchange.getConnectionContext(), messageSend.getTransactionId());
            } else if (command instanceof  MessageAck) {
                MessageAck messageAck = (MessageAck) command;
                ConsumerBrokerExchange consumerExchange = getConsumerBrokerExchange(messageAck.getConsumerId());
                if (consumerExchange != null) {
                    transaction = findTransaction(consumerExchange.getConnectionContext(), messageAck.getTransactionId());
                }
            }
        } catch(Exception ignored){
            LOG.trace("failed to find active transaction for command: {}", command, ignored);
        }
        return transaction;
    }

    private Transaction findTransaction(ConnectionContext connectionContext, TransactionId transactionId) throws Exception {
        if (transactionId != null && transactionId.isXATransaction()) {
            // XA branches are held by the TransactionBroker, not in the connection's
            // map of local transactions.
            TransactionBroker transactionBroker = (TransactionBroker) broker.getAdaptor(TransactionBroker.class);
            return transactionBroker != null ? transactionBroker.getTransaction(connectionContext, transactionId, false) : null;
        }
        return connectionContext.getTransactions().get(transactionId);
    }

    private boolean isInTransaction(Command command) {
        return command instanceof Message && ((Message)command).isInTransaction()
                || command instanceof MessageAck && ((MessageAck)command).isInTransaction();
    }

    @Override
    public Response processKeepAlive(KeepAliveInfo info) throws Exception {
        return null;
    }

    @Override
    public Response processRemoveSubscription(RemoveSubscriptionInfo info) throws Exception {
        broker.removeSubscription(lookupConnectionState(info.getConnectionId()).getContext(), info);
        return null;
    }

    @Override
    public Response processWireFormat(WireFormatInfo info) throws Exception {
        wireFormatInfo = info;
        protocolVersion.set(info.getVersion());
        return null;
    }

    @Override
    public Response processShutdown(ShutdownInfo info) throws Exception {
        stopAsync();
        return null;
    }

    @Override
    public Response processFlush(FlushCommand command) throws Exception {
        return null;
    }

    /**
     * The stores know the unfinished work of a transaction only by its id, for all connections,
     * so each connection has ids of its own: a local id has the connection id of the command and a
     * number that is not reserved for the broker. An XA id can be any that the store does not use
     * itself for local transactions. A command for a connection that is not registered on this
     * transport fails, here or when its connection, producer or consumer is looked up. Every
     * command of a client with a transaction id comes through here. This is not checked in the
     * TransactionBroker, where the broker and plugins begin their own transactions (see
     * ConnectionContext.nextInternalTransactionId).
     */
    private void checkTransactionId(String connectionId, TransactionId transactionId) throws XAException {
        if (transactionId instanceof LocalTransactionId txid ? isOwnTransactionId(connectionId, txid) : !isReservedXaId(transactionId)) {
            return;
        }
        TransportConnectionState cs = lookupConnectionState(connectionId);
        if (cs == null) {
            // The lookup throws this itself, unless the transport has more than one connection.
            throw new IllegalStateException("Cannot lookup a connection that had not been registered: " + connectionId);
        }
        ConnectionInfo connectionInfo = cs.getInfo();
        statistics.getInvalidTransactionIds().increment();
        logInvalidTransactionId(connectionInfo, transactionId);
        // The same error for every such id. The log has the details.
        if (transactionId.isXATransaction()) {
            throw Transaction.newXAException(INVALID_TRANSACTION_ID, XAException.XAER_INVAL);
        }
        throw new IllegalArgumentException(INVALID_TRANSACTION_ID);
    }

    private static boolean isOwnTransactionId(String connectionId, LocalTransactionId txid) {
        return txid.getConnectionId() != null && connectionId.equals(txid.getConnectionId().getValue())
                && !ConnectionContext.isInternalTransactionId(txid);
    }

    /** A store can keep local transactions under XA ids, MultiKahaDB does. */
    private boolean isReservedXaId(TransactionId transactionId) {
        TransactionBroker transactionBroker = brokerService.getTransactionBroker();
        return transactionId != null && transactionBroker != null && transactionBroker.isReservedTransactionId(transactionId);
    }

    private static boolean isInvalidTransactionId(Throwable e) {
        return (e instanceof IllegalArgumentException || e instanceof XAException)
                && e.getMessage() != null && e.getMessage().startsWith(INVALID_TRANSACTION_ID);
    }

    /**
     * Logs the details that are not in the response. Only the first refusal on a connection is a
     * warning, because a client can repeat the command.
     */
    private void logInvalidTransactionId(ConnectionInfo connectionInfo, TransactionId transactionId) {
        Level level = invalidTransactionIdWarned.compareAndSet(false, true) ? Level.WARN : Level.DEBUG;
        if (SERVICELOG.isEnabledForLevel(level)) {
            SERVICELOG.atLevel(level).log("Refused transaction {}: the id does not belong to the client."
                            + " Connection: {}, client id: {}, user: {}, address: {}."
                            + " Further refusals on this connection are logged at debug level.",
                    forLog(transactionId), forLog(connectionInfo.getConnectionId()),
                    forLog(connectionInfo.getClientId()), forLog(connectionInfo.getUserName()), getRemoteAddress());
        }
    }

    /** Client supplied text, cut to a limit, with control characters replaced and half surrogate pairs spelled out. */
    private static String forLog(Object clientText) {
        String text;
        try {
            text = String.valueOf(clientText);
        } catch (RuntimeException e) {
            text = "incomplete"; // an XA id without its parts
        }
        if (text.length() > MAX_LOGGED_CLIENT_TEXT) {
            text = text.substring(0, MAX_LOGGED_CLIENT_TEXT) + "...";
        }
        text = LOG_CONTROL_CHARACTERS.matcher(text).replaceAll("_");
        // Half of a surrogate pair would be written as a '?', and the text would read as another one.
        return HALF_SURROGATE_PAIR.matcher(text).replaceAll(
                half -> Matcher.quoteReplacement(String.format("\\u%04X", (int) half.group().charAt(0))));
    }

    @Override
    public Response processBeginTransaction(TransactionInfo info) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        // Read the context through a local, as processCommitTransaction does: a connect of
        // the same transport that is being set up puts its own context in the shared field.
        ConnectionContext connectionContext = cs != null ? cs.getContext() : null;
        context = connectionContext;
        if (cs == null) {
            throw new NullPointerException("Context is null");
        }
        checkTransactionId(info.getConnectionId().getValue(), info.getTransactionId());
        // Only local transactions are limited per connection; XA transactions
        // count toward the broker-wide limit only.
        int limit = brokerService.getMaxOpenLocalTransactionsPerConnection();
        TransportConnectionState.TransactionStateAdd added = cs.addTransactionStateWithinLimit(info.getTransactionId(), limit);
        if (added == TransportConnectionState.TransactionStateAdd.LIMIT_REACHED) {
            throw refuseBegin(cs, info.getTransactionId(), brokerService.newOpenTransactionLimitException(
                    "The connection has reached the maximum number of open local transactions (" + limit + ")."));
        }
        // A replayed BEGIN is already open.
        if (added == TransportConnectionState.TransactionStateAdd.ADDED) {
            try {
                broker.beginTransaction(connectionContext, info.getTransactionId());
            } catch (Exception e) {
                cs.removeTransactionState(info.getTransactionId());
                if (BrokerService.isOpenTransactionLimitExceeded(e)) {
                    // refused by the broker-wide limit
                    throw refuseBegin(cs, info.getTransactionId(), e);
                }
                throw e;
            }
            if (beginRefused) {
                cs.removeRefusedTransaction(info.getTransactionId());
            }
        }
        return null;
    }

    private Exception refuseBegin(TransportConnectionState cs, TransactionId transactionId, Exception refusal) {
        statistics.getOpenTransactionLimitExceeded().increment();
        cs.addRefusedTransaction(transactionId, refusal.getMessage());
        beginRefused = true;
        return refusal;
    }

    /**
     * @return the error for a command in a transaction whose begin was refused by
     * an open transaction limit, so the client learns why rather than being told
     * the transaction has not been started. The refusal was counted at the begin.
     */
    private Exception refusedTransactionError(TransactionId transactionId, String reason) {
        if (transactionId.isXATransaction()) {
            // The branch never started, so report it as rolled back.
            XAException error = Transaction.newXAException(reason, XAException.XA_RBOTHER);
            error.initCause(brokerService.newOpenTransactionLimitException(reason));
            return error;
        }
        return brokerService.newOpenTransactionLimitException(reason);
    }

    /**
     * Refuses a send or acknowledgement in a transaction whose begin was refused.
     * These are one way, so the error goes to the client's exception listener;
     * it is the limit error, which is logged at debug, for XA transactions too.
     */
    private void rejectIfBeginRefused(TransportConnectionState cs, TransactionId transactionId) throws Exception {
        String reason = cs.getRefusedTransaction(transactionId);
        if (reason != null) {
            throw brokerService.newOpenTransactionLimitException(reason);
        }
    }

    @Override
    public int getActiveTransactionCount() {
        int rc = 0;
        for (TransportConnectionState cs : connectionStateRegister.listConnectionStates()) {
            rc += cs.getTransactionStates().size();
        }
        return rc;
    }

    @Override
    public Long getOldestActiveTransactionDuration() {
        TransactionState oldestTX = null;
        for (TransportConnectionState cs : connectionStateRegister.listConnectionStates()) {
            Collection<TransactionState> transactions = cs.getTransactionStates();
            for (TransactionState transaction : transactions) {
                if( oldestTX ==null || oldestTX.getCreatedAt() < transaction.getCreatedAt() ) {
                    oldestTX = transaction;
                }
            }
        }
        if( oldestTX == null ) {
            return null;
        }
        return System.currentTimeMillis() - oldestTX.getCreatedAt();
    }

    @Override
    public Response processEndTransaction(TransactionInfo info) throws Exception {
        // No need to do anything. This packet is just sent by the client
        // make sure he is synced with the server as commit command could
        // come from a different connection.
        return null;
    }

    @Override
    public Response processPrepareTransaction(TransactionInfo info) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        ConnectionContext connectionContext = cs != null ? cs.getContext() : null;
        context = connectionContext;
        if (cs == null) {
            throw new NullPointerException("Context is null");
        }
        checkTransactionId(info.getConnectionId().getValue(), info.getTransactionId());
        TransactionState transactionState = cs.getTransactionState(info.getTransactionId());
        if (transactionState == null) {
            String reason = beginRefused ? cs.getRefusedTransaction(info.getTransactionId()) : null;
            if (reason != null) {
                // Kept for the rollback the transaction manager sends next.
                throw refusedTransactionError(info.getTransactionId(), reason);
            }
            throw new IllegalStateException("Cannot prepare an untracked transaction: " + info.getTransactionId());
        }
        if (transactionState.isPrepared()) {
            return new IntegerResponse(transactionState.getPreparedResult());
        }
        int result;
        try {
            result = broker.prepareTransaction(connectionContext, info.getTransactionId());
        } catch (XAException e) {
            if (XASupport.isRollbackCode(e.errorCode)) {
                // XA_RB* means the broker has rolled back the branch; no completion command will follow.
                cs.removeTransactionState(info.getTransactionId());
            }
            throw e;
        }
        if (result == XAResource.XA_RDONLY) {
            cs.removeTransactionState(info.getTransactionId());
        } else {
            // Cache only a returned vote. A failed prepare must not replay the default result (XA_OK).
            transactionState.setPreparedResult(result);
            transactionState.setPrepared(true);
        }
        return new IntegerResponse(result);
    }

    @Override
    public Response processCommitTransactionOnePhase(TransactionInfo info) throws Exception {
        return processCommitTransaction(info, true);
    }

    @Override
    public Response processCommitTransactionTwoPhase(TransactionInfo info) throws Exception {
        return processCommitTransaction(info, false);
    }

    private Response processCommitTransaction(TransactionInfo info, boolean onePhase) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        // Read the context through a local: on the HTTP tunnel commands for one
        // connection can run at the same time, and each replaces or clears the
        // shared context field, which the finally block below would then read.
        ConnectionContext connectionContext = cs.getContext();
        context = connectionContext;
        checkTransactionId(info.getConnectionId().getValue(), info.getTransactionId());
        if (beginRefused) {
            // The client drops the transaction after a failed commit, so forget it.
            String reason = cs.removeRefusedTransaction(info.getTransactionId());
            if (reason != null) {
                throw refusedTransactionError(info.getTransactionId(), reason);
            }
        }
        try {
            broker.commitTransaction(connectionContext, info.getTransactionId(), onePhase);
        } finally {
            // Keep failed local commits counted until rollback removes the broker transaction.
            if (info.getTransactionId().isXATransaction()
                    || !connectionContext.getTransactions().containsKey(info.getTransactionId())) {
                cs.removeTransactionState(info.getTransactionId());
            }
        }
        return null;
    }

    @Override
    public Response processRollbackTransaction(TransactionInfo info) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        ConnectionContext connectionContext = cs.getContext();
        context = connectionContext;
        checkTransactionId(info.getConnectionId().getValue(), info.getTransactionId());
        if (beginRefused && cs.removeRefusedTransaction(info.getTransactionId()) != null) {
            // The begin was refused, so there is nothing to roll back.
            return null;
        }
        cs.removeTransactionState(info.getTransactionId());
        broker.rollbackTransaction(connectionContext, info.getTransactionId());
        return null;
    }

    @Override
    public Response processForgetTransaction(TransactionInfo info) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        ConnectionContext connectionContext = cs.getContext();
        context = connectionContext;
        checkTransactionId(info.getConnectionId().getValue(), info.getTransactionId());
        broker.forgetTransaction(connectionContext, info.getTransactionId());
        return null;
    }

    @Override
    public Response processRecoverTransactions(TransactionInfo info) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        ConnectionContext connectionContext = cs.getContext();
        context = connectionContext;
        TransactionId[] preparedTransactions = broker.getPreparedTransactions(connectionContext);
        // The store completes its own transactions, or an operator does over JMX. The client cannot.
        return new DataArrayResponse(Arrays.stream(preparedTransactions)
                .filter(transactionId -> !isReservedXaId(transactionId)).toArray(XATransactionId[]::new));
    }

    @Override
    public Response processMessage(Message messageSend) throws Exception {
        ProducerId producerId = messageSend.getProducerId();
        if (messageSend.getTransactionId() != null) {
            checkTransactionId(producerId.getConnectionId(), messageSend.getTransactionId());
        }
        if (beginRefused && messageSend.getTransactionId() != null) {
            rejectIfBeginRefused(lookupConnectionState(producerId), messageSend.getTransactionId());
        }
        ProducerBrokerExchange producerExchange = getProducerBrokerExchange(producerId);
        if (producerExchange.canDispatch(messageSend)) {
            broker.send(producerExchange, messageSend);
        }
        return null;
    }

    @Override
    public Response processMessageAck(MessageAck ack) throws Exception {
        if (ack.getTransactionId() != null) {
            checkTransactionId(ack.getConsumerId().getConnectionId(), ack.getTransactionId());
        }
        if (beginRefused && ack.isInTransaction()) {
            rejectIfBeginRefused(lookupConnectionState(ack.getConsumerId()), ack.getTransactionId());
        }
        ConsumerBrokerExchange consumerExchange = getConsumerBrokerExchange(ack.getConsumerId());
        if (consumerExchange != null) {
            broker.acknowledge(consumerExchange, ack);
        } else if (ack.isInTransaction()) {
            LOG.warn("no matching consumer {}, ignoring ack {}", consumerExchange, ack);
        }
        return null;
    }

    @Override
    public Response processMessagePull(MessagePull pull) throws Exception {
        return broker.messagePull(lookupConnectionState(pull.getConsumerId()).getContext(), pull);
    }

    @Override
    public Response processMessageDispatchNotification(MessageDispatchNotification notification) throws Exception {
        broker.processDispatchNotification(notification);
        return null;
    }

    @Override
    public Response processAddDestination(DestinationInfo info) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        broker.addDestinationInfo(cs.getContext(), info);
        if (info.getDestination().isTemporary()) {
            cs.addTempDestination(info);
        }
        return null;
    }

    @Override
    public Response processRemoveDestination(DestinationInfo info) throws Exception {
        TransportConnectionState cs = lookupConnectionState(info.getConnectionId());
        broker.removeDestinationInfo(cs.getContext(), info);
        if (info.getDestination().isTemporary()) {
            cs.removeTempDestination(info.getDestination());
        }
        return null;
    }

    @Override
    public Response processAddProducer(ProducerInfo info) throws Exception {
        SessionId sessionId = info.getProducerId().getParentId();
        ConnectionId connectionId = sessionId.getParentId();
        TransportConnectionState cs = lookupConnectionState(connectionId);
        if (cs == null) {
            throw new IllegalStateException("Cannot add a producer to a connection that had not been registered: "
                    + connectionId);
        }
        SessionState ss = cs.getSessionState(sessionId);
        if (ss == null) {
            throw new IllegalStateException("Cannot add a producer to a session that had not been registered: "
                    + sessionId);
        }
        // Avoid replaying dup commands
        if (!ss.getProducerIds().contains(info.getProducerId())) {
            ActiveMQDestination destination = info.getDestination();
            // Do not check for null here as it would cause the count of max producers to exclude
            // anonymous producers.  The isAdvisoryTopic method checks for null so it is safe to
            // call it from here with a null Destination value.
            if (!AdvisorySupport.isAdvisoryTopic(destination)) {
                if (getProducerCount(connectionId) >= connector.getMaximumProducersAllowedPerConnection()){
                    throw new IllegalStateException("Can't add producer on connection " + connectionId + ": at maximum limit: " + connector.getMaximumProducersAllowedPerConnection());
                }
            }
            broker.addProducer(cs.getContext(), info);
            try {
                ss.addProducer(info);
            } catch (IllegalStateException e) {
                broker.removeProducer(cs.getContext(), info);
            }

        }
        return null;
    }

    @Override
    public Response processRemoveProducer(ProducerId id) throws Exception {
        SessionId sessionId = id.getParentId();
        ConnectionId connectionId = sessionId.getParentId();
        TransportConnectionState cs = lookupConnectionState(connectionId);
        SessionState ss = cs.getSessionState(sessionId);
        if (ss == null) {
            throw new IllegalStateException("Cannot remove a producer from a session that had not been registered: "
                    + sessionId);
        }
        ProducerState ps = ss.removeProducer(id);
        if (ps == null) {
            throw new IllegalStateException("Cannot remove a producer that had not been registered: " + id);
        }
        removeProducerBrokerExchange(id);
        broker.removeProducer(cs.getContext(), ps.getInfo());
        return null;
    }

    @Override
    public Response processAddConsumer(ConsumerInfo info) throws Exception {
        SessionId sessionId = info.getConsumerId().getParentId();
        ConnectionId connectionId = sessionId.getParentId();
        TransportConnectionState cs = lookupConnectionState(connectionId);
        if (cs == null) {
            throw new IllegalStateException("Cannot add a consumer to a connection that had not been registered: "
                    + connectionId);
        }
        SessionState ss = cs.getSessionState(sessionId);
        if (ss == null) {
            throw new IllegalStateException(broker.getBrokerName()
                    + " Cannot add a consumer to a session that had not been registered: " + sessionId);
        }
        // Avoid replaying dup commands
        if (!ss.getConsumerIds().contains(info.getConsumerId())) {
            ActiveMQDestination destination = info.getDestination();
            if (destination != null && !AdvisorySupport.isAdvisoryTopic(destination)) {
                if (getConsumerCount(connectionId) >= connector.getMaximumConsumersAllowedPerConnection()){
                    throw new IllegalStateException("Can't add consumer on connection " + connectionId + ": at maximum limit: " + connector.getMaximumConsumersAllowedPerConnection());
                }
            }

            broker.addConsumer(cs.getContext(), info);
            try {
                ss.addConsumer(info);
                addConsumerBrokerExchange(cs, info.getConsumerId());
            } catch (IllegalStateException e) {
                broker.removeConsumer(cs.getContext(), info);
            }

        }
        return null;
    }

    @Override
    public Response processRemoveConsumer(ConsumerId id, long lastDeliveredSequenceId) throws Exception {
        SessionId sessionId = id.getParentId();
        ConnectionId connectionId = sessionId.getParentId();
        TransportConnectionState cs = lookupConnectionState(connectionId);
        if (cs == null) {
            throw new IllegalStateException("Cannot remove a consumer from a connection that had not been registered: "
                    + connectionId);
        }
        SessionState ss = cs.getSessionState(sessionId);
        if (ss == null) {
            throw new IllegalStateException("Cannot remove a consumer from a session that had not been registered: "
                    + sessionId);
        }
        ConsumerState consumerState = ss.removeConsumer(id);
        if (consumerState == null) {
            throw new IllegalStateException("Cannot remove a consumer that had not been registered: " + id);
        }
        ConsumerInfo info = consumerState.getInfo();
        info.setLastDeliveredSequenceId(lastDeliveredSequenceId);
        broker.removeConsumer(cs.getContext(), consumerState.getInfo());
        removeConsumerBrokerExchange(id);
        return null;
    }

    @Override
    public Response processAddSession(SessionInfo info) throws Exception {
        ConnectionId connectionId = info.getSessionId().getParentId();
        TransportConnectionState cs = lookupConnectionState(connectionId);
        // Avoid replaying dup commands
        if (cs != null && !cs.getSessionIds().contains(info.getSessionId())) {
            broker.addSession(cs.getContext(), info);
            try {
                cs.addSession(info);
            } catch (IllegalStateException e) {
                LOG.warn("Failed to add session: {}", info.getSessionId(), e);
                broker.removeSession(cs.getContext(), info);
            }
        }
        return null;
    }

    @Override
    public Response processRemoveSession(SessionId id, long lastDeliveredSequenceId) throws Exception {
        ConnectionId connectionId = id.getParentId();
        TransportConnectionState cs = lookupConnectionState(connectionId);
        if (cs == null) {
            throw new IllegalStateException("Cannot remove session from connection that had not been registered: " + connectionId);
        }
        SessionState session = cs.getSessionState(id);
        if (session == null) {
            throw new IllegalStateException("Cannot remove session that had not been registered: " + id);
        }
        // Don't let new consumers or producers get added while we are closing
        // this down.
        session.shutdown();
        // Cascade the connection stop to the consumers and producers.
        for (ConsumerId consumerId : session.getConsumerIds()) {
            try {
                processRemoveConsumer(consumerId, lastDeliveredSequenceId);
            } catch (Throwable e) {
                LOG.warn("Failed to remove consumer: {}", consumerId, e);
            }
        }
        for (ProducerId producerId : session.getProducerIds()) {
            try {
                processRemoveProducer(producerId);
            } catch (Throwable e) {
                LOG.warn("Failed to remove producer: {}", producerId, e);
            }
        }
        cs.removeSession(id);
        broker.removeSession(cs.getContext(), session.getInfo());
        return null;
    }

    /**
     * The stores write the connection id of a local transaction in UTF-8. Half of a surrogate pair
     * has no UTF-8 form and is written as a '?', so the stores could not tell the transactions of two
     * such connections apart. Every other id has a UTF-8 form of its own.
     */
    private void checkConnectionId(ConnectionInfo info) {
        String connectionId = info.getConnectionId() != null ? info.getConnectionId().getValue() : null;
        if (connectionId != null && StandardCharsets.UTF_8.newEncoder().canEncode(connectionId)) {
            return;
        }
        // Only the first refusal is a warning, because a client can repeat the command.
        Level level = invalidConnectionIdWarned.compareAndSet(false, true) ? Level.WARN : Level.DEBUG;
        if (SERVICELOG.isEnabledForLevel(level)) {
            SERVICELOG.atLevel(level).log("Refused connection {}: the connection id is missing or has no UTF-8 form."
                            + " Client id: {}, user: {}, address: {}."
                            + " Further refusals on this connection are logged at debug level.",
                    forLog(connectionId), forLog(info.getClientId()), forLog(info.getUserName()), getRemoteAddress());
        }
        // Nothing is registered for the connection yet, so there is nothing to undo or to close.
        throw new IllegalArgumentException(INVALID_CONNECTION_ID);
    }

    private static boolean isInvalidConnectionId(Throwable e) {
        return e instanceof IllegalArgumentException && INVALID_CONNECTION_ID.equals(e.getMessage());
    }

    @Override
    public Response processAddConnection(ConnectionInfo info) throws Exception {
        checkConnectionId(info);
        // Older clients should have been defaulting this field to true.. but
        // they were not.
        if (wireFormatInfo != null && wireFormatInfo.getVersion() <= 2) {
            info.setClientMaster(true);
        }
        // A connect can have waited for the cleanup of its own transport, when the client sent
        // it right after its shutdown. No later stop would remove that connection again.
        if (stopping.get()) {
            throw new IllegalStateException("The transport of this connection is closing.");
        }
        // Only this transport knows the state until the broker has authenticated the
        // connect, see claimConnectionId.
        TransportConnectionState state = new TransportConnectionState(info, this);
        state.incrementReference();
        // A transport can hand over its commands on several threads, as HTTP does, so two
        // connects with the same id can get here together. The check and the note of the
        // connect are one step, and the second connect is refused before it changes anything.
        synchronized (this) {
            for (TransportConnectionState registered : listConnectionStates()) {
                if (registered.getInfo().getConnectionId().equals(info.getConnectionId())) {
                    throw new IllegalStateException("This connection has already been added.");
                }
            }
            if (!connecting.add(info.getConnectionId())) {
                throw new IllegalStateException("This connection has already been added.");
            }
        }
        boolean accepted = false;
        try {
            setUpConnection(info, state);
            accepted = true;
        } finally {
            if (!accepted) {
                // Not the state of another connection that uses the same id.
                brokerConnectionStates.remove(info.getConnectionId(), state);
            }
            synchronized (this) {
                connecting.remove(info.getConnectionId());
            }
        }
        if (info.isManageable()) {
            // send ConnectionCommand
            ConnectionControl command = this.connector.getConnectionControl();
            command.setFaultTolerant(broker.isFaultTolerantConfiguration());
            if (info.isFailoverReconnect()) {
                command.setRebalanceConnection(false);
            }
            dispatchAsync(command);
        }
        return null;
    }

    /**
     * Has the broker accept the connect and registers its state with this transport after
     * that. The other commands of the transport find the connection through that registration.
     * While the connect is authenticated, or waits for the connection that it replaces, they
     * therefore cannot begin a transaction or add a consumer on it: if the connect is refused,
     * nothing would remove those again.
     */
    private void setUpConnection(ConnectionInfo info, TransportConnectionState state) throws Exception {
        LOG.debug("Setting up new connection id: {}, address: {}, info: {}",
                info.getConnectionId(), getRemoteAddress(), info);
        this.faultTolerantConnection = info.isFaultTolerant();
        // Setup the context.
        String clientId = info.getClientId();
        ConnectionContext context = new ConnectionContext();
        context.setBroker(broker);
        context.setClientId(clientId);
        context.setClientMaster(info.isClientMaster());
        context.setConnection(this);
        context.setConnectionId(info.getConnectionId());
        context.setConnector(connector);
        context.setMessageAuthorizationPolicy(getMessageAuthorizationPolicy());
        context.setNetworkConnection(networkConnection);
        context.setFaultTolerant(faultTolerantConnection);
        context.setTransactions(new ConcurrentHashMap<TransactionId, Transaction>());
        context.setUserName(info.getUserName());
        context.setWireFormatInfo(wireFormatInfo);
        context.setReconnect(info.isFailoverReconnect());
        this.manageable = info.isManageable();
        context.setConnectionState(state);
        state.setContext(context);
        this.context = context;
        if (info.getClientIp() == null) {
            info.setClientIp(getRemoteAddress());
        }

        try {
            broker.addConnection(context, info);
            // If we completed broker.addConnection() successfully we can now
            // continue the required extra setup for any network connections
            addNetworkConnection();
        } catch (Exception e) {
            LOG.warn("Failed to add Connection id={}, clientId={}, clientIP={} due to {}",
                    info.getConnectionId(), clientId, info.getClientIp(), e.getLocalizedMessage());
            //AMQ-6561 - stop for all exceptions on addConnection
            // close this down - in case the peer of this transport doesn't play nice
            delayedStop(2000, "Failed with SecurityException: " + e.getLocalizedMessage(), e);
            throw e;
        }
        registerConnectionState(info.getConnectionId(), state);
        // A stop that was asked for during the connect did not find this connection to mark it.
        if (stopping.get()) {
            context.getStopping().set(true);
        }
    }

    @Override
    public synchronized Response processRemoveConnection(ConnectionId id, long lastDeliveredSequenceId)
            throws InterruptedException {
        LOG.debug("remove connection id: {}", id);
        TransportConnectionState cs = lookupConnectionState(id);
        if (cs != null) {
            // Don't allow things to be added to the connection state while we
            // are shutting down.
            cs.shutdown();
            // Cascade the connection stop to the sessions.
            for (SessionId sessionId : cs.getSessionIds()) {
                try {
                    processRemoveSession(sessionId, lastDeliveredSequenceId);
                } catch (Throwable e) {
                    SERVICELOG.warn("Failed to remove session {}", sessionId, e);
                }
            }
            // Cascade the connection stop to temp destinations.
            List<DestinationInfo> tempDestinations = cs.getTempDestinations();
            synchronized (tempDestinations) {
                for (Iterator<DestinationInfo> iter = tempDestinations.iterator(); iter.hasNext(); ) {
                    DestinationInfo di = iter.next();
                    try {
                        broker.removeDestination(cs.getContext(), di.getDestination(), 0);
                    } catch (Throwable e) {
                        SERVICELOG.warn("Failed to remove tmp destination {}", di.getDestination(), e);
                    }
                    iter.remove();
                }
            }
            try {
                broker.removeConnection(cs.getContext(), cs.getInfo(), transportException.get());
            } catch (Throwable e) {
                SERVICELOG.warn("Failed to remove connection {}", cs.getInfo(), e);
            }
            TransportConnectionState state = unregisterConnectionState(id);
            if (state != null) {
                synchronized (brokerConnectionStates) {
                    // If we are the last reference, we should remove the state
                    // from the broker.
                    if (state.decrementReference() == 0) {
                        brokerConnectionStates.remove(id, state);
                    }
                }
            }
        }
        return null;
    }

    @Override
    public Response processProducerAck(ProducerAck ack) throws Exception {
        // A broker should not get ProducerAck messages.
        return null;
    }

    @Override
    public Connector getConnector() {
        return connector;
    }

    @Override
    public void dispatchSync(Command message) {
        try {
            processDispatch(message);
        } catch (IOException e) {
            serviceExceptionAsync(e);
        }
    }

    @Override
    public void dispatchAsync(Command message) {
        if (!stopping.get()) {
            if (taskRunner == null) {
                dispatchSync(message);
            } else {
                synchronized (dispatchQueue) {
                    dispatchQueue.add(message);
                }
                try {
                    taskRunner.wakeup();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        } else {
            if (message.isMessageDispatch()) {
                MessageDispatch md = (MessageDispatch) message;
                TransmitCallback sub = md.getTransmitCallback();
                broker.postProcessDispatch(md);
                if (sub != null) {
                    sub.onFailure();
                }
            }
        }
    }

    protected void processDispatch(Command command) throws IOException {
        MessageDispatch messageDispatch = (MessageDispatch) (command.isMessageDispatch() ? command : null);
        try {
            if (!stopping.get()) {
                if (messageDispatch != null) {
                    try {
                        broker.preProcessDispatch(messageDispatch);
                    } catch (RuntimeException convertToIO) {
                        throw new IOException(convertToIO);
                    }
                }
                dispatch(command);
            }
        } catch (IOException e) {
            if (messageDispatch != null) {
                TransmitCallback sub = messageDispatch.getTransmitCallback();
                broker.postProcessDispatch(messageDispatch);
                if (sub != null) {
                    sub.onFailure();
                }
                // Check if this is a type of message format error which indicates the
                // message was corrupt and there was some problem unmarshaling. For these
                // errors we can handle by acking with a poison ack (which will send to the DLQ
                // if durable/queue sub) and remove them from the consumer so the consumer can
                // continue. We do not want to throw the exception as that would close the connection.
                ActiveMQMessageFormatException marshallingError = ExceptionUtils.createMessageFormatException(e);
                if (marshallingError != null) {
                    handleMessageFormatError(marshallingError, messageDispatch);
                    // must set to null so when we return the finally block is skipped
                    messageDispatch = null;
                    return;
                }
                messageDispatch = null;
                throw e;
            } else {
                if (TRANSPORTLOG.isDebugEnabled()) {
                    TRANSPORTLOG.debug("Unexpected exception on asyncDispatch, command of type: {}",
                            command.getDataStructureType(), e);
                }
            }
        } finally {
            if (messageDispatch != null) {
                TransmitCallback sub = messageDispatch.getTransmitCallback();
                broker.postProcessDispatch(messageDispatch);
                if (sub != null) {
                    sub.onSuccess();
                }
            }
        }
    }

    private void handleMessageFormatError(ActiveMQMessageFormatException e, MessageDispatch messageDispatch) {
        if (TRANSPORTLOG.isDebugEnabled()) {
            TRANSPORTLOG.debug("{} had an unexpected Message format error: {}", this, e.getMessage(), e);
        } else if (TRANSPORTLOG.isWarnEnabled()) {
            if (connector.isDisplayStackTrace()) {
                TRANSPORTLOG.warn("{} had an unexpected Message format  error", this, e);
            } else {
                TRANSPORTLOG.warn("{} had an unexpected Message format  error: {}", this, e.getMessage());
            }
        }

        ConsumerBrokerExchange consumerExchange = getConsumerBrokerExchange(messageDispatch.getConsumerId());
        try {
            // acknowledge with the consumer exchange for this dispatch
            // This should exist because this error happened during dispatch, but if for some
            // reason it is null it should get handled when delivery is attempted again
            if (consumerExchange != null) {
                MessageAck ack = new MessageAck();
                // Acking with a poison ack will send to the DLQ
                ack.setAckType(MessageAck.POISON_ACK_TYPE);
                ack.setPoisonCause(e);
                ack.setConsumerId(messageDispatch.getConsumerId());
                ack.setDestination(messageDispatch.getDestination());
                ack.setMessageID(messageDispatch.getMessage().getMessageId());
                broker.acknowledge(consumerExchange, ack);

                // Send discarded advisory (if enabled). This calls directly on the broker
                // and not messageDiscarded() on the destination itself so that it will
                // not send to the DLQ, because that is eventually handled by the subs
                // when acking with a poison ack above
                final Message.MessageDestination dest = messageDispatch.getMessage()
                        .getRegionDestination();
                if (dest instanceof BaseDestination && ((BaseDestination) dest).isAdvisoryForDiscardingMessages()) {
                    broker.messageDiscarded(consumerExchange.getConnectionContext(),
                            consumerExchange.getSubscription(), messageDispatch.getMessage());
                }
            }
        } catch (Exception ex) {
            TRANSPORTLOG.warn("{} could not acknowledge and send message to the DLQ after"
                    + " ActiveMQMessageFormatException: {}", this, e.getMessage());
        }
    }

    @Override
    public boolean iterate() {
        try {
            if (status.get() == PENDING_STOP || stopping.get()) {
                if (dispatchStopped.compareAndSet(false, true)) {
                    if (transportException.get() == null) {
                        try {
                            dispatch(new ShutdownInfo());
                        } catch (Throwable ignore) {
                        }
                    }
                    dispatchStoppedLatch.countDown();
                }
                return false;
            }
            if (!dispatchStopped.get()) {
                Command command = null;
                synchronized (dispatchQueue) {
                    if (dispatchQueue.isEmpty()) {
                        return false;
                    }
                    command = dispatchQueue.remove(0);
                }
                processDispatch(command);
                return true;
            }
            return false;
        } catch (IOException e) {
            if (dispatchStopped.compareAndSet(false, true)) {
                dispatchStoppedLatch.countDown();
            }
            serviceExceptionAsync(e);
            return false;
        }
    }

    /**
     * Returns the statistics for this connection
     */
    @Override
    public ConnectionStatistics getStatistics() {
        return statistics;
    }

    public MessageAuthorizationPolicy getMessageAuthorizationPolicy() {
        return messageAuthorizationPolicy;
    }

    public void setMessageAuthorizationPolicy(MessageAuthorizationPolicy messageAuthorizationPolicy) {
        this.messageAuthorizationPolicy = messageAuthorizationPolicy;
    }

    @Override
    public boolean isManageable() {
        return manageable;
    }

    @Override
    public void start() throws Exception {
        if (status.compareAndSet(NEW, STARTING)) {
            try {
                synchronized (this) {
                    connectorUriString = connector.getUri().toString();
                    if (taskRunnerFactory != null) {
                        taskRunner = taskRunnerFactory.createTaskRunner(this, "ActiveMQ Connection Dispatcher: "
                                + getRemoteAddress());
                    } else {
                        taskRunner = null;
                    }
                    transport.start();
                    active = true;
                    BrokerInfo info = connector.getBrokerInfo().copy();
                    if (connector.isUpdateClusterClients()) {
                        info.setPeerBrokerInfos(this.broker.getPeerBrokerInfos());
                    } else {
                        info.setPeerBrokerInfos(null);
                    }
                    dispatchAsync(info);

                    connector.onStarted(this);
                }
            } catch (Throwable e) {
                // Transport startup can throw an Error, for example an OutOfMemoryError during TLS.
                // Catch Throwable so the finally block requests cleanup instead of marking the
                // failed connection STARTED. Rethrow the original failure; this is not recovery.
                status.set(PENDING_STOP);
                throw e;
            } finally {
                // stop() can be called from within the above block,
                // but we want to be sure start() completes before
                // stop() runs, so queue the stop until right now:
                if (!status.compareAndSet(STARTING, STARTED)) {
                    LOG.debug("Calling the delayed stop() after start() {}", this);
                    stop();
                }
            }
        }
    }

    @Override
    public void stop() throws Exception {
        // do not stop task the task runner factories (taskRunnerFactory, stopTaskRunnerFactory)
        // as their lifecycle is handled elsewhere

        // Read before the stop is asked for, so that its end is not missed.
        CountDownLatch stop = stopAttempt();
        stopAsync();
        while (stop != null) {
            if (!stop.await(5, TimeUnit.SECONDS)) {
                LOG.info("The connection to '{}' is taking a long time to shutdown.", transport.getRemoteAddress());
            } else if (stopped.getCount() == 0) {
                stop = null;
            } else {
                // That stop found no thread to run on, and nothing runs its cleanup. Wait on
                // only if another stop has started since, otherwise the connection stays open.
                stop = stopUnderWay();
            }
        }
    }

    /**
     * @return the latch that the stop that is under way releases when it ends. Without a stop
     *         under way it is the latch of the next one.
     */
    private CountDownLatch stopAttempt() {
        synchronized (stopAttemptLock) {
            return stopAttempt;
        }
    }

    /**
     * @return the latch of the stop that is under way, or null if there is none
     */
    private CountDownLatch stopUnderWay() {
        synchronized (stopAttemptLock) {
            return stopAsked ? stopAttempt : null;
        }
    }

    public void delayedStop(final int waitTime, final String reason, Throwable cause) {
        if (waitTime > 0) {
            status.compareAndSet(STARTING, PENDING_STOP);
            transportException.set(cause);
            try {
                broker.getScheduler().executeAfterDelay(() -> executeStopTask(() -> {
                    stopAsync();
                    LOG.info("Stopping {} because {}", transport.getRemoteAddress(), reason);
                }), waitTime);
            } catch (IllegalStateException e) {
                // The broker has stopped its scheduler and will close its connectors.
                LOG.debug("Could not schedule delayed stop for {}", this, e);
            }
        }
    }

    public void stopAsync(Throwable cause) {
        transportException.set(cause);
        stopAsync();
    }

    public void stopAsync() {
        // Defer connection cleanup until startup has finished.
        if (status.compareAndSet(STARTING, PENDING_STOP)) {
            // Blocking SSL negotiates on the startup thread. Close just the socket so
            // a pending handshake cannot prevent startup from reaching its cleanup.
            SslTransport sslTransport = transport.narrow(SslTransport.class);
            if (sslTransport != null) {
                Socket socket = sslTransport.narrow(Socket.class);
                if (socket != null) {
                    try {
                        socket.close();
                    } catch (IOException e) {
                        LOG.debug("Could not close SSL socket during connection startup", e);
                    }
                }
            }
            return;
        }
        CountDownLatch attempt = beginStop();
        if (attempt != null) {
            // Listed before the cleanup has a thread: while it runs it can keep the monitor
            // of this list for long.
            var connectionStates = listConnectionStates();
            boolean stopRuns = executeStopTask(() -> {
                // Before the lock: a command that waits for space holds it until it sees the mark.
                markStopping(connectionStates);
                // A connect that was being set up when the stop was asked for is listed only now.
                markStopping(listConnectionStates());
                serviceLock.writeLock().lock();
                try {
                    doStop();
                } catch (Throwable e) {
                    LOG.debug("Error occurred while shutting down a connection {}", this, e);
                } finally {
                    serviceLock.writeLock().unlock();
                    stopped.countDown();
                    attempt.countDown();
                }
            });
            if (stopRuns) {
                // As before, the connection is marked when this method returns.
                markStopping(connectionStates);
            } else {
                // Nothing runs the cleanup, so stopped stays as it is and the connection is not
                // marked as stopping: it is open and works on. The shutdown of the broker and
                // a connect that takes over wait for this stop, and they are told that it has
                // ended. The next stop tries again: until the connection is closed it keeps
                // its connection id, and the client cannot reconnect.
                synchronized (stopAttemptLock) {
                    stopAttempt = new CountDownLatch(1);
                    stopAsked = false;
                }
                attempt.countDown();
            }
        }
    }

    /**
     * @return the latch to release when the stop ends, or null if a stop is under way or has run
     */
    private CountDownLatch beginStop() {
        synchronized (stopAttemptLock) {
            if (stopAsked) {
                return null;
            }
            stopAsked = true;
            return stopAttempt;
        }
    }

    /**
     * Marks the connection and its contexts as stopping, for a stop that has a thread for the
     * cleanup.
     */
    private void markStopping(List<TransportConnectionState> connectionStates) {
        stopping.set(true);
        // Let all the connection contexts know we are shutting down
        // so that in progress operations can notice and unblock.
        for (var cs : connectionStates) {
            var connectionContext = cs.getContext();
            if (connectionContext != null) {
                connectionContext.getStopping().set(true);
            }
        }
    }

    /**
     * Runs the task on another thread, never on the calling one.
     *
     * @return false if the task does not run because there is no thread for it
     */
    private boolean executeStopTask(Runnable task) {
        Thread caller = Thread.currentThread();
        try {
            try {
                stopTaskRunnerFactory.execute(() -> {
                    if (Thread.currentThread() == caller) {
                        // CallerRunsPolicy must not block a command holding the service read lock
                        // or the broker scheduler that dispatches delayed stops.
                        startStopThread(task);
                    } else {
                        task.run();
                    }
                });
            } catch (RejectedExecutionException e) {
                // Cleanup is already requested. Run it rather than signal completion without it.
                LOG.debug("Stop task rejected for {}", this, e);
                startStopThread(task);
            }
            return true;
        } catch (Throwable t) {
            // Such as an OutOfMemoryError when the JVM cannot create a thread. The broker
            // scheduler calls this too, and an error would end it for every other task.
            LOG.warn("Cannot stop {} on another thread. This exception is ignored.", this, t);
            return false;
        }
    }

    private static void startStopThread(Runnable task) {
        Thread thread = new Thread(task, "ActiveMQ Transport Stop");
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public String toString() {
        return "Transport Connection to: " + transport.getRemoteAddress();
    }

    protected void doStop() throws Exception {
        LOG.debug("Stopping connection: {}", transport.getRemoteAddress());
        connector.onStopped(this);
        try {
            synchronized (this) {
                if (duplexBridge != null) {
                    duplexBridge.stop();
                }
            }
        } catch (Exception ignore) {
            LOG.trace("Exception caught stopping. This exception is ignored.", ignore);
        }
        try {
            transport.stop(transportException.get());
            LOG.debug("Stopped transport: {}", transport.getRemoteAddress());
        } catch (Exception e) {
            LOG.debug("Could not stop transport to {}. This exception is ignored.", transport.getRemoteAddress(), e);
        }
        if (taskRunner != null) {
            taskRunner.shutdown(1);
            taskRunner = null;
        }
        active = false;
        // Run the MessageDispatch callbacks so that message references get
        // cleaned up.
        synchronized (dispatchQueue) {
            for (Command command : dispatchQueue) {
                if (command.isMessageDispatch()) {
                    MessageDispatch md = (MessageDispatch) command;
                    TransmitCallback sub = md.getTransmitCallback();
                    broker.postProcessDispatch(md);
                    if (sub != null) {
                        sub.onFailure();
                    }
                }
            }
            dispatchQueue.clear();
        }
        //
        // Remove all logical connection associated with this connection
        // from the broker.
        if (!broker.isStopped()) {
            var connectionStates = listConnectionStates();
            for (var cs : connectionStates) {
                cs.getContext().getStopping().set(true);
                try {
                    LOG.debug("Cleaning up connection resources: {}", getRemoteAddress());
                    processRemoveConnection(cs.getInfo().getConnectionId(), RemoveInfo.LAST_DELIVERED_UNKNOWN);
                } catch (Throwable ignore) {
                    LOG.debug("Exception caught removing connection {}. This exception is ignored.", cs.getInfo().getConnectionId(), ignore);
                }
            }
        }
        LOG.debug("Connection Stopped: {}", getRemoteAddress());
    }

    /**
     * @return Returns the blockedCandidate.
     */
    public boolean isBlockedCandidate() {
        return blockedCandidate;
    }

    /**
     * @param blockedCandidate The blockedCandidate to set.
     */
    public void setBlockedCandidate(boolean blockedCandidate) {
        this.blockedCandidate = blockedCandidate;
    }

    /**
     * @return Returns the markedCandidate.
     */
    public boolean isMarkedCandidate() {
        return markedCandidate;
    }

    /**
     * @param markedCandidate The markedCandidate to set.
     */
    public void setMarkedCandidate(boolean markedCandidate) {
        this.markedCandidate = markedCandidate;
        if (!markedCandidate) {
            timeStamp = 0;
            blockedCandidate = false;
        }
    }

    /**
     * @param slow The slow to set.
     */
    public void setSlow(boolean slow) {
        this.slow = slow;
    }

    /**
     * @return true if the Connection is slow
     */
    @Override
    public boolean isSlow() {
        return slow;
    }

    /**
     * @return true if the Connection is potentially blocked
     */
    public boolean isMarkedBlockedCandidate() {
        return markedCandidate;
    }

    /**
     * Mark the Connection, so we can deem if it's collectable on the next sweep
     */
    public void doMark() {
        if (timeStamp == 0) {
            timeStamp = System.currentTimeMillis();
        }
    }

    /**
     * @return if after being marked, the Connection is still writing
     */
    @Override
    public boolean isBlocked() {
        return blocked;
    }

    /**
     * @return true if the Connection is connected
     */
    @Override
    public boolean isConnected() {
        return connected;
    }

    /**
     * @param blocked The blocked to set.
     */
    public void setBlocked(boolean blocked) {
        this.blocked = blocked;
    }

    /**
     * @param connected The connected to set.
     */
    public void setConnected(boolean connected) {
        this.connected = connected;
    }

    /**
     * @return true if the Connection is active
     */
    @Override
    public boolean isActive() {
        return active;
    }

    /**
     * @param active The active to set.
     */
    public void setActive(boolean active) {
        this.active = active;
    }

    /**
     * @return true if the Connection is starting
     */
    public boolean isStarting() {
        return status.get() == STARTING;
    }

    @Override
    public synchronized boolean isNetworkConnection() {
        return networkConnection;
    }

    @Override
    public boolean isFaultTolerantConnection() {
        return this.faultTolerantConnection;
    }

    /**
     * @return true if the Connection needs to stop
     */
    public boolean isPendingStop() {
        return status.get() == PENDING_STOP;
    }

    private NetworkBridgeConfiguration getNetworkConfiguration(final BrokerInfo info) throws IOException {
        Properties properties = MarshallingSupport.stringToProperties(info.getNetworkProperties());
        Map<String, String> props = createMap(properties);
        NetworkBridgeConfiguration config = new NetworkBridgeConfiguration();
        IntrospectionSupport.setProperties(config, props, "");
        return config;
    }

    @Override
    public Response processBrokerInfo(BrokerInfo info) throws IOException {
        // We only expect to get at most one broker info command per connection
        // Log and throw an IOException to close the connection if we receive more
        // one because this is a protocol violation
        if (this.brokerInfo != null) {
            LOG.warn("Unexpected extra broker info command received: {}", info);
            throw new IOException("Unexpected extra broker info command received from: " + info.getBrokerId());
        }
        if (info.isSlaveBroker()) {
            LOG.error("Slave Brokers are no longer supported - slave trying to attach is: {}", info.getBrokerName());
            throw new IOException("Slave Brokers are no longer supported - slave trying to attach is: " + info.getBrokerName());
        }

        // The only thing this method now does is capture the BrokerInfo object and mark as a network connection.
        // Actual processing for starting up duplex bridges and for durable sync has been moved until
        // after ConnectionInfo has been received.

        // If this is duplex we need to get the ID configured so we can use it
        // to close existing connections later that match the same ID
        // This will be done inside the RegionBroker
        if (info.isNetworkConnection() && info.isDuplexConnection()) {
            NetworkBridgeConfiguration config = getNetworkConfiguration(info);
            config.setBrokerName(broker.getBrokerName());
            String duplexNetworkConnectorId = config.getName() + "@" + info.getBrokerId();
            setDuplexNetworkConnectorId(duplexNetworkConnectorId);
        }

        // Every bridge sends BrokerInfo before ConnectionInfo, so authentication sees the
        // network flag and the login module decides. A BrokerInfo arriving after a
        // connection has authenticated is a client promoting itself after the fact; where
        // network connection authorization is configured that is refused outright, as the
        // decision was taken without the flag.
        // The check and the flag are one step with the note that a connect takes of itself:
        // a connect that is being set up may have read the flag already, and it is not known
        // yet whether its login requires the authorization, so the BrokerInfo is refused.
        synchronized (this) {
            if (!connecting.isEmpty()) {
                LOG.warn("Rejecting BrokerInfo from {}: a connection is being set up", getRemoteAddress());
                throw new IOException("BrokerInfo received during a connect from " + getRemoteAddress()
                        + "; network connections must send BrokerInfo first");
            }
            var connectionStates = listConnectionStates();
            for (var cs : connectionStates) {
                var securityContext = cs.getContext().getSecurityContext();
                if (securityContext == null || !securityContext.isNetworkConnectionAuthorizationRequired()) {
                    LOG.debug("Network connection authorization not configured for {}", getRemoteAddress());
                    continue;
                }
                LOG.warn("Rejecting BrokerInfo from {}: user {} authenticated before declaring a network connection",
                        getRemoteAddress(), securityContext.getUserName());
                throw new IOException("BrokerInfo received after authentication from " + getRemoteAddress()
                        + "; network connections must send BrokerInfo first");
            }

            this.brokerInfo = info;
            networkConnection = true;
            for (TransportConnectionState cs : connectionStates) {
                cs.getContext().setNetworkConnection(true);
            }
        }
        return null;
    }

    // Process the network connection set up
    private void addNetworkConnection() throws Exception {
        final BrokerInfo info = this.brokerInfo;
        if (info == null || !info.isNetworkConnection()){
            return;
        }

        // For a one way bridge we need to respond on bridge creation by sending back the durable
        // subs if durable sync is enabled via BrokerSubscriptionInfo command. The bridge is only
        // initialized on one broker, so if this is the passive side we know it's initialized and
        // we can respond.
        //
        // For a duplex bridge, we do NOT send back the durable subs. To simplify and ensure
        // the bridge is fully initialized, the bridge startup will now handle sending
        // BrokerSubscriptionInfo to the remote broker once fully started.
        if (!info.isDuplexConnection()) {
            try {
                NetworkBridgeConfiguration config = getNetworkConfiguration(info);
                if (config.isSyncDurableSubs() && protocolVersion.get() >= CommandTypes.PROTOCOL_VERSION_DURABLE_SYNC) {
                    LOG.debug("SyncDurableSubs is enabled, Sending BrokerSubscriptionInfo");
                    // Send back the durable subs as this is a one way bridge
                    dispatchSync(NetworkBridgeUtils.getBrokerSubscriptionInfo(this.broker.getBrokerService(), config));
                }
            } catch (Exception e) {
                LOG.error("Failed to respond to network bridge creation from broker {}", info.getBrokerId(), e);
                throw e;
            }
        } else {
            // duplex
            // so this TransportConnection is the rear end of a network bridge
            // We have been requested to create a two way pipe ...
            try {
                NetworkBridgeConfiguration config = getNetworkConfiguration(info);
                config.setBrokerName(broker.getBrokerName());

                // Note: Durable sync used to be here and was moved to DemandForwardingBridgeSupport
                // inside doStartLocalAndRemoteBridges()

                //The logic to clean up existing network connections for the same ID
                // has been moved to the RegionBroker where it will check if the broker
                // needs to close the connection before trying to create a duplicate connection

                Transport localTransport = NetworkBridgeFactory.createLocalTransport(config, broker.getVmConnectorURI());
                Transport remoteBridgeTransport = transport;
                if (! (remoteBridgeTransport instanceof ResponseCorrelator)) {
                    // the vm transport case is already wrapped
                    remoteBridgeTransport = new ResponseCorrelator(remoteBridgeTransport);
                }
                String duplexName = localTransport.toString();
                if (duplexName.contains("#")) {
                    duplexName = duplexName.substring(duplexName.lastIndexOf("#"));
                }
                MBeanNetworkListener listener = new MBeanNetworkListener(brokerService, config, brokerService.createDuplexNetworkConnectorObjectName(duplexName));
                listener.setCreatedByDuplex(true);
                duplexBridge = config.getBridgeFactory().createNetworkBridge(config, localTransport, remoteBridgeTransport, listener);
                duplexBridge.setBrokerService(brokerService);
                //Need to set durableDestinations to properly restart subs when dynamicOnly=false
                duplexBridge.setDurableDestinations(NetworkConnector.getDurableTopicDestinations(
                        broker.getDurableDestinations()));

                // now turn duplex off this side
                info.setDuplexConnection(false);
                duplexBridge.setCreatedByDuplex(true);
                duplexBridge.duplexStart(this, brokerInfo, info);
                LOG.info("Started responder end of duplex bridge {}", duplexNetworkConnectorId);
            } catch (TransportDisposedIOException e) {
                LOG.warn("Duplex bridge {} was stopped before it was correctly started.", duplexNetworkConnectorId);
            } catch (Exception e) {
                LOG.error("Failed to create responder end of duplex network bridge {}", duplexNetworkConnectorId, e);
                throw e;
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private HashMap<String, String> createMap(Properties properties) {
        return new HashMap(properties);
    }

    protected void dispatch(Command command) throws IOException {
        try {
            setMarkedCandidate(true);
            transport.oneway(command);
        } finally {
            setMarkedCandidate(false);
        }
    }

    @Override
    public String getRemoteAddress() {
        return transport.getRemoteAddress();
    }

    public Transport getTransport() {
        return transport;
    }

    @Override
    public String getConnectionId() {
        List<TransportConnectionState> connectionStates = listConnectionStates();
        for (TransportConnectionState cs : connectionStates) {
            return cs.getInfo().getConnectionId().toString();
        }
        return null;
    }

    @Override
    public String getClientId() {
        List<TransportConnectionState> connectionStates = listConnectionStates();
        for (TransportConnectionState cs : connectionStates) {
            if (cs.getInfo().getClientId() != null) {
                return cs.getInfo().getClientId();
            }
        }
        return null;
    }

    @Override
    public void updateClient(ConnectionControl control) {
        if (isActive() && isBlocked() == false && isFaultTolerantConnection() && this.wireFormatInfo != null
                && this.wireFormatInfo.getVersion() >= 6) {
            dispatchAsync(control);
        }
    }

    public ProducerBrokerExchange getProducerBrokerExchangeIfExists(ProducerInfo producerInfo){
        ProducerBrokerExchange result = null;
        if (producerInfo != null && producerInfo.getProducerId() != null){
            synchronized (producerExchanges){
                result = producerExchanges.get(producerInfo.getProducerId());
            }
        }
        return result;
    }

    private ProducerBrokerExchange getProducerBrokerExchange(ProducerId id) throws IOException {
        ProducerBrokerExchange result = producerExchanges.get(id);
        if (result == null) {
            synchronized (producerExchanges) {
                result = new ProducerBrokerExchange();
                TransportConnectionState state = lookupConnectionState(id);
                ConnectionContext connectionContext = state.getContext();
                context = connectionContext;
                result.setConnectionContext(connectionContext);
                if (connectionContext.isReconnect() || (connectionContext.isNetworkConnection() && connector.isAuditNetworkProducers())) {
                    result.setLastStoredSequenceId(brokerService.getPersistenceAdapter().getLastProducerSequenceId(id));
                }
                SessionState ss = state.getSessionState(id.getParentId());
                if (ss != null) {
                    result.setProducerState(ss.getProducerState(id));
                    ProducerState producerState = ss.getProducerState(id);
                    if (producerState != null && producerState.getInfo() != null) {
                        ProducerInfo info = producerState.getInfo();
                        result.setMutable(info.getDestination() == null || info.getDestination().isComposite());
                    }
                }
                producerExchanges.put(id, result);
            }
        } else {
            context = result.getConnectionContext();
        }
        return result;
    }

    private void removeProducerBrokerExchange(ProducerId id) {
        synchronized (producerExchanges) {
            producerExchanges.remove(id);
        }
    }

    private ConsumerBrokerExchange getConsumerBrokerExchange(ConsumerId id) {
        ConsumerBrokerExchange result = consumerExchanges.get(id);
        return result;
    }

    private ConsumerBrokerExchange addConsumerBrokerExchange(TransportConnectionState connectionState, ConsumerId id) {
        ConsumerBrokerExchange result = consumerExchanges.get(id);
        if (result == null) {
            synchronized (consumerExchanges) {
                result = new ConsumerBrokerExchange();
                ConnectionContext connectionContext = connectionState.getContext();
                context = connectionContext;
                result.setConnectionContext(connectionContext);
                SessionState ss = connectionState.getSessionState(id.getParentId());
                if (ss != null) {
                    ConsumerState cs = ss.getConsumerState(id);
                    if (cs != null) {
                        ConsumerInfo info = cs.getInfo();
                        if (info != null) {
                            if (info.getDestination() != null && info.getDestination().isPattern()) {
                                result.setWildcard(true);
                            }
                        }
                    }
                }
                consumerExchanges.put(id, result);
            }
        }
        return result;
    }

    private void removeConsumerBrokerExchange(ConsumerId id) {
        synchronized (consumerExchanges) {
            consumerExchanges.remove(id);
        }
    }

    public int getProtocolVersion() {
        return protocolVersion.get();
    }

    @Override
    public Response processControlCommand(ControlCommand command) throws Exception {
        return null;
    }

    @Override
    public Response processMessageDispatch(MessageDispatch dispatch) throws Exception {
        return null;
    }

    @Override
    public Response processConnectionControl(ConnectionControl control) throws Exception {
        if (control != null) {
            faultTolerantConnection = control.isFaultTolerant();
        }
        return null;
    }

    @Override
    public Response processConnectionError(ConnectionError error) throws Exception {
        return null;
    }

    @Override
    public Response processConsumerControl(ConsumerControl control) throws Exception {
        ConsumerBrokerExchange consumerExchange = getConsumerBrokerExchange(control.getConsumerId());
        if (consumerExchange == null) {
            throw new IllegalStateException(broker.getBrokerName()
                    + " Cannot process ConsumerControl for a consumer that had not been registered: " + control.getConsumerId());
        }
        broker.processConsumerControl(consumerExchange, control);
        return null;
    }

    /**
     * Makes this the connection that uses the connection id in the broker. A connection that
     * uses the id already is stopped first: a client that reconnects keeps its connection id,
     * and the broker may not have noticed yet that the old connection is dead. If several
     * connect at the same time, the last one wins.
     * <p>
     * The RegionBroker calls this, so the plugins that authenticate have accepted the connect.
     *
     * @throws Exception if the id is in use by a connection that cannot be taken over or does
     *         not finish closing in time
     */
    public void claimConnectionId(ConnectionContext context, TransportConnectionState state) throws Exception {
        ConnectionId id = state.getInfo().getConnectionId();
        SecurityContext securityContext = context.getSecurityContext();
        boolean hasSecurityContext = securityContext != null;
        String identity = hasSecurityContext ? securityContext.getConnectionTakeoverIdentity() : context.getUserName();
        state.setTakeoverIdentity(identity, hasSecurityContext);
        long timeout = brokerService.getConnectionTakeoverTimeout();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        TransportConnectionState existing;
        while ((existing = (TransportConnectionState) brokerConnectionStates.putIfAbsent(id, state)) != null) {
            TransportConnection previous = existing.getConnection();
            if (previous == this) {
                // processAddConnection refuses a second connect of this transport with the
                // same id. Should one get here anyway, it must not stop its own transport
                // and wait for that: the command that waits holds a lock that stopping needs.
                throw new IllegalStateException("This connection has already been added.");
            }
            // Read before the stop is asked for, so that its end is not missed. It also ends
            // when it finds no thread to run on, and the id is still in use then.
            CountDownLatch stopOfPrevious = previous.stopAttempt();
            // A connection that is closing already only has to finish, whoever it belongs to.
            if (!previous.isStopping()) {
                if (brokerService.isConnectionTakeoverSameUserOnly()) {
                    String previousIdentity = existing.getTakeoverIdentity();
                    boolean previousHasSecurityContext = existing.hasTakeoverSecurityContext();
                    boolean neitherHasSecurityContext = !hasSecurityContext && !previousHasSecurityContext;
                    boolean known = hasSecurityContext && previousHasSecurityContext
                            && identity != null && !identity.isEmpty()
                            && previousIdentity != null && !previousIdentity.isEmpty();
                    // Preserve the username comparison without authentication, never for an unresolved login.
                    if (!(neitherHasSecurityContext || known) || !Objects.equals(identity, previousIdentity)) {
                        if (known) {
                            brokerService.countInvalidConnectionUserIdTakeover();
                        }
                        LOG.debug("Refused connection {} from {} as user {}: the id is in use by user {} from {}",
                                id, getRemoteAddress(), identity, previousIdentity, previous.getRemoteAddress());
                        connectionIdInUse = true;
                        throw new IllegalArgumentException("Invalid connection id.");
                    }
                }
                LOG.debug("Connection {} from {} is taking over from {}", id, getRemoteAddress(),
                        previous.getRemoteAddress());
                // A stop that is under way only has to get a thread, it is not asked for again.
                if (previous.stopUnderWay() == null && !stopForTakeover(previous)) {
                    LOG.info("Refused connection {} from {}: no thread was free to stop the previous connection from {}",
                            id, getRemoteAddress(), previous.getRemoteAddress());
                    throw connectionIdNotAvailable();
                }
            }
            if (!stopOfPrevious.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)
                    || brokerConnectionStates.get(id) == existing) {
                LOG.info("Refused connection {} from {}: the previous connection from {} did not release its connection id during shutdown (timeout {} ms)",
                        id, getRemoteAddress(), previous.getRemoteAddress(), timeout);
                throw connectionIdNotAvailable();
            }
        }
    }

    /**
     * Has another thread tell the connection that a connect replaces to stop. stopAsync waits
     * for a command that the connection is busy with, such as its own close, and that can take
     * longer than the connect may wait. The thread of the connect therefore never calls it. A
     * thread pool that is full can hand a task back to the thread that submits it, so the task
     * checks which thread it is on.
     *
     * @return false if no other thread took the task
     */
    private boolean stopForTakeover(TransportConnection previous) {
        Thread connecting = Thread.currentThread();
        AtomicBoolean handedBack = new AtomicBoolean();
        try {
            stopTaskRunnerFactory.execute(() -> {
                if (Thread.currentThread() == connecting) {
                    handedBack.set(true);
                } else {
                    previous.stopAsync();
                }
            });
        } catch (Throwable e) {
            LOG.debug("Could not schedule the stop of {}", previous, e);
            return false;
        }
        return !handedBack.get();
    }

    /** The answer to a connect whose connection id another connection has not let go of in time. */
    private jakarta.jms.IllegalStateException connectionIdNotAvailable() {
        connectionIdInUse = true;
        return new jakarta.jms.IllegalStateException("The connection id is not available yet, try again later.");
    }

    protected synchronized TransportConnectionState registerConnectionState(ConnectionId connectionId,
                                                                            TransportConnectionState state) {
        TransportConnectionState cs = null;
        if (!connectionStateRegister.isEmpty() && !connectionStateRegister.doesHandleMultipleConnectionStates()) {
            // swap implementations
            TransportConnectionStateRegister newRegister = new MapTransportConnectionStateRegister();
            newRegister.intialize(connectionStateRegister);
            connectionStateRegister = newRegister;
        }
        cs = connectionStateRegister.registerConnectionState(connectionId, state);
        return cs;
    }

    protected synchronized TransportConnectionState unregisterConnectionState(ConnectionId connectionId) {
        return connectionStateRegister.unregisterConnectionState(connectionId);
    }

    protected synchronized List<TransportConnectionState> listConnectionStates() {
        return connectionStateRegister.listConnectionStates();
    }

    protected synchronized TransportConnectionState lookupConnectionState(String connectionId) {
        return connectionStateRegister.lookupConnectionState(connectionId);
    }

    protected synchronized TransportConnectionState lookupConnectionState(ConsumerId id) {
        return connectionStateRegister.lookupConnectionState(id);
    }

    protected synchronized TransportConnectionState lookupConnectionState(ProducerId id) {
        return connectionStateRegister.lookupConnectionState(id);
    }

    protected synchronized TransportConnectionState lookupConnectionState(SessionId id) {
        return connectionStateRegister.lookupConnectionState(id);
    }

    // public only for testing
    public synchronized TransportConnectionState lookupConnectionState(ConnectionId connectionId) {
        return connectionStateRegister.lookupConnectionState(connectionId);
    }

    protected synchronized void setDuplexNetworkConnectorId(String duplexNetworkConnectorId) {
        this.duplexNetworkConnectorId = duplexNetworkConnectorId;
    }

    public synchronized String getDuplexNetworkConnectorId() {
        return this.duplexNetworkConnectorId;
    }

    public boolean isStopping() {
        return stopping.get();
    }

    public CountDownLatch getStopped() {
        return stopped;
    }

    private int getProducerCount(ConnectionId connectionId) {
        int result = 0;
        TransportConnectionState cs = lookupConnectionState(connectionId);
        if (cs != null) {
            for (SessionId sessionId : cs.getSessionIds()) {
                SessionState sessionState = cs.getSessionState(sessionId);
                if (sessionState != null) {
                    result += sessionState.getProducerIds().size();
                }
            }
        }
        return result;
    }

    private int getConsumerCount(ConnectionId connectionId) {
        int result = 0;
        TransportConnectionState cs = lookupConnectionState(connectionId);
        if (cs != null) {
            for (SessionId sessionId : cs.getSessionIds()) {
                SessionState sessionState = cs.getSessionState(sessionId);
                if (sessionState != null) {
                    result += sessionState.getConsumerIds().size();
                }
            }
        }
        return result;
    }

    public WireFormatInfo getRemoteWireFormatInfo() {
        return wireFormatInfo;
    }

    /* (non-Javadoc)
     * @see org.apache.activemq.state.CommandVisitor#processBrokerSubscriptionInfo(org.apache.activemq.command.BrokerSubscriptionInfo)
     */
    @Override
    public Response processBrokerSubscriptionInfo(BrokerSubscriptionInfo info) throws Exception {
        return null;
    }

    @Override
    public Long getConnectedTimestamp() {
        return this.connectedTimestamp;
    }
}
