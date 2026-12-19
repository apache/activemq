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

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import javax.transaction.xa.XAException;

import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualDestination;
import org.apache.activemq.broker.region.virtual.VirtualDestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualTopic;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.Command;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.DataArrayResponse;
import org.apache.activemq.command.IntegerResponse;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.TransactionId;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.store.kahadb.FilteredKahaDBPersistenceAdapter;
import org.apache.activemq.store.kahadb.KahaDBPersistenceAdapter;
import org.apache.activemq.store.kahadb.MultiKahaDBPersistenceAdapter;
import org.apache.activemq.test.annotations.ParallelTest;
import org.junit.experimental.categories.Category;

/**
 * MultiKahaDB gives a local transaction an XA id for its stores, made from a format id of its
 * own, the connection id and the number. The format id is reserved for the store, so the broker
 * does not accept it from a client.
 */
@Category(ParallelTest.class)
public class MultiKahaDBTransactionIdTest extends BrokerRestartTestSupport {

    // The default of org.apache.activemq.store.kahadb.MultiKahaDBTransactionStore.localXaFormatId
    private static final int LOCAL_XA_FORMAT_ID = 61616;
    private static final ActiveMQQueue QUEUE = new ActiveMQQueue("test");
    private static final ActiveMQTopic TOPIC = new ActiveMQTopic("VirtualTopic.Orders");
    // In different stores, so that their transaction is prepared in both and then committed.
    private static final ActiveMQQueue FAN_OUT_A = new ActiveMQQueue("Consumer.A.VirtualTopic.Orders");
    private static final ActiveMQQueue FAN_OUT_B = new ActiveMQQueue("Consumer.B.VirtualTopic.Orders");

    private StubConnection connection;
    private ConnectionInfo connectionInfo;
    private SessionInfo sessionInfo;
    private ProducerInfo producerInfo;

    // Set by a test that holds the fan out after the copies are stored and before the commit.
    private volatile CountDownLatch copiesStored;
    private final CountDownLatch commitFanOut = new CountDownLatch(1);
    private volatile TransactionId fanOutId;

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        broker.setPersistent(true);

        var all = new FilteredKahaDBPersistenceAdapter();
        all.setPersistenceAdapter(new KahaDBPersistenceAdapter());
        var other = new FilteredKahaDBPersistenceAdapter();
        other.setDestination(FAN_OUT_B);
        other.setPersistenceAdapter(new KahaDBPersistenceAdapter());
        var mKahaDB = new MultiKahaDBPersistenceAdapter();
        mKahaDB.setFilteredPersistenceAdapters(List.of(all, other));
        broker.setPersistenceAdapter(mKahaDB);

        var virtualTopic = new VirtualTopic();
        virtualTopic.setTransactedSend(true);
        var interceptor = new VirtualDestinationInterceptor();
        interceptor.setVirtualDestinations(new VirtualDestination[] {virtualTopic});
        broker.setDestinationInterceptors(new DestinationInterceptor[] {interceptor});
        broker.setPlugins(new BrokerPlugin[] {new BrokerPluginSupport() {
            @Override
            public void commitTransaction(ConnectionContext context, TransactionId xid, boolean onePhase) throws Exception {
                var stored = copiesStored;
                if (stored != null) {
                    copiesStored = null;
                    fanOutId = xid;
                    stored.countDown();
                    commitFanOut.await(30, TimeUnit.SECONDS);
                }
                super.commitTransaction(context, xid, onePhase);
            }
        }});
    }

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        connect();
    }

    private void connect() throws Exception {
        connection = createConnection();
        connectionInfo = createConnectionInfo();
        connection.request(connectionInfo);
        sessionInfo = createSessionInfo(connectionInfo);
        connection.request(sessionInfo);
        producerInfo = createProducerInfo(sessionInfo);
        connection.request(producerInfo);
    }

    public void testXaRollbackKeepsLocalSend() throws Exception {
        var txid = begin();
        connection.request(createMessage(QUEUE, txid));

        boolean refused = finishWithXaId(txid, TransactionInfo.ROLLBACK);
        connection.request(createCommitTransaction1Phase(connectionInfo, txid));

        assertStored(QUEUE, 1);
        assertTrue("the XA id is refused", refused);
    }

    public void testXaCommitDoesNotStoreLocalSend() throws Exception {
        var txid = begin();
        connection.request(createMessage(QUEUE, txid));

        boolean refused = finishWithXaId(txid, TransactionInfo.COMMIT_ONE_PHASE);
        connection.request(createRollbackTransaction(connectionInfo, txid));

        assertStored(QUEUE, 0);
        assertTrue("the XA id is refused", refused);
    }

    public void testXaRollbackKeepsLocalAck() throws Exception {
        connection.request(createMessage(QUEUE, null));
        ConsumerInfo consumerInfo = createConsumerInfo(sessionInfo, QUEUE);
        connection.request(consumerInfo);
        var received = receiveMessage(connection);
        assertNotNull(received);
        var txid = begin();
        var ack = createAck(consumerInfo, received, 1, MessageAck.STANDARD_ACK_TYPE);
        ack.setTransactionId(txid);
        connection.request(ack);

        boolean refused = finishWithXaId(txid, TransactionInfo.ROLLBACK);
        connection.request(createCommitTransaction1Phase(connectionInfo, txid));

        assertStored(QUEUE, 0);
        assertTrue("the XA id is refused", refused);
    }

    public void testXaRollbackKeepsFanOut() throws Exception {
        for (ActiveMQQueue queue : List.of(FAN_OUT_A, FAN_OUT_B)) {
            // Creates the queue.
            var consumerInfo = createConsumerInfo(sessionInfo, queue);
            connection.request(consumerInfo);
            connection.request(consumerInfo.createRemoveCommand());
        }
        var message = createMessage(TOPIC, null);
        var stored = new CountDownLatch(1);
        copiesStored = stored;
        var executor = Executors.newSingleThreadExecutor();
        boolean refused;
        try {
            var send = executor.submit(() -> connection.request(message));
            assertTrue("the fan out uses a transaction", stored.await(10, TimeUnit.SECONDS));
            refused = finishWithXaId((LocalTransactionId) fanOutId, TransactionInfo.ROLLBACK);
            commitFanOut.countDown();
            send.get(10, TimeUnit.SECONDS);
        } finally {
            commitFanOut.countDown();
            executor.shutdownNow();
        }
        assertStored(FAN_OUT_A, 1);
        assertEquals(1, messages(FAN_OUT_B));
        assertTrue("the XA id is refused", refused);
    }

    /** Every command with the id is refused, with an error that a transaction manager understands. */
    public void testReservedXaIdIsRefused() throws Exception {
        var xid = createXaId(LOCAL_XA_FORMAT_ID, "some transaction manager", "1");
        for (byte type : new byte[] {TransactionInfo.BEGIN, TransactionInfo.PREPARE, TransactionInfo.COMMIT_ONE_PHASE,
                TransactionInfo.COMMIT_TWO_PHASE, TransactionInfo.ROLLBACK, TransactionInfo.FORGET}) {
            assertInvalid(new TransactionInfo(connectionInfo.getConnectionId(), xid, type));
        }
        assertInvalid(createMessage(QUEUE, xid));
        var ack = createAck(createConsumerInfo(sessionInfo, QUEUE), createMessage(QUEUE, null), 1, MessageAck.STANDARD_ACK_TYPE);
        ack.setTransactionId(xid);
        assertInvalid(ack);

        var incomplete = new XATransactionId();
        incomplete.setFormatId(LOCAL_XA_FORMAT_ID);
        assertInvalid(createBeginTransaction(connectionInfo, incomplete));
    }

    /** Other XA ids work as before, also when they have to wait for the transaction manager over a restart. */
    public void testOtherXaIdIsAccepted() throws Exception {
        var xid = createXaId(LOCAL_XA_FORMAT_ID + 1, connectionInfo.getConnectionId().getValue(), "1");
        connection.request(createBeginTransaction(connectionInfo, xid));
        connection.request(createMessage(QUEUE, xid));
        connection.request(createMessage(FAN_OUT_B, xid));
        var prepared = (IntegerResponse) connection.request(createPrepareTransaction(connectionInfo, xid));
        assertEquals(0, prepared.getResult());

        restartBroker();
        connect();
        var recovered = (DataArrayResponse) connection.request(
                new TransactionInfo(connectionInfo.getConnectionId(), null, TransactionInfo.RECOVER));
        assertEquals(1, recovered.getData().length);
        assertEquals(xid, recovered.getData()[0]);
        connection.request(createCommitTransaction2Phase(connectionInfo, xid));

        assertStored(QUEUE, 1);
        assertEquals(1, messages(FAN_OUT_B));
    }

    /**
     * Another client begins, sends to the store of the local transaction and finishes, with the XA
     * id that the store gives to the local transaction.
     *
     * @return true if the begin was refused
     */
    private boolean finishWithXaId(LocalTransactionId txid, byte finish) throws Exception {
        var xid = createXaId(LOCAL_XA_FORMAT_ID, txid.getConnectionId().getValue(), Long.toString(txid.getValue()));
        var other = createConnection();
        var info = createConnectionInfo();
        other.request(info);
        var session = createSessionInfo(info);
        other.request(session);
        var producer = createProducerInfo(session);
        other.request(producer);
        boolean refused = isRefused(other, createBeginTransaction(info, xid));
        var message = createMessage(producer, new ActiveMQQueue("OTHER"));
        message.setPersistent(true);
        message.setTransactionId(xid);
        isRefused(other, message);
        isRefused(other, new TransactionInfo(info.getConnectionId(), xid, finish));
        return refused;
    }

    private static boolean isRefused(StubConnection connection, Command command) {
        try {
            connection.request(command);
            return false;
        } catch (Exception expected) {
            return true;
        }
    }

    private void assertInvalid(Command command) {
        try {
            connection.request(command);
        } catch (Exception e) {
            assertTrue("unexpected cause: " + e.getCause(), e.getCause() instanceof XAException);
            assertEquals(XAException.XAER_INVAL, ((XAException) e.getCause()).errorCode);
            assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid transaction id."));
            return;
        }
        fail("should be refused: " + command);
    }

    private static XATransactionId createXaId(int formatId, String globalTransactionId, String branchQualifier) {
        var xid = new XATransactionId();
        xid.setFormatId(formatId);
        xid.setGlobalTransactionId(globalTransactionId.getBytes(StandardCharsets.UTF_8));
        xid.setBranchQualifier(branchQualifier.getBytes(StandardCharsets.UTF_8));
        return xid;
    }

    private LocalTransactionId begin() throws Exception {
        var txid = createLocalTransaction(sessionInfo);
        connection.request(createBeginTransaction(connectionInfo, txid));
        return txid;
    }

    private Message createMessage(ActiveMQDestination destination, TransactionId txid) {
        var message = createMessage(producerInfo, destination);
        message.setPersistent(true);
        message.setTransactionId(txid);
        return message;
    }

    private void assertStored(ActiveMQQueue queue, long expected) throws Exception {
        restartBroker();
        assertEquals(queue.getPhysicalName(), expected, messages(queue));
    }

    private long messages(ActiveMQQueue queue) throws Exception {
        return broker.getDestination(queue).getDestinationStatistics().getMessages().getCount();
    }
}
