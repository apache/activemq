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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.activemq.broker.TransportConnectionState.TransactionStateAdd;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.XATransactionId;
import org.junit.Test;

public class TransportConnectionStateTest {

    private final ConnectionId connectionId = new ConnectionId("connection");
    private final TransportConnectionState state = new TransportConnectionState(new ConnectionInfo(connectionId), null);

    @Test
    public void testRefusedTransactionsAreBounded() {
        for (int i = 0; i <= TransportConnectionState.MAX_REFUSED_TRANSACTIONS; i++) {
            state.addRefusedTransaction(transactionId(i), "refused " + i);
        }

        assertNull("the oldest refusal is dropped", state.getRefusedTransaction(transactionId(0)));
        assertEquals("refused 1", state.getRefusedTransaction(transactionId(1)));
        int newest = TransportConnectionState.MAX_REFUSED_TRANSACTIONS;
        assertEquals("refused " + newest, state.getRefusedTransaction(transactionId(newest)));
    }

    @Test
    public void testRemoveForgetsRefusal() {
        state.addRefusedTransaction(transactionId(1), "refused");

        assertEquals("refused", state.removeRefusedTransaction(transactionId(1)));
        assertNull(state.getRefusedTransaction(transactionId(1)));
        assertNull(state.removeRefusedTransaction(transactionId(1)));
    }

    @Test(timeout = 60000)
    public void testConcurrentBeginsStopAtTheLimit() throws Exception {
        int limit = 5;
        int threads = 32;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            // The race is timing dependent, so repeat it.
            for (int round = 0; round < 100; round++) {
                TransportConnectionState connectionState =
                        new TransportConnectionState(new ConnectionInfo(connectionId), null);
                CyclicBarrier start = new CyclicBarrier(threads);
                List<Future<TransactionStateAdd>> results = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    LocalTransactionId id = transactionId(i);
                    results.add(executor.submit(() -> {
                        start.await();
                        return connectionState.addTransactionStateWithinLimit(id, limit);
                    }));
                }
                int added = 0;
                for (Future<TransactionStateAdd> result : results) {
                    if (result.get() == TransactionStateAdd.ADDED) {
                        added++;
                    }
                }
                assertEquals("round " + round, limit, added);
                assertEquals("round " + round, limit, connectionState.getTransactionStates().size());
                assertEquals("round " + round, limit, connectionState.getOpenLocalTransactionCount());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testReplayedBeginIsAlreadyOpenAtTheLimit() {
        assertEquals(TransactionStateAdd.ADDED, state.addTransactionStateWithinLimit(transactionId(1), 1));
        assertEquals(TransactionStateAdd.ALREADY_OPEN, state.addTransactionStateWithinLimit(transactionId(1), 1));
        assertEquals(TransactionStateAdd.LIMIT_REACHED, state.addTransactionStateWithinLimit(transactionId(2), 1));
        assertEquals(1, state.getTransactionStates().size());
    }

    @Test
    public void testXaTransactionsAreNotLimitedPerConnection() {
        assertEquals(TransactionStateAdd.ADDED, state.addTransactionStateWithinLimit(transactionId(1), 1));
        for (int i = 0; i < 3; i++) {
            assertEquals(TransactionStateAdd.ADDED, state.addTransactionStateWithinLimit(xaTransactionId(i), 1));
        }
        assertEquals(TransactionStateAdd.LIMIT_REACHED, state.addTransactionStateWithinLimit(transactionId(2), 1));
        assertEquals(1, state.getOpenLocalTransactionCount());
        assertEquals(4, state.getTransactionStates().size());
    }

    @Test
    public void testLocalTransactionIsReleasedOnce() {
        state.addTransactionStateWithinLimit(transactionId(1), 1);
        state.addTransactionStateWithinLimit(xaTransactionId(1), 1);

        state.removeTransactionState(xaTransactionId(1));
        assertEquals(1, state.getOpenLocalTransactionCount());
        state.removeTransactionState(transactionId(1));
        state.removeTransactionState(transactionId(1));
        assertEquals(0, state.getOpenLocalTransactionCount());
        assertEquals(TransactionStateAdd.ADDED, state.addTransactionStateWithinLimit(transactionId(2), 1));
    }

    @Test
    public void testResetClearsLocalCount() {
        state.addTransactionStateWithinLimit(transactionId(1), 1);

        state.reset(new ConnectionInfo(connectionId));

        assertEquals(0, state.getOpenLocalTransactionCount());
        assertEquals(TransactionStateAdd.ADDED, state.addTransactionStateWithinLimit(transactionId(2), 1));
    }

    @Test
    public void testDisabledLimitAddsEveryBegin() {
        for (int i = 0; i < 50; i++) {
            assertEquals(TransactionStateAdd.ADDED, state.addTransactionStateWithinLimit(transactionId(i),
                    BrokerService.OPEN_TRANSACTION_LIMIT_DISABLED));
        }
        assertEquals(TransactionStateAdd.LIMIT_REACHED, state.addTransactionStateWithinLimit(transactionId(50), 0));
    }

    private XATransactionId xaTransactionId(int branch) {
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(1);
        xid.setGlobalTransactionId(new byte[] {(byte) branch});
        xid.setBranchQualifier(new byte[] {(byte) branch});
        return xid;
    }

    private LocalTransactionId transactionId(long value) {
        return new LocalTransactionId(connectionId, value);
    }
}
