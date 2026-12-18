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
package org.apache.activemq.state;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;

import org.apache.activemq.TransactionContext;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ExceptionResponse;
import org.apache.activemq.command.IntegerResponse;
import org.apache.activemq.command.MessagePull;
import org.apache.activemq.command.Response;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.transport.TransportFilter;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class ConnectionStateTrackerTest {

    private final ActiveMQQueue queue = new ActiveMQQueue("Test");
    private ConnectionId testConnectionId;
    private SessionId testSessionId;

    private int connectionId = 0;
    private int sessionId = 0;
    private int consumerId = 0;

    @Before
    public void setUp() throws Exception {
        testConnectionId = createConnectionId();
        testSessionId = createSessionId(testConnectionId);
    }

    @After
    public void tearDown() throws Exception {
    }

    @Test
    public void testCacheSizeWithMessagePulls() throws IOException {

        final ConsumerId consumer1 = createConsumerId(testSessionId);

        ConnectionStateTracker tracker = new ConnectionStateTracker();

        assertEquals(0, tracker.getCurrentCacheSize());

        MessagePull pullCommand = createPullCommand(consumer1);
        tracker.track(pullCommand);

        assertEquals(0, tracker.getCurrentCacheSize());

        tracker.trackBack(pullCommand);
        long currentSize = tracker.getCurrentCacheSize();

        assertTrue(currentSize > 0);

        pullCommand = createPullCommand(consumer1);
        tracker.track(pullCommand);
        tracker.trackBack(pullCommand);

        assertEquals(currentSize, tracker.getCurrentCacheSize());
    }

    @Test
    public void testFailoverDoesNotReplayRolledBackPrepare() throws IOException {
        OpenWireFormat wireFormat = new OpenWireFormat();
        XAException rollback = new XAException("Branch rolled back " + TransactionContext.xaErrorCodeMarker
                + XAException.XA_RBROLLBACK);
        rollback.errorCode = XAException.XA_RBROLLBACK;
        Response response = (Response) wireFormat.unmarshal(wireFormat.marshal(new ExceptionResponse(rollback)));
        assertEquals(List.of(), replayAfterPrepare(response));
    }

    @Test
    public void testFailoverDoesNotReplayReadOnlyPrepare() throws IOException {
        assertEquals(List.of(), replayAfterPrepare(new IntegerResponse(XAResource.XA_RDONLY)));
    }

    @Test
    public void testFailoverReplaysPrepareWhenOutcomeIsUnknown() throws IOException {
        assertEquals(List.of(TransactionInfo.BEGIN, TransactionInfo.PREPARE),
                replayAfterPrepare(new ExceptionResponse(new XAException(XAException.XAER_RMERR))));
        assertEquals(List.of(TransactionInfo.BEGIN, TransactionInfo.PREPARE),
                replayAfterPrepare(new ExceptionResponse(new XAException())));
    }

    private List<Byte> replayAfterPrepare(Response response) throws IOException {
        ConnectionStateTracker tracker = new ConnectionStateTracker();
        tracker.setTrackTransactions(true);
        tracker.track(new ConnectionInfo(testConnectionId));
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(1);
        xid.setGlobalTransactionId(new byte[] {1});
        xid.setBranchQualifier(new byte[] {1});
        tracker.track(new TransactionInfo(testConnectionId, xid, TransactionInfo.BEGIN));
        tracker.track(new TransactionInfo(testConnectionId, xid, TransactionInfo.PREPARE)).onResponses(response);

        List<Byte> replayed = new ArrayList<>();
        tracker.restore(new TransportFilter(null) {
            @Override
            public void oneway(Object command) {
                if (command instanceof TransactionInfo) {
                    replayed.add(((TransactionInfo) command).getType());
                }
            }
        });
        return replayed;
    }

    private MessagePull createPullCommand(ConsumerId id) {
        MessagePull pullCommand = new MessagePull();
        pullCommand.setDestination(queue);
        pullCommand.setConsumerId(id);
        return pullCommand;
    }

    private ConnectionId createConnectionId() {
        ConnectionId id = new ConnectionId();
        id.setValue(UUID.randomUUID() + ":" + connectionId++);
        return id;
    }

    private SessionId createSessionId(ConnectionId connectionId) {
        return new SessionId(connectionId, sessionId++);
    }

    private ConsumerId createConsumerId(SessionId sessionId) {
        return new ConsumerId(sessionId, consumerId++);
    }
}
