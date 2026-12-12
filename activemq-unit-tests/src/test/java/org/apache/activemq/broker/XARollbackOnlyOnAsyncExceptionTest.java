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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.XAConnection;
import jakarta.jms.XASession;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQXAConnectionFactory;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.XATransactionId;
import org.junit.After;
import org.junit.Test;

/**
 * A send or acknowledgement in a transaction is one way, so when the broker
 * refuses it the client only hears through its exception listener. With
 * rollbackOnlyOnAsyncException (the default) the broker marks the transaction
 * rollback only, so the work it refused cannot be committed with the rest.
 * These tests cover XA branches, which the broker keeps apart from the
 * connection's local transactions.
 */
public class XARollbackOnlyOnAsyncExceptionTest {

    private static final String REFUSED_QUEUE = "xa.async.refused";
    private static final ActiveMQQueue ACCEPTED_QUEUE = new ActiveMQQueue("xa.async.accepted");
    private static final ActiveMQQueue REFUSED_ACK_QUEUE = new ActiveMQQueue("xa.async.refused.ack");

    private BrokerService broker;
    private String connectUri;

    private void startBroker(boolean rollbackOnlyOnAsyncException) throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setRollbackOnlyOnAsyncException(rollbackOnlyOnAsyncException);
        broker.setPlugins(new BrokerPlugin[] {new BrokerPluginSupport() {
            @Override
            public void send(ProducerBrokerExchange producerExchange, Message messageSend) throws Exception {
                if (REFUSED_QUEUE.equals(messageSend.getDestination().getPhysicalName())) {
                    throw new JMSException("Send to " + REFUSED_QUEUE + " refused by the test");
                }
                super.send(producerExchange, messageSend);
            }

            @Override
            public void acknowledge(ConsumerBrokerExchange consumerExchange, MessageAck ack) throws Exception {
                if (ack.isInTransaction() && ack.isStandardAck() && REFUSED_ACK_QUEUE.equals(ack.getDestination())) {
                    throw new JMSException("Acknowledgement refused by the test");
                }
                super.acknowledge(consumerExchange, ack);
            }
        }});
        broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        connectUri = broker.getTransportConnectors().get(0).getPublishableConnectString();
    }

    @After
    public void tearDown() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testRefusedSendMakesPrepareFail() throws Exception {
        assertRefusedSendRollsBack(false, true);
    }

    @Test(timeout = 60000)
    public void testRefusedSendMakesOnePhaseCommitFail() throws Exception {
        assertRefusedSendRollsBack(true, true);
    }

    @Test(timeout = 60000)
    public void testRefusedOnlySendMakesPrepareFail() throws Exception {
        assertRefusedSendRollsBack(false, false);
    }

    @Test(timeout = 60000)
    public void testRefusedOnlySendMakesOnePhaseCommitFail() throws Exception {
        assertRefusedSendRollsBack(true, false);
    }

    private void assertRefusedSendRollsBack(boolean onePhase, boolean acceptSecondSend) throws Exception {
        startBroker(true);
        try (XAConnection connection = new ActiveMQXAConnectionFactory(connectUri).createXAConnection()) {
            connection.setExceptionListener(error -> { });
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            XATransactionId xid = xid(1);
            sendInBranch(session, resource, xid, acceptSecondSend);

            XAException error = onePhase
                    ? assertThrows(XAException.class, () -> resource.commit(xid, true))
                    : assertThrows(XAException.class, () -> resource.prepare(xid));
            assertEquals(XAException.XA_RBROLLBACK, error.errorCode);
            if (!onePhase) {
                // Check before rollback(), which would clear even a stale connection entry.
                assertThrows(XAException.class, () -> resource.prepare(xid));
                assertEquals("no transaction remains on the connection", 0,
                        broker.getTransportConnectors().get(0).getConnections().get(0).getActiveTransactionCount());
            }
            assertBranchRemoved(resource, xid);
            if (acceptSecondSend) {
                assertEquals("the branch's other send is not stored", 0, messages(ACCEPTED_QUEUE));
            }
        }
    }

    @Test(timeout = 60000)
    public void testRefusedAckMakesPrepareFail() throws Exception {
        startBroker(true);
        try (Connection connection = new ActiveMQConnectionFactory(connectUri).createConnection()) {
            Session session = connection.createSession();
            session.createProducer(REFUSED_ACK_QUEUE).send(session.createTextMessage("unacknowledged"));
        }
        try (XAConnection connection = new ActiveMQXAConnectionFactory(connectUri).createXAConnection()) {
            connection.setExceptionListener(error -> { });
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            XATransactionId xid = xid(2);
            try (MessageConsumer consumer = session.createConsumer(REFUSED_ACK_QUEUE)) {
                resource.start(xid, XAResource.TMNOFLAGS);
                assertNotNull(consumer.receive(5000));
                resource.end(xid, XAResource.TMSUCCESS);

                XAException error = assertThrows(XAException.class, () -> resource.prepare(xid));
                assertEquals(XAException.XA_RBROLLBACK, error.errorCode);
                assertBranchRemoved(resource, xid);
                assertEquals(1, messages(REFUSED_ACK_QUEUE));
            }
        }
    }

    private static void assertBranchRemoved(XAResource resource, XATransactionId xid) {
        XAException error = assertThrows(XAException.class, () -> resource.rollback(xid));
        assertEquals("the broker has already removed the branch", XAException.XAER_NOTA, error.errorCode);
    }

    @Test(timeout = 60000)
    public void testBranchStillCommitsWhenRollbackOnlyOnAsyncExceptionIsOff() throws Exception {
        startBroker(false);
        try (XAConnection connection = new ActiveMQXAConnectionFactory(connectUri).createXAConnection()) {
            connection.setExceptionListener(error -> { });
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            XATransactionId xid = xid(3);
            sendInBranch(session, resource, xid, true);

            assertEquals(XAResource.XA_OK, resource.prepare(xid));
            assertEquals(XAResource.XA_OK, resource.prepare(xid));
            resource.commit(xid, false);
        }
        assertEquals(1, messages(ACCEPTED_QUEUE));
    }

    private void sendInBranch(XASession session, XAResource resource, XATransactionId xid,
                              boolean acceptSecondSend) throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        session.createProducer(new ActiveMQQueue(REFUSED_QUEUE)).send(session.createTextMessage("refused"));
        if (acceptSecondSend) {
            session.createProducer(ACCEPTED_QUEUE).send(session.createTextMessage("accepted"));
        }
        resource.end(xid, XAResource.TMSUCCESS);
    }

    private long messages(ActiveMQQueue queue) throws Exception {
        return broker.getDestination(queue).getDestinationStatistics().getMessages().getCount();
    }

    private static XATransactionId xid(int branch) {
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(1);
        xid.setGlobalTransactionId(new byte[] {(byte) branch, 5});
        xid.setBranchQualifier(new byte[] {(byte) branch});
        return xid;
    }
}
