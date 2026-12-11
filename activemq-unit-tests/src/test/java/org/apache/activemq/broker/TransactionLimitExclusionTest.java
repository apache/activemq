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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.Connection;
import jakarta.jms.DeliveryMode;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.ResourceAllocationException;
import jakarta.jms.Session;
import jakarta.jms.XAConnection;
import jakarta.jms.XASession;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQXAConnectionFactory;
import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualDestination;
import org.apache.activemq.broker.region.virtual.VirtualDestinationInterceptor;
import org.apache.activemq.broker.region.virtual.VirtualTopic;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.TransactionId;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Test;

/**
 * Transactions the broker starts itself are counted as open transactions but are
 * never refused by the open transaction limits: prepared XA transactions recovered
 * at startup, and the local transaction a virtual topic with transactedSend uses
 * for its fan-out. Transactions that clients begin stay subject to the limits.
 */
public class TransactionLimitExclusionTest {

    private static final ActiveMQTopic VIRTUAL_TOPIC = new ActiveMQTopic("VirtualTopic.Orders");
    private static final ActiveMQQueue CONSUMER_A = new ActiveMQQueue("Consumer.A.VirtualTopic.Orders");
    private static final ActiveMQQueue CONSUMER_B = new ActiveMQQueue("Consumer.B.VirtualTopic.Orders");

    private BrokerService broker;
    private String connectUri;

    @After
    public void tearDown() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testVirtualTopicFanOutIsNotRefusedWhenLimitReached() throws Exception {
        assertFanOutNotRefusedWhenLimitReached(false);
    }

    @Test(timeout = 60000)
    public void testVirtualTopicConcurrentFanOutIsNotRefusedWhenLimitReached() throws Exception {
        assertFanOutNotRefusedWhenLimitReached(true);
    }

    @Test(timeout = 60000)
    public void testVirtualTopicFanOutIsNotRefusedWhenTransactionsAreNotPermitted() throws Exception {
        startVirtualTopicBroker(false);
        broker.setMaxOpenLocalTransactionsPerConnection(0);
        broker.setMaxOpenTransactions(0);

        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(connectUri);
        Connection consumers = factory.createConnection();
        Connection publisher = factory.createConnection();
        try {
            consumers.start();
            publisher.start();
            Session consumerSession = consumers.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageConsumer a = consumerSession.createConsumer(CONSUMER_A);
            MessageConsumer b = consumerSession.createConsumer(CONSUMER_B);

            Session publisherSession = publisher.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = publisherSession.createProducer(VIRTUAL_TOPIC);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            producer.send(publisherSession.createTextMessage("order"));

            assertNotNull(a.receive(5000));
            assertNotNull(b.receive(5000));
            assertEquals(0, broker.getCurrentOpenTransactionCount());
        } finally {
            publisher.close();
            consumers.close();
        }
    }

    private void assertFanOutNotRefusedWhenLimitReached(boolean concurrentSend) throws Exception {
        CommitCountRecorder recorder = new CommitCountRecorder();
        startVirtualTopicBroker(concurrentSend, recorder);
        broker.setMaxOpenTransactions(1);

        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(connectUri);
        Connection consumers = factory.createConnection();
        Connection holder = factory.createConnection();
        Connection publisher = factory.createConnection();
        try {
            consumers.start();
            holder.start();
            publisher.start();
            Session consumerSession = consumers.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageConsumer a = consumerSession.createConsumer(CONSUMER_A);
            MessageConsumer b = consumerSession.createConsumer(CONSUMER_B);

            // A client transaction takes the only slot.
            Session holderSession = holder.createSession(true, Session.SESSION_TRANSACTED);
            holderSession.createProducer(new ActiveMQQueue("HOLDER")).send(holderSession.createTextMessage("hold"));
            assertTrue(Wait.waitFor(() -> broker.getCurrentOpenTransactionCount() == 1, 5000));

            // A non-transacted publish still fans out under the broker's own transaction.
            Session publisherSession = publisher.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = publisherSession.createProducer(VIRTUAL_TOPIC);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            producer.send(publisherSession.createTextMessage("order"));

            assertNotNull(a.receive(5000));
            assertNotNull(b.receive(5000));
            assertEquals("the fan-out transaction is counted while it is open", 2, recorder.highest.get());
            assertEquals(1, broker.getCurrentOpenTransactionCount());

            holderSession.commit();
            assertEquals(0, broker.getCurrentOpenTransactionCount());
        } finally {
            publisher.close();
            holder.close();
            consumers.close();
        }
    }

    @Test(timeout = 60000)
    public void testInternalTransactionDoesNotExcludeClientBegins() throws Exception {
        startVirtualTopicBroker(false);
        broker.setMaxOpenTransactions(1);

        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(connectUri);
        Connection consumers = factory.createConnection();
        Connection holder = factory.createConnection();
        ActiveMQConnection publisher = (ActiveMQConnection) factory.createConnection();
        try {
            consumers.start();
            holder.start();
            publisher.start();
            Session consumerSession = consumers.createSession(false, Session.AUTO_ACKNOWLEDGE);
            consumerSession.createConsumer(CONSUMER_A);
            consumerSession.createConsumer(CONSUMER_B);

            Session holderSession = holder.createSession(true, Session.SESSION_TRANSACTED);
            holderSession.createProducer(new ActiveMQQueue("HOLDER")).send(holderSession.createTextMessage("hold"));
            assertTrue(Wait.waitFor(() -> broker.getCurrentOpenTransactionCount() == 1, 5000));

            Session publisherSession = publisher.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = publisherSession.createProducer(VIRTUAL_TOPIC);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            for (int i = 0; i < 5; i++) {
                producer.send(publisherSession.createTextMessage("order " + i));
            }

            // The publisher's own connection must not have inherited the exclusion.
            ConnectionId connectionId = publisher.getConnectionInfo().getConnectionId();
            TransactionId clientTx = new LocalTransactionId(connectionId, 1000);
            assertThrows(ResourceAllocationException.class, () -> publisher.syncSendPacket(
                    new TransactionInfo(connectionId, clientTx, TransactionInfo.BEGIN)));
            assertEquals(1, broker.getCurrentOpenTransactionCount());
        } finally {
            publisher.close();
            holder.close();
            consumers.close();
        }
    }

    @Test(timeout = 60000)
    public void testTransactedPublishJoinsClientTransaction() throws Exception {
        startVirtualTopicBroker(false);

        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(connectUri);
        Connection consumers = factory.createConnection();
        Connection publisher = factory.createConnection();
        try {
            consumers.start();
            publisher.start();
            Session consumerSession = consumers.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageConsumer a = consumerSession.createConsumer(CONSUMER_A);
            MessageConsumer b = consumerSession.createConsumer(CONSUMER_B);

            Session session = publisher.createSession(true, Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(VIRTUAL_TOPIC);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);

            // The copies join the client's transaction: nothing is delivered before commit.
            producer.send(session.createTextMessage("committed"));
            assertTrue(Wait.waitFor(() -> broker.getCurrentOpenTransactionCount() == 1, 5000));
            assertNull(a.receive(500));
            assertNull(b.receive(500));
            session.commit();
            assertNotNull(a.receive(5000));
            assertNotNull(b.receive(5000));

            producer.send(session.createTextMessage("rolled back"));
            session.rollback();
            assertNull(a.receive(500));
            assertNull(b.receive(500));
            assertEquals(0, broker.getCurrentOpenTransactionCount());
        } finally {
            publisher.close();
            consumers.close();
        }
    }

    @Test(timeout = 90000)
    public void testRecoveredPreparedTransactionsAreNotRefusedPastLoweredLimit() throws Exception {
        File dataDirectory = new File("target/transaction-limit-exclusion");
        startPersistentBroker(dataDirectory, true, BrokerService.OPEN_TRANSACTION_LIMIT_DISABLED);
        try (XAConnection connection = new ActiveMQXAConnectionFactory(connectUri).createXAConnection()) {
            connection.start();
            XASession session = connection.createXASession();
            XAResource resource = session.getXAResource();
            MessageProducer producer = session.createProducer(new ActiveMQQueue("PREPARED"));
            for (int i = 0; i < 2; i++) {
                XATransactionId xid = xid(i);
                resource.start(xid, XAResource.TMNOFLAGS);
                producer.send(session.createTextMessage("prepared " + i));
                resource.end(xid, XAResource.TMSUCCESS);
                assertEquals(XAResource.XA_OK, resource.prepare(xid));
            }
        }
        assertEquals(2, broker.getCurrentOpenTransactionCount());
        broker.stop();
        broker.waitUntilStopped();

        // Restart with a limit that permits no client transactions at all.
        startPersistentBroker(dataDirectory, false, 0);
        assertEquals(2, broker.getCurrentOpenTransactionCount());

        try (XAConnection connection = new ActiveMQXAConnectionFactory(connectUri).createXAConnection()) {
            connection.start();
            XAResource resource = connection.createXASession().getXAResource();
            Xid[] recovered = resource.recover(XAResource.TMSTARTRSCAN);
            assertEquals(2, recovered.length);
            for (Xid xid : recovered) {
                resource.commit(xid, false);
            }
        }
        assertEquals(0, broker.getCurrentOpenTransactionCount());
    }

    private void startVirtualTopicBroker(boolean concurrentSend, BrokerPlugin... plugins) throws Exception {
        VirtualTopic virtualTopic = new VirtualTopic();
        virtualTopic.setName("VirtualTopic.>");
        virtualTopic.setTransactedSend(true);
        virtualTopic.setConcurrentSend(concurrentSend);
        VirtualDestinationInterceptor interceptor = new VirtualDestinationInterceptor();
        interceptor.setVirtualDestinations(new VirtualDestination[] {virtualTopic});

        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setDestinationInterceptors(new DestinationInterceptor[] {interceptor});
        if (plugins.length > 0) {
            broker.setPlugins(plugins);
        }
        broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        connectUri = broker.getTransportConnectors().get(0).getPublishableConnectString();
    }

    private void startPersistentBroker(File dataDirectory, boolean deleteAll, int maxOpenTransactions) throws Exception {
        broker = new BrokerService();
        broker.setUseJmx(false);
        broker.setDataDirectoryFile(dataDirectory);
        broker.setDeleteAllMessagesOnStartup(deleteAll);
        broker.setMaxOpenTransactions(maxOpenTransactions);
        broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        connectUri = broker.getTransportConnectors().get(0).getPublishableConnectString();
    }

    private static XATransactionId xid(int n) {
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(1);
        xid.setGlobalTransactionId(new byte[] {(byte) n, 1});
        xid.setBranchQualifier(new byte[] {(byte) n, 2});
        return xid;
    }

    /** Records the highest open transaction count seen as a transaction commits. */
    private static final class CommitCountRecorder extends BrokerPluginSupport {
        final AtomicInteger highest = new AtomicInteger();

        @Override
        public void commitTransaction(ConnectionContext context, TransactionId xid, boolean onePhase) throws Exception {
            highest.accumulateAndGet(getBrokerService().getCurrentOpenTransactionCount(), Math::max);
            super.commitTransaction(context, xid, onePhase);
        }
    }
}
