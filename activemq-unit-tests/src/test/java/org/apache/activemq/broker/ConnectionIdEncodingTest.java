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

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.region.Queue;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ConnectionError;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.store.PersistenceAdapter;
import org.apache.activemq.store.kahadb.FilteredKahaDBPersistenceAdapter;
import org.apache.activemq.store.kahadb.KahaDBPersistenceAdapter;
import org.apache.activemq.store.kahadb.MultiKahaDBPersistenceAdapter;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.IOHelper;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.experimental.categories.Category;

/**
 * The stores write the connection id of a local transaction in UTF-8. A string with half of a
 * surrogate pair has no UTF-8 form, it is written with a '?' instead, as another connection id can
 * have it. So a connection id has to have a UTF-8 form.
 */
@Category(ParallelTest.class)
public class ConnectionIdEncodingTest extends BrokerRestartTestSupport {

    private static final ActiveMQQueue QUEUE = new ActiveMQQueue("test");
    private static final String HIGH = "\uD83D";
    private static final String LOW = "\uDE00";
    // Ids without a UTF-8 form, each after an id that the stores would write the same way.
    private static final String[][] SAME_IN_UTF8 = {
        {"id ?", "id " + HIGH}, {"id ?", "id " + LOW}, {"? id", LOW + " id"}, {"id ?? id", "id " + LOW + HIGH + " id"}};
    // Ids that look alike or are equal after a conversion that the stores do not do.
    private static final String[][] DIFFERENT_IN_UTF8 = {
        {"id ?", "id �"}, {"id ??", "id " + HIGH + LOW}, {"é", "é"}, {"id", "ID"}, {"id", "id "},
        {"id", "id\u0000"}, {"", "?"}, {"￾", "￿"}};

    private boolean multiKahaDB = true;
    private File storeDirectory = new File(IOHelper.getDefaultDataDirectory(), "ConnectionIdEncodingTest");

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        broker.setPersistent(true);
        broker.setPersistenceAdapter(createStore());
    }

    private PersistenceAdapter createStore() {
        if (!multiKahaDB) {
            var store = new KahaDBPersistenceAdapter();
            store.setDirectory(storeDirectory);
            return store;
        }
        var all = new FilteredKahaDBPersistenceAdapter();
        all.setPersistenceAdapter(new KahaDBPersistenceAdapter());
        var store = new MultiKahaDBPersistenceAdapter();
        // before the stores are set, which get their directories from it
        store.setDirectory(storeDirectory);
        store.setFilteredPersistenceAdapters(List.of(all));
        return store;
    }

    private void useKahaDB() throws Exception {
        multiKahaDB = false;
        storeDirectory = new File(IOHelper.getDefaultDataDirectory(), "ConnectionIdEncodingTest-KahaDB");
        stopBroker();
        broker.setDeleteAllMessagesOnStartup(true);
        broker.start();
    }

    public void testRollbackOnOtherConnection() throws Exception {
        for (String[] ids : SAME_IN_UTF8) {
            var first = new Client(ids[0]);
            first.beginAndSend();

            boolean refused = finishWith(ids[1], false);
            first.commit();

            assertMessagesAfterRestart(1);
            assertTrue("the connection is refused", refused);
        }
    }

    public void testCommitOnOtherConnection() throws Exception {
        for (String[] ids : SAME_IN_UTF8) {
            var first = new Client(ids[0]);
            first.beginAndSend();

            boolean refused = finishWith(ids[1], true);
            first.rollback();

            // The message of the other connection, when it was not refused.
            assertMessagesAfterRestart(refused ? 0 : 1);
            assertTrue("the connection is refused", refused);
        }
    }

    public void testCommitOnOtherConnectionInTheRecovery() throws Exception {
        assertNotCommittedByTheRecovery();
    }

    public void testCommitOnOtherConnectionInTheRecoveryOfKahaDB() throws Exception {
        useKahaDB();
        assertNotCommittedByTheRecovery();
    }

    private void assertNotCommittedByTheRecovery() throws Exception {
        for (String[] ids : SAME_IN_UTF8) {
            var first = new Client(ids[0]);
            first.beginAndSend();
            boolean refused = finishWith(ids[1], true);

            assertEquals(refused ? 0 : 1, messagesAfterRestartFromTheJournal());
            assertTrue("the connection is refused", refused);
        }
    }

    /** The stores keep the transactions of two accepted ids apart, with the same number in both. */
    public void testAcceptedIdsHaveTransactionsOfTheirOwn() throws Exception {
        for (String[] ids : DIFFERENT_IN_UTF8) {
            for (boolean commitFirst : new boolean[] {true, false}) {
                var first = new Client(ids[0]);
                var second = new Client(ids[1]);
                first.beginAndSend();
                second.beginAndSend(2);
                if (commitFirst) {
                    second.rollback();
                    first.commit();
                } else {
                    first.rollback();
                    second.commit();
                }
                assertMessagesAfterRestart(commitFirst ? 1 : 2);
            }
        }
    }

    public void testAcceptedIdsHaveTransactionsOfTheirOwnInTheRecovery() throws Exception {
        assertKeptApartByTheRecovery();
    }

    public void testAcceptedIdsHaveTransactionsOfTheirOwnInTheRecoveryOfKahaDB() throws Exception {
        useKahaDB();
        assertKeptApartByTheRecovery();
    }

    private void assertKeptApartByTheRecovery() throws Exception {
        for (String[] ids : DIFFERENT_IN_UTF8) {
            var first = new Client(ids[0]);
            var second = new Client(ids[1]);
            first.beginAndSend();
            second.beginAndSend(2);
            second.commit();

            assertEquals("only the transaction that was committed", 2, messagesAfterRestartFromTheJournal());
        }
    }

    /** The other half of the pair is missing or comes first, or there is no id at all. */
    public void testIdWithoutUtf8FormIsRefused() throws Exception {
        for (String id : new String[] {HIGH, LOW, LOW + HIGH, HIGH + HIGH + LOW, "id " + HIGH, HIGH + " id", "id" + LOW + "id", null}) {
            assertRefused(new ConnectionId(id));
        }
        assertRefused(null);
        assertEquals(0, broker.getRegionBroker().getClients().length);
        assertEquals(0, ((RegionBroker) broker.getRegionBroker()).getConnectionStates().size());
    }

    private void assertRefused(ConnectionId connectionId) throws Exception {
        var info = createConnectionInfo();
        info.setConnectionId(connectionId);
        try {
            createConnection().request(info);
        } catch (Exception e) {
            assertEquals("Invalid connection id.", e.getMessage());
            return;
        }
        fail("should be refused");
    }

    public void testIdWithUtf8FormIsAccepted() throws Exception {
        var ids = List.of("id", "?", "", "id \u0000", "é", "é", "漢字", HIGH + LOW, "�", "￾", "￿");
        for (String id : ids) {
            new Client(id).beginAndSend();
        }
        assertEquals(ids.size(), broker.getRegionBroker().getClients().length);
    }

    /** The id also comes over the network as it is. */
    public void testClientOverTheNetworkIsRefused() throws Exception {
        var connector = broker.addConnector("tcp://localhost:0");
        broker.startTransportConnector(connector);
        try (var connection = createConnection(connector, "id " + HIGH)) {
            connection.start();
            fail("should be refused");
        } catch (JMSException e) {
            assertEquals("Invalid connection id.", e.getMessage());
        }
        try (var connection = createConnection(connector, "id " + HIGH + LOW)) {
            connection.start();
        }
    }

    private static Connection createConnection(TransportConnector connector, String idPrefix) throws Exception {
        var factory = new ActiveMQConnectionFactory(connector.getPublishableConnectString());
        factory.setConnectionIDPrefix(idPrefix);
        return factory.createConnection();
    }

    /** Nothing is kept of the refused connect, and the connection can go on with another id. */
    public void testConnectAfterRefusedConnect() throws Exception {
        var connection = createConnection();
        var info = createConnectionInfo();
        var valid = info.getConnectionId();
        for (int i = 0; i < 3; i++) {
            info.setConnectionId(new ConnectionId("id " + HIGH));
            try {
                connection.request(info);
                fail("should be refused");
            } catch (Exception e) {
                assertEquals("Invalid connection id.", e.getMessage());
            }
        }
        assertEquals(0, ((RegionBroker) broker.getRegionBroker()).getConnectionStates().size());

        info.setConnectionId(valid);
        connection.request(info);
        connection.request(createSessionInfo(info));
        assertEquals(1, broker.getRegionBroker().getClients().length);
    }

    /** A connect that asks for no response is answered with the error as well. */
    public void testConnectWithoutResponseIsRefused() throws Exception {
        var connection = createConnection();
        var info = createConnectionInfo();
        info.setConnectionId(new ConnectionId("id " + HIGH));
        connection.send(info);

        Object received;
        do {
            received = connection.getDispatchQueue().poll(10, TimeUnit.SECONDS);
        } while (received != null && !(received instanceof ConnectionError));
        assertNotNull("answered", received);
        assertEquals("Invalid connection id.", ((ConnectionError) received).getException().getMessage());
        assertEquals(0, ((RegionBroker) broker.getRegionBroker()).getConnectionStates().size());
    }

    /** The warning does not show the id as the one that the stores would have made of it, and comes once for a connection. */
    public void testWarning() throws Exception {
        var warnings = new CopyOnWriteArrayList<String>();
        var appender = new AbstractAppender("captureWarnings", null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
                    warnings.add(event.getMessage().getFormattedMessage());
                }
            }
        };
        appender.start();
        var logger = (Logger) LogManager.getLogger(TransportConnection.class);
        logger.addAppender(appender);
        try {
            var connection = createConnection();
            for (int i = 0; i < 6; i++) {
                // A command of its own each time, the connection does not copy it.
                var info = createConnectionInfo();
                info.setConnectionId(new ConnectionId("id " + LOW + " " + HIGH + LOW + " " + HIGH));
                info.setClientId("client " + HIGH);
                if (i % 2 == 1) {
                    connection.send(info);
                    continue;
                }
                try {
                    connection.request(info);
                    fail("should be refused");
                } catch (Exception expected) {
                }
            }
            // the connects without a response are handled by another thread
            for (int errors = 0; errors < 3; ) {
                Object received = connection.getDispatchQueue().poll(10, TimeUnit.SECONDS);
                assertNotNull("answered", received);
                if (received instanceof ConnectionError) {
                    errors++;
                }
            }
        } finally {
            logger.removeAppender(appender);
        }
        assertEquals("one warning, got: " + warnings, 1, warnings.size());
        String warning = warnings.get(0);
        assertTrue(warning, warning.contains("Refused connection id \\uDE00 " + HIGH + LOW + " \\uD83D:"));
        assertTrue(warning, warning.contains("Client id: client \\uD83D,"));
    }

    private boolean finishWith(String connectionId, boolean commit) throws Exception {
        Client other;
        try {
            other = new Client(connectionId);
        } catch (Exception expected) {
            return true;
        }
        other.beginAndSend();
        if (commit) {
            other.commit();
        } else {
            other.rollback();
        }
        return false;
    }

    private void assertMessagesAfterRestart(long expected) throws Exception {
        restartBroker();
        assertEquals(expected, messages());
        ((Queue) broker.getDestination(QUEUE)).purge();
    }

    /**
     * As after a crash: the open transactions are not rolled back, and the stores have only their
     * journals to read.
     */
    private long messagesAfterRestartFromTheJournal() throws Exception {
        File copy = new File(storeDirectory.getParentFile(), storeDirectory.getName() + "-copy");
        IOHelper.deleteFile(copy);
        int journals = 0;
        try (var files = Files.walk(storeDirectory.toPath())) {
            for (var file : (Iterable<Path>) files.filter(f -> f.getFileName().toString().endsWith(".log"))::iterator) {
                var target = copy.toPath().resolve(storeDirectory.toPath().relativize(file));
                Files.createDirectories(target.getParent());
                Files.copy(file, target);
                journals++;
            }
        }
        // the store of the queue, and for MultiKahaDB the store of its transactions
        assertEquals(multiKahaDB ? 2 : 1, journals);
        broker.stop();
        broker.waitUntilStopped();

        File original = storeDirectory;
        storeDirectory = copy;
        broker = createRestartedBroker();
        broker.start();
        broker.waitUntilStarted();
        long recovered = messages();

        // go on with an empty store in the first directory
        broker.stop();
        broker.waitUntilStopped();
        storeDirectory = original;
        broker = createRestartedBroker();
        broker.setDeleteAllMessagesOnStartup(true);
        broker.start();
        broker.waitUntilStarted();
        return recovered;
    }

    private long messages() throws Exception {
        return broker.getDestination(QUEUE).getDestinationStatistics().getMessages().getCount();
    }

    /** A connection with a transaction of the number 1. */
    private class Client {
        private final StubConnection connection = createConnection();
        private final ConnectionInfo info = new ConnectionInfo();
        private final LocalTransactionId txid;
        private final SessionInfo session;
        private final ProducerInfo producer;

        Client(String connectionId) throws Exception {
            info.setConnectionId(new ConnectionId(connectionId));
            info.setClientId("client " + connectionId);
            txid = new LocalTransactionId(info.getConnectionId(), 1);
            connection.request(info);
            session = createSessionInfo(info);
            connection.request(session);
            producer = createProducerInfo(session);
            connection.request(producer);
        }

        void beginAndSend() throws Exception {
            beginAndSend(1);
        }

        void beginAndSend(int messages) throws Exception {
            connection.request(createBeginTransaction(info, txid));
            for (int i = 0; i < messages; i++) {
                var message = createMessage(producer, QUEUE);
                message.setPersistent(true);
                message.setTransactionId(txid);
                connection.request(message);
            }
        }

        void commit() throws Exception {
            connection.request(createCommitTransaction1Phase(info, txid));
        }

        void rollback() throws Exception {
            connection.request(createRollbackTransaction(info, txid));
        }
    }
}
