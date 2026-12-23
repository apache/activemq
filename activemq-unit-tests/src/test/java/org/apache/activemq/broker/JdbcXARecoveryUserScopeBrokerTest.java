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

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.store.jdbc.DataSourceServiceSupport;
import org.apache.activemq.store.jdbc.JDBCPersistenceAdapter;
import org.apache.activemq.store.jdbc.Statements;
import org.apache.activemq.util.IOHelper;
import org.apache.derby.jdbc.EmbeddedXADataSource;
import org.junit.experimental.categories.Category;
import org.apache.activemq.test.annotations.ParallelTest;

/**
 * The user scoping tests on the JDBC store, which records the owner of a prepared branch in
 * the optional XID_OWNER column of its message and ack rows.
 */
@Category(ParallelTest.class)
public class JdbcXARecoveryUserScopeBrokerTest extends XARecoveryUserScopeBrokerTest {

    protected EmbeddedXADataSource dataSource;
    private boolean createTablesOnStartup = true;
    private boolean olderBroker;

    @Override
    protected void setUp() throws Exception {
        System.setProperty("derby.system.home", new File(IOHelper.getDefaultDataDirectory()).getCanonicalPath());
        dataSource = newDataSource();
        super.setUp();
    }

    @Override
    protected void tearDown() throws Exception {
        super.tearDown();
        DataSourceServiceSupport.shutdownDefaultDataSource(dataSource);
    }

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        broker.setAdvisorySupport(false);
        JDBCPersistenceAdapter jdbc = new JDBCPersistenceAdapter();
        jdbc.setDataSource(dataSource);
        jdbc.setCreateTablesOnStartup(createTablesOnStartup);
        configureStatements(jdbc.getStatements());
        if (olderBroker) {
            // it neither reads nor writes the owner, as when it does not find the column
            jdbc.getStatements().setXidOwnerColumnCheckStatements(new String[] {"SELECT NO_SUCH_COLUMN FROM ACTIVEMQ_MSGS"});
        }
        broker.setPersistenceAdapter(jdbc);
    }

    /** The column types of the tables. */
    protected void configureStatements(Statements statements) {
    }

    protected String databaseName() {
        return "derbyDbXaUserScope";
    }

    @Override
    protected void restartBroker() throws Exception {
        restartBroker(null);
    }

    @Override
    protected ActiveMQDestination createDestination() {
        // several message rows in one branch
        return new ActiveMQQueue("TEST,TEST.OTHER");
    }

    public void testOwnerColumnIsOptional() throws Exception {
        // a schema created outside the broker may not have the column
        restartBroker(() -> {
            try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
                statement.execute("ALTER TABLE ACTIVEMQ_MSGS DROP COLUMN XID_OWNER");
                statement.execute("ALTER TABLE ACTIVEMQ_ACKS DROP COLUMN XID_OWNER");
            }
            createTablesOnStartup = false;
        });

        var tom = connectionForUser("tom");
        var tomXid = prepare(tom, lastConnectionInfo);

        restartBroker();

        // without the column the owner is not recorded, so the recovered branch is not scoped
        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;
        assertEquals("any user sees the recovered branch", 1, recoverCount(bob, bobInfo));
        var tomAgain = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        assertEquals("tom sees the recovered branch", 1, recoverCount(tomAgain, tomInfo));
        tomAgain.request(createCommitTransaction2Phase(tomInfo, tomXid));
        assertEquals(0, recoverCount(tomAgain, tomInfo));
    }

    public void testOwnerOfAnEarlierBranchAfterADowngrade() throws Exception {
        checkOwnerOfAnEarlierBranch(false);
    }

    public void testOwnerOfAnEarlierBranchCompletedByAnOlderBroker() throws Exception {
        checkOwnerOfAnEarlierBranch(true);
    }

    /**
     * A row can be used by one branch after the other: an acknowledged message that is delivered
     * again after a rollback, and a durable subscription. An older broker does not change the
     * owner that is already there, which is the one of the earlier branch.
     */
    private void checkOwnerOfAnEarlierBranch(boolean completedByOlderBroker) throws Exception {
        var queue = new ActiveMQQueue("EARLIER.QUEUE");
        var topic = new ActiveMQTopic("EARLIER.TOPIC");
        var tom = subscribe("tom", topic);
        sendTo(tom, queue, topic);
        var tomXid = prepareAcks(tom, queue);
        if (!completedByOlderBroker) {
            tom.request(createRollbackTransaction(lastConnectionInfo, tomXid));
        }

        olderBroker = true;
        restartBroker();

        if (completedByOlderBroker) {
            var tomAgain = connectionForUser("tom");
            tomAgain.request(createRollbackTransaction(lastConnectionInfo, tomXid));
        }
        var bobXid = prepareAcks(subscribe("bob", topic), queue);

        olderBroker = false;
        restartBroker();

        // the older broker has not recorded an owner, so the branch is not scoped
        for (String user : new String[] {"tom", "bob"}) {
            var connection = connectionForUser(user);
            assertEquals(user + " recovers the transaction", 1, recoverCount(connection, lastConnectionInfo));
        }
        var bob = connectionForUser("bob");
        bob.request(createCommitTransaction2Phase(lastConnectionInfo, bobXid));
        assertEquals(0, recoverCount(bob, lastConnectionInfo));
        assertEquals("the acknowledged queue message is gone", 0,
                broker.getDestination(queue).getDestinationStatistics().getMessages().getCount());
    }

    /** The owner always has the same length, so the column does not depend on the other string columns. */
    public void testOwnerColumnHoldsTheHashes() throws Exception {
        // the database can be left over from an earlier run, let the broker add the columns again
        restartBroker(() -> {
            try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
                statement.execute("ALTER TABLE ACTIVEMQ_MSGS DROP COLUMN XID_OWNER");
                statement.execute("ALTER TABLE ACTIVEMQ_ACKS DROP COLUMN XID_OWNER");
            }
        });
        var users = new String[] {"tom", "", "u".repeat(200), "\u65e5\u672c", "tom?", "tom\ud800"};
        var expected = new TreeMap<String, Integer>();
        for (String user : users) {
            var xid = prepare(connectionForUser(user), lastConnectionInfo);
            // a row for each of the two queues
            expected.put(sha256(user) + sha256(xid), 2);
        }

        var recorded = new TreeMap<String, Integer>();
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            for (String table : new String[] {"ACTIVEMQ_MSGS", "ACTIVEMQ_ACKS"}) {
                try (var columns = connection.getMetaData().getColumns(null, null, table, "XID_OWNER")) {
                    assertTrue(table, columns.next());
                    assertEquals(table, 128, columns.getInt("COLUMN_SIZE"));
                }
                try (var columns = connection.getMetaData().getColumns(null, null, table, "XID")) {
                    assertTrue(table, columns.next());
                    assertEquals(table, xidColumnSize(), columns.getInt("COLUMN_SIZE"));
                }
            }
            try (var rows = statement.executeQuery("SELECT XID_OWNER, COUNT(*) FROM ACTIVEMQ_MSGS GROUP BY XID_OWNER")) {
                while (rows.next()) {
                    recorded.put(rows.getString(1), rows.getInt(2));
                }
            }
        }
        assertEquals((Map<String, Integer>) expected, recorded);
    }

    private static String sha256(XATransactionId xid) throws Exception {
        var bytes = new ByteArrayOutputStream();
        var data = new DataOutputStream(bytes);
        data.writeInt(xid.getFormatId());
        data.writeInt(xid.getGlobalTransactionId().length);
        data.write(xid.getGlobalTransactionId());
        data.write(xid.getBranchQualifier());
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
    }

    protected int xidColumnSize() {
        return 250;
    }

    private interface WhileStopped {
        void run() throws Exception;
    }

    private void restartBroker(WhileStopped whileStopped) throws Exception {
        broker.stop();
        broker.waitUntilStopped();
        if (whileStopped != null) {
            whileStopped.run();
        }
        DataSourceServiceSupport.shutdownDefaultDataSource(dataSource);
        dataSource = newDataSource();
        broker = createRestartedBroker();
        broker.start();
    }

    private EmbeddedXADataSource newDataSource() {
        EmbeddedXADataSource dataSource = new EmbeddedXADataSource();
        dataSource.setDatabaseName(databaseName());
        dataSource.setCreateDatabase("create");
        return dataSource;
    }
}
