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
import java.security.MessageDigest;
import java.security.Principal;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.transaction.xa.XAException;

import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.DataArrayResponse;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.security.SecurityContext;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.experimental.categories.Category;
import org.apache.activemq.test.annotations.ParallelTest;

/**
 * When scopeXaTransactionsByUser is enabled, recovery and completion of prepared XA
 * transactions are limited to the user that prepared them. A prepared branch outlives its
 * connection and is resumable by a later connection from the same user, including across a
 * broker restart, while a different user neither sees it nor can complete it: commit,
 * rollback and forget report XAER_NOTA. On a broker without authentication every connection has
 * access to every branch, whatever user name it sends, and a branch with no recorded owner is
 * not scoped. Subclasses run these tests on the other stores.
 */
@Category(ParallelTest.class)
public class XARecoveryUserScopeBrokerTest extends BrokerRestartTestSupport {

    protected ConnectionInfo lastConnectionInfo;
    private SessionInfo lastSessionInfo;
    private ConsumerInfo durable;
    /** Takes effect with the next start of the broker. */
    protected boolean authentication = true;

    /** Authenticates every connection as the user that it names. */
    static class AuthenticateAnyUserPlugin implements BrokerPlugin {
        @Override
        public Broker installPlugin(Broker broker) {
            return new BrokerFilter(broker) {
                @Override
                public void addConnection(ConnectionContext context, ConnectionInfo info) throws Exception {
                    context.setSecurityContext(new SecurityContext(info.getUserName()) {
                        @Override
                        public Set<Principal> getPrincipals() {
                            return Set.of();
                        }
                    });
                    super.addConnection(context, info);
                }
            };
        }
    }

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        if (authentication) {
            broker.setPlugins(new BrokerPlugin[] {new AuthenticateAnyUserPlugin()});
        }
        broker.setScopeXaTransactionsByUser(true);
        broker.setPersistent(true);
    }

    /** The destination the prepared branches send to. */
    protected ActiveMQDestination createDestination() {
        return new ActiveMQQueue("TEST");
    }

    public void testRecoverIsScopedToUser() throws Exception {
        var tom = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        prepare(tom, tomInfo);
        prepare(tom, tomInfo);

        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;
        prepare(bob, bobInfo);

        assertEquals("tom sees only his prepared transactions", 2, recoverCount(tom, tomInfo));
        assertEquals("bob sees only his prepared transactions", 1, recoverCount(bob, bobInfo));
    }

    public void testForeignTransactionCannotBeCompleted() throws Exception {
        var tom = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        var tomXid = prepare(tom, tomInfo);

        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;
        assertUnknownTransaction("bob commits tom's transaction",
                () -> bob.request(createCommitTransaction2Phase(bobInfo, tomXid)));
        assertUnknownTransaction("bob rolls back tom's transaction",
                () -> bob.request(createRollbackTransaction(bobInfo, tomXid)));
        assertUnknownTransaction("bob forgets tom's transaction",
                () -> bob.request(new TransactionInfo(bobInfo.getConnectionId(), tomXid, TransactionInfo.FORGET)));

        // tom's branch is untouched and he can still complete it himself
        assertEquals(1, recoverCount(tom, tomInfo));
        tom.request(createCommitTransaction2Phase(tomInfo, tomXid));
        assertEquals(0, recoverCount(tom, tomInfo));
        assertMessagesOnDestination(1);
    }

    public void testScopingSurvivesRestart() throws Exception {
        var tom = connectionForUser("tom");
        var tomXid = prepare(tom, lastConnectionInfo);
        var bob = connectionForUser("bob");
        var bobXid = prepare(bob, lastConnectionInfo);

        restartBroker();

        // each user reconnects with a new connection id and recovers only his own branch
        var tomAgain = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        var bobAgain = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;
        assertEquals("tom recovers his branch after restart", 1, recoverCount(tomAgain, tomInfo));
        assertEquals("bob recovers his branch after restart", 1, recoverCount(bobAgain, bobInfo));
        assertUnknownTransaction("bob commits tom's recovered transaction",
                () -> bobAgain.request(createCommitTransaction2Phase(bobInfo, tomXid)));
        assertUnknownTransaction("tom rolls back bob's recovered transaction",
                () -> tomAgain.request(createRollbackTransaction(tomInfo, bobXid)));

        // and each settles his own
        tomAgain.request(createCommitTransaction2Phase(tomInfo, tomXid));
        bobAgain.request(createRollbackTransaction(bobInfo, bobXid));
        assertEquals(0, recoverCount(tomAgain, tomInfo));
        assertEquals(0, recoverCount(bobAgain, bobInfo));
        assertMessagesOnDestination(1);
    }

    public void testPreparedAcksKeepTheirOwnerAcrossRestart() throws Exception {
        var queue = new ActiveMQQueue("ACKS.QUEUE");
        var topic = new ActiveMQTopic("ACKS.TOPIC");

        var tom = subscribe("tom", topic);
        sendTo(tom, queue, topic);
        var txid = prepareAcks(tom, queue);

        restartBroker();

        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;
        assertEquals("bob does not see tom's prepared acks", 0, recoverCount(bob, bobInfo));
        assertUnknownTransaction("bob commits tom's prepared acks",
                () -> bob.request(createCommitTransaction2Phase(bobInfo, txid)));

        var tomAgain = connectionForUser("tom");
        var tomAgainInfo = lastConnectionInfo;
        assertEquals("tom recovers his prepared acks", 1, recoverCount(tomAgain, tomAgainInfo));
        tomAgain.request(createCommitTransaction2Phase(tomAgainInfo, txid));
        assertEquals(0, recoverCount(tomAgain, tomAgainInfo));
        assertEquals("the acknowledged queue message is gone", 0,
                broker.getDestination(queue).getDestinationStatistics().getMessages().getCount());
    }

    /** The user names are what the clients are configured with, the broker has not checked them. */
    public void testUserNamesDoNotMatterWithoutAuthentication() throws Exception {
        authentication = false;
        restartBroker();

        var tom = connectionForUser("tom");
        var committed = prepare(tom, lastConnectionInfo);
        var rolledBack = prepare(tom, lastConnectionInfo);
        var forgotten = prepare(tom, lastConnectionInfo);
        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;
        assertEquals("bob recovers the transactions", 3, recoverCount(bob, bobInfo));
        bob.request(createCommitTransaction2Phase(bobInfo, committed));
        bob.request(new TransactionInfo(bobInfo.getConnectionId(), forgotten, TransactionInfo.FORGET));

        restartBroker();

        for (String user : new String[] {"tom", null}) {
            var connection = connectionForUser(user);
            assertEquals(user + " recovers the transaction", 1, recoverCount(connection, lastConnectionInfo));
        }
        var bobAgain = connectionForUser("bob");
        assertEquals("bob recovers the transaction", 1, recoverCount(bobAgain, lastConnectionInfo));
        bobAgain.request(createRollbackTransaction(lastConnectionInfo, rolledBack));
        assertEquals(0, recoverCount(bobAgain, lastConnectionInfo));
        assertEquals(0, broker.getAdminView().getInvalidXATransactionOwnerIdCount());
        assertMessagesOnDestination(1);
    }

    /** Nobody could complete the prepared branches otherwise. */
    public void testAuthenticationIsTurnedOff() throws Exception {
        var xid = prepare(connectionForUser("tom"), lastConnectionInfo);

        authentication = false;
        restartBroker();

        for (String user : new String[] {null, "tom", "bob"}) {
            var connection = connectionForUser(user);
            assertEquals(user + " recovers the transaction", 1, recoverCount(connection, lastConnectionInfo));
        }
        var bob = connectionForUser("bob");
        bob.request(createCommitTransaction2Phase(lastConnectionInfo, xid));
        assertEquals(0, recoverCount(bob, lastConnectionInfo));
        assertMessagesOnDestination(1);
    }

    /** The user name of a branch from before was not checked, so it does not make anybody the owner. */
    public void testAuthenticationIsTurnedOn() throws Exception {
        authentication = false;
        restartBroker();
        var xid = prepare(connectionForUser("tom"), lastConnectionInfo);

        authentication = true;
        restartBroker();

        var bob = connectionForUser("bob");
        assertEquals("bob recovers the transaction", 1, recoverCount(bob, lastConnectionInfo));
        bob.request(createCommitTransaction2Phase(lastConnectionInfo, xid));
        assertEquals(0, recoverCount(bob, lastConnectionInfo));
        assertMessagesOnDestination(1);
    }

    /** The login modules accept the connection and no user is known. */
    public void testUnknownUserWorksWhenEnabled() throws Exception {
        var anon = connectionForUser(null);
        var anonInfo = lastConnectionInfo;
        var xid = prepare(anon, anonInfo);

        assertEquals("a null-owner branch is still recoverable", 1, recoverCount(anon, anonInfo));
        anon.request(createCommitTransaction2Phase(anonInfo, xid));
        assertEquals(0, recoverCount(anon, anonInfo));
    }

    public void testBranchWithoutOwnerIsNotScoped() throws Exception {
        var anon = connectionForUser(null);
        var xid = prepare(anon, lastConnectionInfo);

        var tom = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        assertEquals("a named user sees a branch with no recorded owner", 1, recoverCount(tom, tomInfo));
        tom.request(createCommitTransaction2Phase(tomInfo, xid));
        assertEquals(0, recoverCount(tom, tomInfo));
    }

    public void testForeignAccessIsCountedAndWarnedOnce() throws Exception {
        var adminView = broker.getAdminView();
        var tom = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        var tomXid = prepare(tom, tomInfo);
        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;

        var warnings = captureWarnings(() -> {
            assertUnknownTransaction("commit", () -> bob.request(createCommitTransaction2Phase(bobInfo, tomXid)));
            assertUnknownTransaction("rollback", () -> bob.request(createRollbackTransaction(bobInfo, tomXid)));
            assertUnknownTransaction("forget",
                    () -> bob.request(new TransactionInfo(bobInfo.getConnectionId(), tomXid, TransactionInfo.FORGET)));
        });
        assertEquals("every refusal is counted", 3, adminView.getInvalidXATransactionOwnerIdCount());
        assertEquals("one warning per connection, got: " + warnings, 1, warnings.size());
        for (String detail : List.of(tomXid.toString(), "belongs to user tom", "User: bob",
                bobInfo.getConnectionId().getValue(), "vm://")) {
            assertTrue(detail + " missing in: " + warnings, warnings.get(0).contains(detail));
        }

        var bobAgain = connectionForUser("bob");
        var bobAgainInfo = lastConnectionInfo;
        assertEquals("the next connection gets its own warning", 1, captureWarnings(
                () -> assertUnknownTransaction("commit",
                        () -> bobAgain.request(createCommitTransaction2Phase(bobAgainInfo, tomXid)))).size());

        adminView.resetStatistics();
        assertEquals(0, adminView.getInvalidXATransactionOwnerIdCount());
        adminView.disableStatistics();
        assertUnknownTransaction("commit", () -> bob.request(createCommitTransaction2Phase(bobInfo, tomXid)));
        assertEquals("not counted while disabled", 0, adminView.getInvalidXATransactionOwnerIdCount());
        adminView.enableStatistics();
        assertUnknownTransaction("commit", () -> bob.request(createCommitTransaction2Phase(bobInfo, tomXid)));
        assertEquals(1, adminView.getInvalidXATransactionOwnerIdCount());
    }

    /** A branch that is not prepared yet has an owner as well. */
    public void testSendIntoForeignTransactionIsCounted() throws Exception {
        var tom = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        var tomSession = createSessionInfo(tomInfo);
        tom.request(tomSession);
        var tomXid = createXATransaction(tomSession);
        tom.request(createBeginTransaction(tomInfo, tomXid));

        var bob = connectionForUser("bob");
        var bobSession = createSessionInfo(lastConnectionInfo);
        bob.request(bobSession);
        var bobProducer = createProducerInfo(bobSession);
        bob.request(bobProducer);
        var message = createMessage(bobProducer, new ActiveMQQueue("FOREIGN.SEND"));
        message.setTransactionId(tomXid);

        assertEquals(1, captureWarnings(
                () -> assertUnknownTransaction("send", () -> bob.request(message))).size());
        assertEquals(1, broker.getAdminView().getInvalidXATransactionOwnerIdCount());
    }

    public void testPermittedAndUnknownRequestsAreNotCounted() throws Exception {
        var tom = connectionForUser("tom");
        var tomInfo = lastConnectionInfo;
        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;

        var warnings = captureWarnings(() -> {
            // the owner, and a user that only looks for its own branches
            var committed = prepare(tom, tomInfo);
            assertEquals(0, recoverCount(bob, bobInfo));
            tom.request(createCommitTransaction2Phase(tomInfo, committed));
            // a transaction that nobody has
            assertUnknownTransaction("commit", () -> bob.request(createCommitTransaction2Phase(bobInfo, committed)));
            // scoping is off
            var unscoped = prepare(tom, tomInfo);
            broker.setScopeXaTransactionsByUser(false);
            bob.request(createCommitTransaction2Phase(bobInfo, unscoped));
        });
        assertEquals(List.of(), warnings);
        assertEquals(0, broker.getAdminView().getInvalidXATransactionOwnerIdCount());
    }

    /** A user name can have line breaks and any length, the warning is still one line of limited length. */
    public void testWarningIsOneLine() throws Exception {
        var tomXid = prepare(connectionForUser("tom"), lastConnectionInfo);
        var multiline = connectionForUser("bob\r\nWARN a second line\u2028and a third" + "x".repeat(100_000));
        var multilineInfo = lastConnectionInfo;

        var warnings = captureWarnings(() -> assertUnknownTransaction("commit",
                () -> multiline.request(createCommitTransaction2Phase(multilineInfo, tomXid))));
        assertEquals(1, warnings.size());
        String warning = warnings.get(0);
        assertTrue(warning.contains("User: bob"));
        assertEquals("no line breaks or control characters", 0, warning.codePoints()
                .filter(c -> Character.isISOControl(c) || c == 0x2028 || c == 0x2029).count());
        assertTrue("the warning is " + warning.length() + " characters long", warning.length() < 2000);
    }

    /** Only the hash of the owner's name is stored, so that is what the log can show after a restart. */
    public void testWarningAfterRestartShowsTheHash() throws Exception {
        var tomXid = prepare(connectionForUser("tom"), lastConnectionInfo);

        restartBroker();

        var bob = connectionForUser("bob");
        var bobInfo = lastConnectionInfo;
        var warnings = captureWarnings(() -> assertUnknownTransaction("commit",
                () -> bob.request(createCommitTransaction2Phase(bobInfo, tomXid))));
        assertEquals(1, warnings.size());
        // printf tom | iconv -t UTF-16BE | shasum -a 256
        assertTrue(warnings.get(0), warnings.get(0).contains(
                "belongs to user sha256:dfccc635dea32145febe8bd0f0ce36067471b392b8f89d7ddb3cb1b65b7c5daa and"));
        assertTrue(warnings.get(0), warnings.get(0).contains("User: bob"));
    }

    /**
     * Distinguished names and tokens can be longer than the owner column of the JDBC store. The
     * pairs differ in the last character only, so a name that is cut off would match the other.
     */
    public void testLongUserNames() throws Exception {
        var users = new ArrayList<String>();
        for (String start : List.of("u".repeat(149), "u".repeat(150), "u".repeat(249), "u".repeat(250), "u".repeat(2000),
                "\u00e9".repeat(200))) {
            users.add(start + "1");
            users.add(start + "2");
        }
        var xids = new ArrayList<XATransactionId>();
        for (String user : users) {
            var connection = connectionForUser(user);
            xids.add(prepare(connection, lastConnectionInfo));
            assertEquals("before the restart", 1, recoverCount(connection, lastConnectionInfo));
        }

        restartBroker();

        for (int i = 0; i < users.size(); i++) {
            var connection = connectionForUser(users.get(i));
            var connectionInfo = lastConnectionInfo;
            var otherXid = xids.get(i % 2 == 0 ? i + 1 : i - 1);
            assertEquals("after the restart", 1, recoverCount(connection, connectionInfo));
            assertUnknownTransaction("commit of the other user's transaction",
                    () -> connection.request(createCommitTransaction2Phase(connectionInfo, otherXid)));
            connection.request(createCommitTransaction2Phase(connectionInfo, xids.get(i)));
            assertEquals("after the commit", 0, recoverCount(connection, connectionInfo));
        }
        assertMessagesOnDestination(users.size());
    }

    /**
     * A Java string can hold half of a surrogate pair, and a client can send one in a user name.
     * Encoders replace it, UTF-8 with a question mark and UTF-16 with U+FFFD, and different names
     * become the same bytes.
     */
    public void testUserNamesThatCannotBeEncoded() throws Exception {
        var users = List.of("tom?", "tom\ud800", "tom\udbff", "tom\udc00", "tom\ufffd",
                "tom\ud83d\ude00", "tom\ude00\ud83d", "tom??");
        var xids = new ArrayList<XATransactionId>();
        for (String user : users) {
            xids.add(prepare(connectionForUser(user), lastConnectionInfo));
        }
        assertOnlyOwnerSeesTransaction(users, xids);

        restartBroker();

        assertOnlyOwnerSeesTransaction(users, xids);
        for (int i = 0; i < users.size(); i++) {
            var connection = connectionForUser(users.get(i));
            connection.request(createCommitTransaction2Phase(lastConnectionInfo, xids.get(i)));
            assertEquals("after the commit", 0, recoverCount(connection, lastConnectionInfo));
        }
        assertMessagesOnDestination(users.size());
    }

    private void assertOnlyOwnerSeesTransaction(List<String> users, List<XATransactionId> xids) throws Exception {
        for (int i = 0; i < users.size(); i++) {
            var connection = connectionForUser(users.get(i));
            var connectionInfo = lastConnectionInfo;
            var response = (DataArrayResponse) connection.request(
                    new TransactionInfo(connectionInfo.getConnectionId(), null, TransactionInfo.RECOVER));
            assertEquals("transactions of user " + i, List.of(xids.get(i)), List.of(response.getData()));
            for (var xid : xids) {
                if (!xid.equals(xids.get(i))) {
                    assertUnknownTransaction("commit by user " + i,
                            () -> connection.request(createCommitTransaction2Phase(connectionInfo, xid)));
                }
            }
        }
    }

    /**
     * The owner is not stored as the plain user name. What is stored can be the name of another
     * user, who is not the owner, whether the owner's name is short or long.
     */
    public void testStoredOwnerIsNotAUserName() throws Exception {
        var owners = List.of("tom", "u".repeat(150), "u".repeat(251));
        var xids = new ArrayList<XATransactionId>();
        for (String owner : owners) {
            var connection = connectionForUser(owner);
            xids.add(prepare(connection, lastConnectionInfo));
            assertEquals("before the restart", 1, recoverCount(connection, lastConnectionInfo));
        }
        assertNotOwnedByUsersNamedLikeStoredOwners(owners, xids);

        restartBroker();

        assertNotOwnedByUsersNamedLikeStoredOwners(owners, xids);
        for (int i = 0; i < owners.size(); i++) {
            var connection = connectionForUser(owners.get(i));
            assertEquals("after the restart", 1, recoverCount(connection, lastConnectionInfo));
            connection.request(createCommitTransaction2Phase(lastConnectionInfo, xids.get(i)));
        }
        assertMessagesOnDestination(owners.size());
    }

    private void assertNotOwnedByUsersNamedLikeStoredOwners(List<String> owners, List<XATransactionId> xids) throws Exception {
        for (int i = 0; i < owners.size(); i++) {
            var xid = xids.get(i);
            var hash = sha256(owners.get(i));
            for (String user : List.of(hash, "sha256:" + hash)) {
                var connection = connectionForUser(user);
                var connectionInfo = lastConnectionInfo;
                assertEquals(user + " sees a transaction", 0, recoverCount(connection, connectionInfo));
                assertUnknownTransaction("commit by " + user,
                        () -> connection.request(createCommitTransaction2Phase(connectionInfo, xid)));
            }
        }
    }

    /** The hash of the characters as they are. An encoder would replace half a surrogate pair. */
    protected static String sha256(String text) throws Exception {
        var characters = new ByteArrayOutputStream();
        new DataOutputStream(characters).writeChars(text);
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(characters.toByteArray()));
    }

    /** A connection with a durable subscription, which keeps its client id with every user. */
    protected StubConnection subscribe(String user, ActiveMQTopic topic) throws Exception {
        var connection = createConnection();
        lastConnectionInfo = createConnectionInfo();
        lastConnectionInfo.setUserName(user);
        lastConnectionInfo.setClientId("client");
        connection.send(lastConnectionInfo);
        lastSessionInfo = createSessionInfo(lastConnectionInfo);
        connection.send(lastSessionInfo);
        durable = createConsumerInfo(lastSessionInfo, topic);
        durable.setSubscriptionName("durable");
        connection.request(durable);
        return connection;
    }

    protected void sendTo(StubConnection connection, ActiveMQDestination... destinations) throws Exception {
        var producerInfo = createProducerInfo(lastSessionInfo);
        connection.send(producerInfo);
        for (ActiveMQDestination destination : destinations) {
            var message = createMessage(producerInfo, destination);
            message.setPersistent(true);
            connection.request(message);
        }
    }

    /** One branch acknowledges a message of the queue and one of the durable subscription. */
    protected XATransactionId prepareAcks(StubConnection connection, ActiveMQQueue queue) throws Exception {
        var connectionInfo = lastConnectionInfo;
        var queueConsumer = createConsumerInfo(lastSessionInfo, queue);
        connection.send(queueConsumer);
        var txid = createXATransaction(lastSessionInfo);
        connection.send(createBeginTransaction(connectionInfo, txid));
        for (int i = 0; i < 2; i++) {
            Message message = receiveMessage(connection);
            assertNotNull(message);
            ConsumerInfo consumer = message.getDestination().isTopic() ? durable : queueConsumer;
            MessageAck ack = createAck(consumer, message, 1, MessageAck.STANDARD_ACK_TYPE);
            ack.setTransactionId(txid);
            connection.send(ack);
        }
        connection.request(createPrepareTransaction(connectionInfo, txid));
        return txid;
    }

    protected StubConnection connectionForUser(String user) throws Exception {
        var connection = createConnection();
        var connectionInfo = createConnectionInfo();
        connectionInfo.setUserName(user);
        connection.send(connectionInfo);
        lastConnectionInfo = connectionInfo;
        return connection;
    }

    protected XATransactionId prepare(StubConnection connection, ConnectionInfo connectionInfo) throws Exception {
        var sessionInfo = createSessionInfo(connectionInfo);
        connection.send(sessionInfo);
        var producerInfo = createProducerInfo(sessionInfo);
        connection.send(producerInfo);

        var txid = createXATransaction(sessionInfo);
        connection.send(createBeginTransaction(connectionInfo, txid));

        var message = createMessage(producerInfo, createDestination());
        message.setPersistent(true);
        message.setTransactionId(txid);
        connection.send(message);

        // request (not send) so the prepare is durably stored before we return
        connection.request(createPrepareTransaction(connectionInfo, txid));
        return txid;
    }

    protected int recoverCount(StubConnection connection, ConnectionInfo connectionInfo) throws Exception {
        var response = (DataArrayResponse) connection.request(
                new TransactionInfo(connectionInfo.getConnectionId(), null, TransactionInfo.RECOVER));
        return response.getData().length;
    }

    private void assertMessagesOnDestination(long expected) throws Exception {
        var destination = createDestination();
        var targets = destination.isComposite() ? destination.getCompositeDestinations() : new ActiveMQDestination[] {destination};
        for (ActiveMQDestination target : targets) {
            assertEquals("committed messages on " + target, expected,
                    broker.getDestination(target).getDestinationStatistics().getMessages().getCount());
        }
    }

    private interface Request {
        void run() throws Exception;
    }

    /** Returns the warnings that the transaction broker logs while the request runs. */
    private static List<String> captureWarnings(Request request) throws Exception {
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
        var logger = (Logger) LogManager.getLogger(TransactionBroker.class);
        logger.addAppender(appender);
        try {
            request.run();
        } finally {
            logger.removeAppender(appender);
        }
        return warnings;
    }

    private static void assertUnknownTransaction(String what, Request request) {
        try {
            request.run();
            fail(what + " should fail");
        } catch (Exception e) {
            Throwable cause = e;
            while (cause != null && !(cause instanceof XAException)) {
                cause = cause.getCause();
            }
            assertNotNull(what + " should fail with an XAException, got: " + e, cause);
            assertEquals(what + " should report the transaction as unknown", XAException.XAER_NOTA,
                    ((XAException) cause).errorCode);
        }
    }
}
