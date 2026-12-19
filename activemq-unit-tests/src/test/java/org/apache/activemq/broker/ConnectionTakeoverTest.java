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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.security.Principal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Supplier;

import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.TransactionRolledBackException;

import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.AppConfigurationEntry.LoginModuleControlFlag;
import javax.security.auth.login.Configuration;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.jmx.BrokerMBeanSupport;
import org.apache.activemq.broker.jmx.ManagedTransportConnection;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.BrokerId;
import org.apache.activemq.command.BrokerInfo;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.ExceptionResponse;
import org.apache.activemq.command.KeepAliveInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.Response;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.jaas.GuestLoginModule;
import org.apache.activemq.jaas.PropertiesLoginModule;
import org.apache.activemq.security.JaasAuthenticationPlugin;
import org.apache.activemq.security.SecurityContext;
import org.apache.activemq.security.StubLoginModule;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.transport.StubTransport;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.util.SocketProxy;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * A connect with the connection id of an open connection replaces that connection. A client
 * that reconnects needs this when the broker has not noticed yet that its old connection is
 * dead. With authentication, the default is to allow takeover only for the verified user of
 * the open connection.
 */
@Category(ParallelTest.class)
public class ConnectionTakeoverTest {

    private static final String QUEUE = "TAKEOVER";
    private static final int TASK_THREADS = 4;

    private final List<StubConnection> stubs = new CopyOnWriteArrayList<>();
    private final TestLogin login = new TestLogin();
    private BrokerPlugin authentication = login;
    private BrokerService broker;
    private TransportConnector connector;
    private ActiveMQConnection client;
    private Session session;
    /** Runs once inside a begin, after the begin has found its connection. */
    private volatile Runnable whileBeginning;

    /** Knows users whose password is their name, and can give a login another user name. */
    private static final class TestLogin extends BrokerPluginSupport {
        private volatile boolean enabled = true;
        private volatile String renameTo;
        private volatile String stallRemoveOf;
        private volatile Runnable beforeLogin;
        private volatile Consumer<ConnectionContext> onAddSession;
        private volatile ConnectionContext lastContext;
        private final CountDownLatch removeStalled = new CountDownLatch(1);
        private final CountDownLatch finishRemove = new CountDownLatch(1);

        @Override
        public void addConnection(ConnectionContext context, ConnectionInfo info) throws Exception {
            lastContext = context;
            // Runs once, while the connect is being checked.
            Runnable first = beforeLogin;
            if (first != null) {
                beforeLogin = null;
                first.run();
            }
            if (!enabled) {
                super.addConnection(context, info);
                return;
            }
            if (info.getUserName() == null || !info.getUserName().equals(info.getPassword())) {
                throw new SecurityException("User name [" + info.getUserName() + "] or password is invalid.");
            }
            context.setSecurityContext(new SecurityContext(renameTo != null ? renameTo : info.getUserName()) {
                @Override
                public Set<Principal> getPrincipals() {
                    return Set.of();
                }
            });
            super.addConnection(context, info);
        }

        @Override
        public void addSession(ConnectionContext context, SessionInfo info) throws Exception {
            // Runs once, while the command that adds the session is under way.
            Consumer<ConnectionContext> first = onAddSession;
            if (first != null) {
                onAddSession = null;
                first.accept(context);
            }
            super.addSession(context, info);
        }

        @Override
        public void removeConnection(ConnectionContext context, ConnectionInfo info, Throwable error) throws Exception {
            if (info.getClientId().equals(stallRemoveOf)) {
                removeStalled.countDown();
                finishRemove.await();
            }
            super.removeConnection(context, info, error);
            // As the JAAS certificate plugin does.
            context.setSecurityContext(null);
        }
    }

    /** Lets two connects of one transport both get past the duplicate check before either is registered. */
    private static final class OverlappingConnectionInfo extends ConnectionInfo {
        private final CyclicBarrier bothChecked;
        private final AtomicBoolean waited = new AtomicBoolean();

        OverlappingConnectionInfo(ConnectionId id, CyclicBarrier bothChecked) {
            super(id);
            this.bothChecked = bothChecked;
        }

        @Override
        public ConnectionId getConnectionId() {
            if (waited.compareAndSet(false, true)) {
                try {
                    bothChecked.await(2, TimeUnit.SECONDS);
                } catch (Exception alone) {
                    // The other connect is not at this point at the same time.
                }
            }
            return super.getConnectionId();
        }
    }

    @Before
    public void setUp() throws Exception {
        startBroker(null);
    }

    /** With a handler the task pool of the broker is small, so that a test can fill it. */
    private void startBroker(RejectedExecutionHandler whenTaskPoolIsFull) throws Exception {
        broker = new BrokerService() {
            // The begin of a transaction asks for this limit once it has found its connection.
            @Override
            public int getMaxOpenLocalTransactionsPerConnection() {
                Runnable first = whileBeginning;
                if (first != null) {
                    whileBeginning = null;
                    first.run();
                }
                return super.getMaxOpenLocalTransactionsPerConnection();
            }
        };
        broker.setPersistent(false);
        broker.getManagementContext().setCreateConnector(false);
        if (authentication != null) {
            broker.setPlugins(new BrokerPlugin[] {authentication});
        }
        if (whenTaskPoolIsFull != null) {
            broker.getTaskRunnerFactory().setMaxThreadPoolSize(TASK_THREADS);
            broker.getTaskRunnerFactory().setRejectedTaskHandler(whenTaskPoolIsFull);
        }
        broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        // With JMX the started connector is not the one that was added.
        connector = broker.getTransportConnectors().get(0);
    }

    @After
    public void tearDown() throws Exception {
        login.finishRemove.countDown();
        if (client != null) {
            client.close();
        }
        for (StubConnection stub : stubs) {
            stub.stop();
        }
        broker.stop();
        broker.waitUntilStopped();
        // read again from the login configuration file when it is next used
        Configuration.setConfiguration(null);
    }

    @Test(timeout = 60000)
    public void testConnectWithWrongPasswordLeavesConnectionAlone() throws Exception {
        connectClient(connector.getPublishableConnectString());
        sendInTransaction();

        assertNotNull(connect(client.getConnectionInfo().getConnectionId(), "other", "tom", "wrong"));
        assertNotNull(connect(client.getConnectionInfo().getConnectionId(), "other", null, null));

        assertClientWorks();
    }

    @Test(timeout = 60000)
    public void testConnectAsOtherUserLeavesConnectionAlone() throws Exception {
        connectClient(connector.getPublishableConnectString());
        sendInTransaction();

        var refusal = connect(client.getConnectionInfo().getConnectionId(), "other", "bob", "bob");
        assertNotNull(refusal);
        assertEquals("says nothing about the open connection", "Invalid connection id.", refusal.getMessage());
        // Not with the client id of the open connection either.
        assertNotNull(connect(client.getConnectionInfo().getConnectionId(), "tom-client", "bob", "bob"));

        assertClientWorks();
    }

    /**
     * A login module that validates a token takes the user from the token and does not look at
     * the user name that the client sent. The user of the login module is the one that counts.
     */
    @Test(timeout = 60000)
    public void testUserOfTheLoginModuleIsCompared() throws Exception {
        var userInToken = new AtomicReference<>("orders");
        restartWithLoginModules(() -> new AppConfigurationEntry[] {
                new AppConfigurationEntry(StubLoginModule.class.getName(), LoginModuleControlFlag.REQUIRED,
                        Map.of(StubLoginModule.ALLOW_LOGIN_PROPERTY, "true",
                                StubLoginModule.USERS_PROPERTY, userInToken.get(),
                                StubLoginModule.GROUPS_PROPERTY, ""))});
        var noName = new ConnectionId("no name sent");
        var sameName = new ConnectionId("same name sent");
        assertNull(connect(noName, "client1", null, "token"));
        assertNull(connect(sameName, "client2", "orders", "token"));

        userInToken.set("billing");
        assertNotNull("another user takes over, no name sent", connect(noName, "other", null, "token"));
        assertNotNull("another user takes over, same name sent", connect(sameName, "other", "orders", "token"));
        assertEquals(2, broker.getInvalidConnectionUserIdTakeoverCount());

        userInToken.set("orders");
        assertNull("the user still can", connect(noName, "client1", null, "token"));
        assertNull("the user still can with another name", connect(sameName, "client2", "app2", "token"));
        assertEquals(2, broker.getInvalidConnectionUserIdTakeoverCount());
    }

    /**
     * A wrong password can be let in as guest. The user of that connection is guest, not the
     * user name that the client sent. All guests are the same user.
     */
    @Test(timeout = 60000)
    public void testGuestDoesNotTakeOverFromTheUserItNames() throws Exception {
        restartWithLoginModules(() -> new AppConfigurationEntry[] {
                new AppConfigurationEntry(PropertiesLoginModule.class.getName(), LoginModuleControlFlag.SUFFICIENT,
                        Map.of("baseDir", "src/test/resources/org/apache/activemq/security",
                                "org.apache.activemq.jaas.properties.user", "users.properties",
                                "org.apache.activemq.jaas.properties.group", "groups.properties")),
                new AppConfigurationEntry(GuestLoginModule.class.getName(), LoginModuleControlFlag.SUFFICIENT, Map.of())});
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "user", "password"));
        var first = onlyConnection();

        var refusal = connect(id, "other", "user", "not the password");
        assertNotNull("guest takes over from the user", refusal);
        assertEquals("Invalid connection id.", refusal.getMessage());
        assertFalse(first.isStopping());
        assertEquals(1, broker.getInvalidConnectionUserIdTakeoverCount());

        var guest = new ConnectionId("guest");
        assertNull("is let in as guest with another id", connect(guest, "other", "user", "not the password"));
        assertNull("guest takes over from guest", connect(guest, "other", "app2", "none"));

        assertNull("the user still can", connect(id, "client", "user", "password"));
        assertTrue(first.getStopped().await(10, TimeUnit.SECONDS));
    }

    @Test(timeout = 60000)
    public void testMissingIdentityDoesNotAllowTakeover() throws Exception {
        assertUnresolvedIdentityCannotTakeOver("");
    }

    @Test(timeout = 60000)
    public void testAmbiguousIdentityDoesNotAllowTakeover() throws Exception {
        assertUnresolvedIdentityCannotTakeOver("tom,guest");
    }

    private void assertUnresolvedIdentityCannotTakeOver(String userPrincipals) throws Exception {
        restartWithLoginModules(() -> new AppConfigurationEntry[] {
                new AppConfigurationEntry(StubLoginModule.class.getName(), LoginModuleControlFlag.REQUIRED,
                        Map.of(StubLoginModule.ALLOW_LOGIN_PROPERTY, "true",
                                StubLoginModule.USERS_PROPERTY, userPrincipals,
                                StubLoginModule.GROUPS_PROPERTY, ""))});
        connectClient(connector.getPublishableConnectString());
        var id = client.getConnectionInfo().getConnectionId();
        sendInTransaction();

        var refusal = connect(id, "other", "tom", "tom");
        assertNotNull("unresolved identity must not displace the owner", refusal);
        assertEquals("Invalid connection id.", refusal.getMessage());
        assertEquals("unresolved identities are not known different users", 0, broker.getInvalidConnectionUserIdTakeoverCount());
        assertClientWorks();

        client.close();
        client = null;
        assertTrue("the id is free after the owner closes", Wait.waitFor(() -> !openIds().contains(id), 10000, 20));
        assertNull("ordinary reconnect does not require a takeover identity", connect(id, "tom-client", "tom", "tom"));
    }

    private void restartWithLoginModules(Supplier<AppConfigurationEntry[]> loginModules) throws Exception {
        Configuration.setConfiguration(new Configuration() {
            @Override
            public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
                return loginModules.get();
            }
        });
        restartBroker(new JaasAuthenticationPlugin());
    }

    private void restartBroker(BrokerPlugin plugin) throws Exception {
        broker.stop();
        broker.waitUntilStopped();
        authentication = plugin;
        startBroker(null);
    }

    @Test(timeout = 60000)
    public void testMixedSecurityContextsDoNotAllowTakeover() throws Exception {
        var authenticated = new ConnectionId("authenticated");
        var unauthenticated = new ConnectionId("unauthenticated");
        assertNull(connect(authenticated, "first", "tom", "tom"));

        login.enabled = false;
        assertNotNull("an unauthenticated reconnect cannot replace an authenticated connection",
                connect(authenticated, "first", "tom", "tom"));
        assertNull(connect(unauthenticated, "second", "tom", "tom"));

        login.enabled = true;
        assertNotNull("an authenticated reconnect cannot replace an unauthenticated connection by name",
                connect(unauthenticated, "second", "tom", "tom"));
        stubs.get(0).request(new SessionInfo(new SessionId(authenticated, 1)));
        stubs.get(2).request(new SessionInfo(new SessionId(unauthenticated, 1)));
    }

    @Test(timeout = 60000)
    public void testRefusedTakeoversAreCounted() throws Exception {
        var adminView = broker.getAdminView();
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));

        connect(id, "other", "bob", "bob");
        connect(id, "other", "bob", "bob");
        assertEquals(2, adminView.getInvalidConnectionUserIdTakeoverCount());
        connect(id, "other", "tom", "wrong");
        assertNull(connect(id, "client", "tom", "tom"));
        assertEquals("only takeovers by another user", 2, adminView.getInvalidConnectionUserIdTakeoverCount());

        adminView.resetStatistics();
        assertEquals(0, adminView.getInvalidConnectionUserIdTakeoverCount());
        adminView.disableStatistics();
        connect(id, "other", "bob", "bob");
        assertEquals(0, adminView.getInvalidConnectionUserIdTakeoverCount());
        adminView.enableStatistics();
        connect(id, "other", "bob", "bob");
        assertEquals(1, adminView.getInvalidConnectionUserIdTakeoverCount());
    }

    @Test(timeout = 60000)
    public void testOtherUserTakesOverWhenAllowed() throws Exception {
        broker.setConnectionTakeoverSameUserOnly(false);
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();

        assertNotNull("still has to authenticate", connect(id, "client", "bob", "wrong"));
        assertFalse(first.isStopping());
        assertNull(connect(id, "client", "bob", "bob"));
        assertTrue(first.getStopped().await(10, TimeUnit.SECONDS));
        assertEquals(0, broker.getInvalidConnectionUserIdTakeoverCount());
    }

    /** A previous connection that does not finish closing must not hold up the connect for ever. */
    @Test(timeout = 60000)
    public void testConnectIsRefusedWhenPreviousConnectionStallsWhileClosing() throws Exception {
        broker.setConnectionTakeoverTimeout(500);
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();
        login.stallRemoveOf = "client";

        long start = System.nanoTime();
        var refusal = connect(id, "client", "tom", "tom");
        long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue("the first connection is closing", login.removeStalled.await(0, TimeUnit.SECONDS));
        assertNotNull(refusal);
        assertTrue("got: " + refusal, refusal instanceof jakarta.jms.IllegalStateException);
        assertTrue("waited " + waited + " ms", waited >= 500 && waited < 10000);
        assertNotNull("still closing", connect(id, "client", "tom", "tom"));
        assertEquals("not a takeover by another user", 0, broker.getInvalidConnectionUserIdTakeoverCount());

        login.stallRemoveOf = null;
        login.finishRemove.countDown();
        assertTrue(first.getStopped().await(10, TimeUnit.SECONDS));
        assertNull("accepted once the first connection is closed", connect(id, "client", "tom", "tom"));
    }

    /**
     * The connection that has the id is busy with a command when the connect comes in, here the
     * close that its own client asked for. The timeout covers the wait for that command too.
     */
    @Test(timeout = 60000)
    public void testConnectIsRefusedWhenPreviousConnectionStallsInItsOwnClose() throws Exception {
        broker.setConnectionTakeoverTimeout(500);
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();
        login.stallRemoveOf = "client";
        stubs.get(0).send(new ConnectionInfo(id).createRemoveCommand());
        assertTrue(login.removeStalled.await(10, TimeUnit.SECONDS));
        assertFalse("nothing has told the first connection to stop", first.isStopping());

        var executor = Executors.newSingleThreadExecutor();
        try {
            var connect = executor.submit(() -> connect(id, "client", "tom", "tom"));
            var refusal = connect.get(5, TimeUnit.SECONDS);
            assertNotNull(refusal);
            assertTrue("got: " + refusal, refusal instanceof jakarta.jms.IllegalStateException);
        } finally {
            executor.shutdownNow();
        }

        login.stallRemoveOf = null;
        login.finishRemove.countDown();
        assertTrue(first.getStopped().await(10, TimeUnit.SECONDS));
        assertNull("accepted once the first connection is closed", connect(id, "client", "tom", "tom"));
    }

    /** A full task pool can refuse the task that tells the old connection to stop. */
    @Test(timeout = 60000)
    public void testConnectIsRefusedWhenTaskPoolRejectsStopOfPreviousConnection() throws Exception {
        assertConnectIsRefusedWhileTaskPoolIsFull(new ThreadPoolExecutor.AbortPolicy());
    }

    /** By default a full task pool runs a task on the thread that hands it in, here the thread of the connect. */
    @Test(timeout = 60000)
    public void testConnectIsRefusedWhenTaskPoolHandsBackStopOfPreviousConnection() throws Exception {
        assertConnectIsRefusedWhileTaskPoolIsFull(new ThreadPoolExecutor.CallerRunsPolicy());
    }

    /** Exercise the refusal and delayed close through the transport listener while the stop pool is full. */
    private void assertConnectIsRefusedWhileTaskPoolIsFull(RejectedExecutionHandler whenTaskPoolIsFull)
            throws Exception {
        broker.stop();
        broker.waitUntilStopped();
        startBroker(whenTaskPoolIsFull);
        broker.setConnectionTakeoverTimeout(500);
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();
        login.stallRemoveOf = "client";
        stubs.get(0).send(new ConnectionInfo(id).createRemoveCommand());
        assertTrue(login.removeStalled.await(10, TimeUnit.SECONDS));

        var transport = new StubTransport();
        var commandThread = new AtomicReference<Thread>();
        var stopRanInline = new AtomicBoolean();
        var second = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory()) {
            @Override
            public void stopAsync() {
                if (Thread.currentThread() == commandThread.get()) {
                    // Record the regression without deadlocking the test's command thread.
                    stopRanInline.set(true);
                } else {
                    super.stopAsync();
                }
            }
        };
        second.start();
        var taskPoolIsFull = fillTaskPool();
        var executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(() -> {
                commandThread.set(Thread.currentThread());
                transport.doConsume(connectInfo(id, "client", "tom", "tom"));
            }).get(5, TimeUnit.SECONDS);
            assertFalse("refusal must not close the transport on the command thread", stopRanInline.get());
            var response = (ExceptionResponse) responses(transport).get(0);
            assertTrue("got: " + response.getException(), response.getException() instanceof jakarta.jms.IllegalStateException);
            assertFalse("nothing has told the first connection to stop", first.isStopping());
            assertTrue("the refused transport closes even with the pool still full", second.getStopped().await(5, TimeUnit.SECONDS));
        } finally {
            taskPoolIsFull.countDown();
            executor.shutdownNow();
            second.stop();
        }

        login.stallRemoveOf = null;
        login.finishRemove.countDown();
        assertTrue("the id is free once the first connection has closed", Wait.waitFor(() -> openIds().isEmpty(), 10000, 20));
        assertNull(connect(id, "client", "tom", "tom"));
    }

    /** The JVM could not create a thread for a moment. The client is not locked out after that. */
    @Test(timeout = 60000)
    public void testTakeoverWorksAgainAfterStopCouldNotGetAThread() throws Exception {
        broker.setConnectionTakeoverTimeout(30000);
        var id = new ConnectionId("shared");
        var noThreads = new AtomicBoolean(true);
        var transport = new StubTransport();
        var first = new TransportConnection(connector, transport, broker.getBroker(), null, new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                if (noThreads.get()) {
                    throw new OutOfMemoryError("unable to create native thread");
                }
                super.execute(task);
            }
        });
        first.start();
        transport.doConsume(connectInfo(id, "client", "tom", "tom"));
        assertFalse(responses(transport).get(0).isException());

        // The stop of the first connection has ended without a thread before the connect waits for it.
        var secondTransport = new StubTransport();
        var second = new TransportConnection(connector, secondTransport, broker.getBroker(), null, new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                var thread = new Thread(task);
                thread.start();
                try {
                    thread.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        second.start();
        long asked = System.nanoTime();
        secondTransport.doConsume(connectInfo(id, "client", "tom", "tom"));
        var refusal = (ExceptionResponse) responses(secondTransport).get(0);
        assertTrue("got: " + refusal.getException(), refusal.getException() instanceof jakarta.jms.IllegalStateException);
        assertTrue("the connect does not wait for a cleanup that nothing runs",
                System.nanoTime() - asked < TimeUnit.MILLISECONDS.toNanos(broker.getConnectionTakeoverTimeout() / 2));
        assertEquals("the first connection is still open", 1, first.getStopped().getCount());
        assertFalse("the next connect tries again", first.isStopping());

        noThreads.set(false);
        assertNull("the next connect waits for the stop that it asks for", connect(id, "client", "tom", "tom"));
        assertEquals(0, first.getStopped().getCount());
    }

    /**
     * A connect of the same user waits for the stop of the connection that another thread has
     * asked for. If that stop finds no thread, the connection stays open and the connect is
     * refused. Another user does not get to wait: before its stop has a thread, the connection
     * is not closing.
     */
    @Test(timeout = 60000)
    public void testConnectIsRefusedWhenStopItWaitsForCouldNotGetAThread() throws Exception {
        broker.setConnectionTakeoverTimeout(30000);
        var id = new ConnectionId("shared");
        var asksForThread = new CountDownLatch(1);
        var refuseThread = new CountDownLatch(1);
        var transport = new StubTransport();
        var first = new TransportConnection(connector, transport, broker.getBroker(), null, new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                asksForThread.countDown();
                try {
                    refuseThread.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new OutOfMemoryError("unable to create native thread");
            }
        });
        first.start();
        transport.doConsume(connectInfo(id, "client", "tom", "tom"));
        assertFalse(responses(transport).get(0).isException());

        var executor = Executors.newFixedThreadPool(2);
        try {
            executor.submit(() -> first.stopAsync());
            assertTrue(asksForThread.await(5, TimeUnit.SECONDS));
            assertFalse("the cleanup has no thread yet", first.isStopping());
            var other = connect(id, "other", "bob", "bob");
            assertNotNull(other);
            assertEquals("Invalid connection id.", other.getMessage());

            var connect = executor.submit(() -> connect(id, "client", "tom", "tom"));
            Thread.sleep(500);
            assertFalse("waits for the stop that is under way", connect.isDone());

            refuseThread.countDown();
            var refusal = connect.get(10, TimeUnit.SECONDS);
            assertTrue("got: " + refusal, refusal instanceof jakarta.jms.IllegalStateException);
            assertEquals("the first connection is still open", 1, first.getStopped().getCount());
            assertFalse(first.isStopping());
            assertTrue(openIds().contains(id));
        } finally {
            refuseThread.countDown();
            executor.shutdownNow();
        }
    }

    /** A connection that could not be stopped is still open, so it is still listed in JMX. */
    @Test(timeout = 60000)
    public void testConnectionKeepsItsMBeanAfterStopThatCouldNotGetAThread() throws Exception {
        var noThreads = new AtomicBoolean(true);
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "tcp://localhost:1";
            }
        };
        var connectorName = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName(), "clientConnectors", "stop-test");
        var managed = new ManagedTransportConnection(connector, transport, broker.getBroker(), null, new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                if (noThreads.get()) {
                    throw new OutOfMemoryError("unable to create native thread");
                }
                super.execute(task);
            }
        }, broker.getManagementContext(), connectorName);
        managed.start();
        transport.doConsume(connectInfo(new ConnectionId("managed"), "managed-client", "tom", "tom"));
        assertFalse(responses(transport).get(0).isException());
        var name = BrokerMBeanSupport.createConnectionViewByType(connectorName, "clientId", "managed-client");
        var server = broker.getManagementContext().getMBeanServer();
        assertTrue(server.isRegistered(name));

        managed.stopAsync();
        assertEquals("the connection is still open", 1, managed.getStopped().getCount());
        assertTrue("an open connection is listed", server.isRegistered(name));

        noThreads.set(false);
        managed.stop();
        assertFalse(server.isRegistered(name));
    }

    /**
     * The thread that asks the old connection to stop removes its MBeans, and the cleanup that
     * lets go of the connection id runs on another thread. The connection that takes over has
     * the same client id, so its MBean has the same name: the old one has to be gone by then,
     * also when the thread that asked is slow.
     */
    @Test(timeout = 60000)
    public void testConnectionThatTakesOverKeepsItsClientIdMBean() throws Exception {
        var connectorName = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName(), "clientConnectors", "takeover-test");
        var name = BrokerMBeanSupport.createConnectionViewByType(connectorName, "clientId", "client");
        var server = broker.getManagementContext().getMBeanServer();
        var id = new ConnectionId("shared");
        var holdOnce = new AtomicBoolean(true);
        var held = new CountDownLatch(1);
        var replacementConnected = new CountDownLatch(1);
        var stopCallerDone = new CountDownLatch(1);

        var firstTransport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "tcp://localhost:1";
            }
        };
        var first = new ManagedTransportConnection(connector, firstTransport, broker.getBroker(), null,
                broker.getTaskRunnerFactory(), broker.getManagementContext(), connectorName) {
            private volatile Thread stopCaller;

            @Override
            public void stopAsync() {
                stopCaller = Thread.currentThread();
                try {
                    super.stopAsync();
                } finally {
                    stopCallerDone.countDown();
                }
            }

            // The thread that asked for the stop reads this just before it removes the MBeans.
            @Override
            public boolean isStopping() {
                if (Thread.currentThread() == stopCaller && holdOnce.compareAndSet(true, false)) {
                    held.countDown();
                    try {
                        replacementConnected.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.isStopping();
            }
        };
        first.start();
        firstTransport.doConsume(connectInfo(id, "client", "tom", "tom"));
        assertFalse(responses(firstTransport).get(0).isException());
        assertTrue(server.isRegistered(name));

        var secondTransport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "tcp://localhost:2";
            }
        };
        var second = new ManagedTransportConnection(connector, secondTransport, broker.getBroker(), null,
                broker.getTaskRunnerFactory(), broker.getManagementContext(), connectorName);
        second.start();
        try {
            secondTransport.doConsume(connectInfo(id, "client", "tom", "tom"));
            assertFalse("the takeover is accepted", responses(secondTransport).get(0).isException());
            assertTrue("the thread that asked for the stop is held before it removes the MBeans",
                    held.await(10, TimeUnit.SECONDS));

            replacementConnected.countDown();
            assertTrue(stopCallerDone.await(10, TimeUnit.SECONDS));
            assertTrue("the connection that took over is listed by its client id", server.isRegistered(name));
        } finally {
            replacementConnected.countDown();
            second.stop();
            first.stop();
        }
        assertFalse(server.isRegistered(name));
    }

    /** A connection that does not start is not open, so its JMX entry goes also when its stop finds no thread. */
    @Test(timeout = 60000)
    public void testConnectionThatDoesNotStartLosesItsMBeanWithoutAThread() throws Exception {
        var transport = new StubTransport() {
            @Override
            protected void doStart() throws Exception {
                throw new java.io.IOException("the transport does not start");
            }

            @Override
            public String getRemoteAddress() {
                return "tcp://localhost:2";
            }
        };
        var connectorName = BrokerMBeanSupport.createConnectorName(broker.getBrokerObjectName(), "clientConnectors", "stop-test");
        var managed = new ManagedTransportConnection(connector, transport, broker.getBroker(), null, new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                throw new OutOfMemoryError("unable to create native thread");
            }
        }, broker.getManagementContext(), connectorName);
        var name = BrokerMBeanSupport.createConnectionViewByType(connectorName, "remoteAddress", "tcp://localhost:2");
        var server = broker.getManagementContext().getMBeanServer();
        assertTrue(server.isRegistered(name));

        assertThrows(Exception.class, managed::start);
        assertEquals("the cleanup has not run", 1, managed.getStopped().getCount());
        assertFalse("a connection that did not start is not listed", server.isRegistered(name));
    }

    /**
     * The stop of a connection is under way and has no thread yet. A connect of the same user
     * waits for it. It does not ask for another stop, which a full task pool would refuse.
     */
    @Test(timeout = 60000)
    public void testConnectWaitsForStopUnderWayWhileTaskPoolIsFull() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
        startBroker(new ThreadPoolExecutor.AbortPolicy());
        broker.setConnectionTakeoverTimeout(30000);
        var id = new ConnectionId("shared");
        var asksForThread = new CountDownLatch(1);
        var giveThread = new CountDownLatch(1);
        var transport = new StubTransport();
        var first = new TransportConnection(connector, transport, broker.getBroker(), null, new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                asksForThread.countDown();
                try {
                    giveThread.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                super.execute(task);
            }
        });
        first.start();
        transport.doConsume(connectInfo(id, "client", "tom", "tom"));
        assertFalse(responses(transport).get(0).isException());

        var secondTransport = new StubTransport();
        var second = new TransportConnection(connector, secondTransport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        second.start();
        var executor = Executors.newFixedThreadPool(2);
        var taskPoolIsFull = new AtomicReference<CountDownLatch>();
        try {
            executor.submit(() -> first.stopAsync());
            assertTrue(asksForThread.await(5, TimeUnit.SECONDS));
            taskPoolIsFull.set(fillTaskPool());
            var connect = executor.submit(() -> secondTransport.doConsume(connectInfo(id, "client", "tom", "tom")));
            Thread.sleep(500);
            assertFalse("waits for the stop that is under way", connect.isDone());

            taskPoolIsFull.get().countDown();
            giveThread.countDown();
            connect.get(10, TimeUnit.SECONDS);
            assertFalse("the connect takes over", responses(secondTransport).get(0).isException());
            assertEquals(0, first.getStopped().getCount());
        } finally {
            giveThread.countDown();
            if (taskPoolIsFull.get() != null) {
                taskPoolIsFull.get().countDown();
            }
            executor.shutdownNow();
            second.stop();
        }
    }

    @Test(timeout = 60000)
    public void testTakeoverWaitsForCleanupWhenStopTaskIsRejected() throws Exception {
        broker.setConnectionTakeoverTimeout(500);
        var id = new ConnectionId("shared");
        var transport = new StubTransport();
        var first = new TransportConnection(connector, transport, broker.getBroker(), null, new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                // Only the old connection's actual cleanup submission fails, not the initial stop request.
                throw new RejectedExecutionException();
            }
        });
        first.start();
        try {
            transport.doConsume(connectInfo(id, "client", "tom", "tom"));
            assertFalse(responses(transport).get(0).isException());
            var original = regionBroker().getConnectionStates().get(id);
            login.stallRemoveOf = "client";

            var refusal = connect(id, "replacement", "tom", "tom");
            assertTrue("got: " + refusal, refusal instanceof jakarta.jms.IllegalStateException);
            assertTrue("cleanup runs despite rejection", login.removeStalled.await(5, TimeUnit.SECONDS));
            assertFalse("cleanup has not finished", first.getStopped().await(0, TimeUnit.SECONDS));
            assertEquals("the original registration is not replaced", original, regionBroker().getConnectionStates().get(id));
        } finally {
            login.finishRemove.countDown();
            first.stop();
        }
        assertNull(connect(id, "replacement", "tom", "tom"));
    }

    /** A connection that is closing already is waited for, whoever the connect is from. */
    @Test(timeout = 60000)
    public void testConnectWaitsForClosingConnection() throws Exception {
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();
        login.stallRemoveOf = "client";
        first.stopAsync();
        assertTrue(login.removeStalled.await(10, TimeUnit.SECONDS));

        var executor = Executors.newSingleThreadExecutor();
        try {
            var connect = executor.submit(() -> connect(id, "client", "tom-renamed", "tom-renamed"));
            Thread.sleep(500);
            assertFalse("waits", connect.isDone());
            login.finishRemove.countDown();
            assertNull(connect.get(10, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test(timeout = 60000)
    public void testSameUserTakesOver() throws Exception {
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();

        assertNull(connect(id, "client", "tom", "tom"));
        assertTrue("the first connection is stopped", first.getStopped().await(10, TimeUnit.SECONDS));
        assertFalse(onlyConnection().isStopping());
    }

    /** The refused connect must not remove the record of the open connection. */
    @Test(timeout = 60000)
    public void testIdStaysProtectedAfterRefusedConnects() throws Exception {
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();
        for (int i = 0; i < 3; i++) {
            assertNotNull(connect(id, "other", "tom", "wrong"));
            assertNotNull(connect(id, "other", "bob", "bob"));
        }
        assertFalse(first.isStopping());

        assertNull("the owner can still take over", connect(id, "client", "tom", "tom"));
        assertTrue(first.getStopped().await(10, TimeUnit.SECONDS));
    }

    @Test(timeout = 60000)
    public void testIdIsFreeOnceConnectionIsClosed() throws Exception {
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        stubs.get(0).stop();
        assertTrue(Wait.waitFor(() -> openIds().isEmpty(), 10000, 20));

        assertNull(connect(id, "client", "bob", "bob"));
    }

    @Test(timeout = 60000)
    public void testSecondConnectOnSameTransportIsRefused() throws Exception {
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var info = new ConnectionInfo(id);
        info.setClientId("client");
        info.setUserName("tom");
        info.setPassword("tom");
        assertThrows(Exception.class, () -> stubs.get(0).request(info));

        stubs.get(0).stop();
        assertTrue("the connection is still removed completely", Wait.waitFor(() -> openIds().isEmpty()
                && broker.getCurrentConnections() == 0 && regionBroker().getClients().length == 0, 10000, 20));
    }

    /**
     * The HTTP transport hands the commands of one connection to the broker on the threads of
     * its requests, so two connects of one transport can overlap. One is refused, and the
     * other keeps working.
     */
    @Test(timeout = 60000)
    public void testOverlappingConnectsOnSameTransportLeaveOneOpen() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "overlapping";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        var id = new ConnectionId("shared");
        var bothChecked = new CyclicBarrier(2);
        var executor = Executors.newFixedThreadPool(2);
        try {
            List<Future<?>> connects = new ArrayList<>();
            for (int i = 1; i <= 2; i++) {
                var info = new OverlappingConnectionInfo(id, bothChecked);
                info.setClientId("client");
                info.setUserName("tom");
                info.setPassword("tom");
                info.setCommandId(i);
                info.setResponseRequired(true);
                connects.add(executor.submit(() -> transport.doConsume(info)));
            }
            for (Future<?> connect : connects) {
                connect.get(5, TimeUnit.SECONDS);
            }
            assertEquals("one connect is refused", 1, responses(transport).stream().filter(Response::isException).count());
            assertEquals(2, responses(transport).size());
            assertFalse("the transport stays open", connection.isStopping());
            assertEquals(Set.of(id), openIds());

            var session = new SessionInfo(new SessionId(id, 1));
            session.setCommandId(3);
            session.setResponseRequired(true);
            transport.doConsume(session);
            assertEquals("the accepted connect works", 1, responses(transport).stream().filter(Response::isException).count());
            assertEquals(3, responses(transport).size());
        } finally {
            executor.shutdownNow();
            connection.stop();
        }
        assertTrue("records left: " + openIds(), Wait.waitFor(() -> openIds().isEmpty()
                && regionBroker().getClients().length == 0, 10000, 20));
    }

    /** A command that ends while a connect of the same transport is being set up leaves that connect alone. */
    @Test(timeout = 60000)
    public void testCommandThatEndsDuringConnectSetup() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "overlapping";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        var id = new ConnectionId("shared");
        var otherCommandEnded = new AtomicBoolean();
        // The broker asks for this while it fills the context of the connection.
        var info = new ConnectionInfo(id) {
            @Override
            public boolean isManageable() {
                if (otherCommandEnded.compareAndSet(false, true)) {
                    transport.doConsume(new KeepAliveInfo());
                }
                return super.isManageable();
            }
        };
        info.setClientId("client");
        info.setUserName("tom");
        info.setPassword("tom");
        info.setCommandId(1);
        info.setResponseRequired(true);
        try {
            transport.doConsume(info);

            assertTrue("the other command ended during the connect", otherCommandEnded.get());
            assertEquals(1, responses(transport).size());
            assertFalse("the connect is accepted", responses(transport).get(0).isException());
            assertEquals(Set.of(id), openIds());
        } finally {
            connection.stop();
        }
        assertTrue("records left: " + openIds(), Wait.waitFor(() -> openIds().isEmpty()
                && regionBroker().getClients().length == 0, 10000, 20));
    }

    /**
     * A transport such as HTTP hands over its requests on several threads. While a connect waits
     * for the connection that it replaces, the other requests of its transport cannot use the
     * connection yet. When the connect is then refused, they have left nothing behind.
     */
    @Test(timeout = 60000)
    public void testRequestsDuringTakeoverThatTimesOutLeaveNothingBehind() throws Exception {
        broker.setConnectionTakeoverTimeout(5000);
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var first = onlyConnection();
        login.stallRemoveOf = "client";

        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "second";
            }
        };
        var second = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        second.start();
        var executor = Executors.newSingleThreadExecutor();
        try {
            var connectInfo = connectInfo(id, "client", "tom", "tom");
            connectInfo.setCommandId(1);
            Future<?> connecting = executor.submit(() -> transport.doConsume(connectInfo));
            assertTrue("the first connection is closing", login.removeStalled.await(10, TimeUnit.SECONDS));

            transport.doConsume(begin(id, 2));
            var session = session(id, 3);
            transport.doConsume(session);
            transport.doConsume(consumer(session, 4));
            assertNull("the requests came while the connect waited", answerTo(transport, 1));
            assertNotNull(answerTo(transport, 2));
            assertNotNull(answerTo(transport, 4));
            assertTrue("a transaction cannot begin yet", answerTo(transport, 2).isException());
            assertTrue("a consumer cannot be added yet", answerTo(transport, 4).isException());

            connecting.get(30, TimeUnit.SECONDS);
            assertTrue("the takeover timed out", answerTo(transport, 1).isException());

            login.stallRemoveOf = null;
            login.finishRemove.countDown();
            assertTrue(first.getStopped().await(10, TimeUnit.SECONDS));
            assertTrue("the refused transport is closed", second.getStopped().await(20, TimeUnit.SECONDS));
            assertEquals("open transactions", 0, broker.getCurrentOpenTransactionCount());
            assertEquals("consumers", 0, consumers());
        } finally {
            executor.shutdownNow();
            second.stop();
        }
    }

    /** The same while the login of a connect is checked: the requests come from a client that is not known yet. */
    @Test(timeout = 60000)
    public void testRequestsDuringLoginThatIsRefusedLeaveNothingBehind() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "refused";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        var id = new ConnectionId("refused");
        login.beforeLogin = () -> transport.doConsume(begin(id, 2));
        var connectInfo = connectInfo(id, "client", "tom", "wrong");
        connectInfo.setCommandId(1);
        try {
            transport.doConsume(connectInfo);

            assertTrue("a transaction cannot begin before the login", answerTo(transport, 2).isException());
            assertTrue("the connect is refused", answerTo(transport, 1).isException());
            assertTrue("the refused transport is closed", connection.getStopped().await(20, TimeUnit.SECONDS));
            assertEquals("open transactions", 0, broker.getCurrentOpenTransactionCount());
        } finally {
            connection.stop();
        }
    }

    /** A request that comes too early is refused, and the connection works once its connect is accepted. */
    @Test(timeout = 60000)
    public void testRequestsWorkOnceTheConnectIsAccepted() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "early";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        var id = new ConnectionId("early");
        login.beforeLogin = () -> transport.doConsume(begin(id, 2));
        var connectInfo = connectInfo(id, "client", "tom", "tom");
        connectInfo.setCommandId(1);
        try {
            transport.doConsume(connectInfo);
            assertTrue("a transaction cannot begin before the login", answerTo(transport, 2).isException());
            assertFalse("the connect is accepted", answerTo(transport, 1).isException());

            transport.doConsume(begin(id, 3));
            var session = session(id, 4);
            transport.doConsume(session);
            transport.doConsume(consumer(session, 5));
            assertFalse("got: " + answerTo(transport, 3), answerTo(transport, 3).isException());
            assertFalse("got: " + answerTo(transport, 4), answerTo(transport, 4).isException());
            assertFalse("got: " + answerTo(transport, 5), answerTo(transport, 5).isException());
            assertEquals("open transactions", 1, broker.getCurrentOpenTransactionCount());
            assertEquals("consumers", 1, consumers());
        } finally {
            connection.stop();
        }
        assertEquals("open transactions", 0, broker.getCurrentOpenTransactionCount());
        assertEquals("consumers", 0, consumers());
    }

    /**
     * Two connections can share a transport. The begin of the connection that is open stays with
     * that connection, also when the connect of the other one is being set up at that moment.
     */
    @Test(timeout = 60000)
    public void testBeginStaysWithItsOwnConnection() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "two-connections";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        var open = new ConnectionId("open");
        var openInfo = connectInfo(open, "client", "tom", "tom");
        openInfo.setCommandId(1);
        transport.doConsume(openInfo);
        assertFalse(answerTo(transport, 1).isException());

        var loginReached = new CountDownLatch(1);
        var finishLogin = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            whileBeginning = () -> {
                login.beforeLogin = () -> {
                    loginReached.countDown();
                    awaitQuietly(finishLogin);
                };
                var otherInfo = connectInfo(new ConnectionId("other"), "other-client", "tom", "wrong");
                otherInfo.setCommandId(2);
                executor.submit(() -> transport.doConsume(otherInfo));
                awaitQuietly(loginReached);
            };
            transport.doConsume(begin(open, 3));
            assertEquals("the other connect is being set up", 0, loginReached.getCount());
            finishLogin.countDown();

            assertFalse("the begin is accepted", answerTo(transport, 3).isException());
            assertTrue("the other connect is refused", Wait.waitFor(() -> answerTo(transport, 2) != null, 10000, 10)
                    && answerTo(transport, 2).isException());
            assertEquals("open transactions", 1, broker.getCurrentOpenTransactionCount());
        } finally {
            finishLogin.countDown();
            executor.shutdownNow();
            connection.stop();
        }
        assertEquals("open transactions", 0, broker.getCurrentOpenTransactionCount());
    }

    /**
     * A bridge sends its BrokerInfo before it connects. One that arrives while the connect of
     * the transport is being set up is refused: the login may have been decided without it.
     */
    @Test(timeout = 60000)
    public void testBrokerInfoDuringConnectIsRefused() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "bridge";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        var brokerInfo = new BrokerInfo();
        brokerInfo.setBrokerId(new BrokerId("remote"));
        brokerInfo.setBrokerName("remote");
        brokerInfo.setNetworkConnection(true);
        brokerInfo.setCommandId(2);
        brokerInfo.setResponseRequired(true);
        login.beforeLogin = () -> transport.doConsume(brokerInfo);
        var connectInfo = connectInfo(new ConnectionId("bridge"), "client", "tom", "tom");
        connectInfo.setCommandId(1);
        try {
            transport.doConsume(connectInfo);

            assertTrue("the BrokerInfo is refused", answerTo(transport, 2).isException());
            assertFalse("the connect is accepted", answerTo(transport, 1).isException());
            assertFalse("the connection is not a network connection", connection.isNetworkConnection());
        } finally {
            connection.stop();
        }
    }

    /**
     * A stop that is asked for while a connect is being set up does not find that connection.
     * The connection is marked as stopping when it is accepted, so that a command of it that
     * waits for space ends and lets the cleanup run.
     */
    @Test(timeout = 60000)
    public void testConnectionAcceptedDuringStopIsMarkedAsStopping() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "stopping";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        var id = new ConnectionId("late");
        var marked = new AtomicBoolean();
        login.beforeLogin = connection::stopAsync;
        // The broker asks for this again once the connect is accepted. The connect is still
        // under way then, so the cleanup has not run.
        var info = new ConnectionInfo(id) {
            @Override
            public boolean isManageable() {
                var context = login.lastContext;
                if (context != null) {
                    marked.set(context.getStopping().get());
                }
                return super.isManageable();
            }
        };
        info.setClientId("client");
        info.setUserName("tom");
        info.setPassword("tom");
        info.setCommandId(1);
        info.setResponseRequired(true);

        transport.doConsume(info);

        assertTrue("the connection is marked when it is accepted", marked.get());
        assertTrue(connection.getStopped().await(10, TimeUnit.SECONDS));
        assertTrue("records left: " + openIds(), Wait.waitFor(() -> openIds().isEmpty()
                && regionBroker().getClients().length == 0, 10000, 20));
    }

    /**
     * The stop is asked for first, and the connect is accepted before the cleanup has a thread.
     * The cleanup marks the connection before it waits for the commands that are under way.
     */
    @Test(timeout = 60000)
    public void testCleanupMarksConnectionThatWasAcceptedAfterTheStopWasAskedFor() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "stopping";
            }
        };
        var id = new ConnectionId("late");
        var sessionReached = new CountDownLatch(1);
        var marked = new AtomicBoolean();
        var handOverLate = new AtomicBoolean(true);
        var executor = Executors.newSingleThreadExecutor();
        // Hands the cleanup over late: by then the connect is accepted and a command of the
        // connection is under way.
        var stopFactory = new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                if (handOverLate.compareAndSet(true, false)) {
                    var info = connectInfo(id, "client", "tom", "tom");
                    info.setCommandId(1);
                    transport.doConsume(info);
                    executor.submit(() -> transport.doConsume(session(id, 2)));
                    awaitQuietly(sessionReached);
                }
                broker.getTaskRunnerFactory().execute(task);
            }
        };
        login.onAddSession = context -> {
            sessionReached.countDown();
            marked.set(becomesTrue(context.getStopping(), 10000));
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null, stopFactory);
        connection.start();
        try {
            connection.stopAsync();

            assertTrue(connection.getStopped().await(30, TimeUnit.SECONDS));
            assertFalse("the connect was accepted", answerTo(transport, 1).isException());
            assertTrue("the command that was under way saw the mark", marked.get());
        } finally {
            executor.shutdownNow();
        }
        assertTrue("records left: " + openIds(), Wait.waitFor(() -> openIds().isEmpty()
                && regionBroker().getClients().length == 0, 10000, 20));
    }

    /**
     * A client can send a connect right after its shutdown. The transport then hands it over
     * when the cleanup has run, and no later stop would remove the connection again.
     */
    @Test(timeout = 60000)
    public void testConnectOnClosedTransportIsRefused() throws Exception {
        var transport = new StubTransport() {
            @Override
            public String getRemoteAddress() {
                return "closed";
            }
        };
        var connection = new TransportConnection(connector, transport, broker.getBroker(), null,
                broker.getTaskRunnerFactory());
        connection.start();
        connection.stop();

        transport.doConsume(connectInfo(new ConnectionId("too-late"), "client", "tom", "tom"));

        assertEquals("connection ids in use", Set.of(), openIds());
        assertEquals("clients", 0, regionBroker().getClients().length);
    }

    /** A transport is never stopped to make room for itself, whatever brought a connect that far. */
    @Test(timeout = 60000)
    public void testTransportDoesNotTakeOverFromItself() throws Exception {
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", "tom"));
        var connection = onlyConnection();
        var state = connection.lookupConnectionState(id);
        var second = new TransportConnectionState(state.getInfo(), connection);

        assertThrows(IllegalStateException.class, () -> connection.claimConnectionId(state.getContext(), second));
        assertFalse("the transport stays open", connection.isStopping());
        assertEquals(Set.of(id), openIds());
        stubs.get(0).request(new SessionInfo(new SessionId(id, 1)));
    }

    /** Several reconnects at once leave one connection, and no records when that one is closed. */
    @Test(timeout = 120000)
    public void testConcurrentTakeoversLeaveOneConnection() throws Exception {
        var id = new ConnectionId("shared");
        var executor = Executors.newFixedThreadPool(8);
        try {
            for (int round = 0; round < 10; round++) {
                List<Callable<Exception>> connects = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    connects.add(() -> connect(id, "client", "tom", "tom"));
                }
                executor.invokeAll(connects);
                assertTrue("one connection is left", Wait.waitFor(() -> broker.getCurrentConnections() == 1
                        && regionBroker().getClients().length == 1 && openIds().size() == 1, 10000, 20));
            }
        } finally {
            executor.shutdownNow();
        }
        for (StubConnection stub : stubs) {
            stub.stop();
        }
        assertTrue("records left: " + openIds(), Wait.waitFor(() -> openIds().isEmpty()
                && broker.getCurrentConnections() == 0 && regionBroker().getClients().length == 0, 10000, 20));
    }

    /** A network fault that only the client sees, the case that takeover exists for. */
    @Test(timeout = 120000)
    public void testFailoverClientTakesOverDeadConnection() throws Exception {
        assertFailoverTakesOverDeadConnection("");
    }

    @Test(timeout = 60000)
    public void testFailoverClientTakesOverDeadConnectionWithoutAuthentication() throws Exception {
        restartBroker(null);
        assertFailoverTakesOverDeadConnection("?wireFormat.maxInactivityDuration=0");
    }

    @Test(timeout = 60000)
    public void testUnauthenticatedTakeoverComparesSuppliedUserNames() throws Exception {
        restartBroker(null);
        var id = new ConnectionId("shared");
        assertNull(connect(id, "client", "tom", null));
        var first = onlyConnection();

        var refusal = connect(id, "other", "bob", null);
        assertNotNull("a different supplied name must not replace the original connection", refusal);
        assertEquals("Invalid connection id.", refusal.getMessage());
        assertFalse(first.isStopping());
        assertNull(connect(id, "client", "tom", null));
    }

    private void assertFailoverTakesOverDeadConnection(String transportOptions) throws Exception {
        var proxy = new SocketProxy(connector.getConnectUri());
        try {
            connectClient("failover:(" + proxy.getUrl() + transportOptions + ")?initialReconnectDelay=10");
            var first = onlyConnection();
            sendInTransaction();

            cutOffClient(proxy);
            assertTrue("the old connection is replaced", first.getStopped().await(20, TimeUnit.SECONDS));
            session.commit();
            assertClientReceives(1);
        } finally {
            proxy.close();
        }
    }

    /**
     * The client comes back with another user name, for example because its certificate was
     * replaced by one that is mapped to another name. It has to wait until the broker has
     * noticed that its old connection is dead, and then goes on without an error.
     */
    @Test(timeout = 120000)
    public void testFailoverClientWithNewUserNameWaitsForOldConnection() throws Exception {
        runWithRenamedClient(first -> {
            var autoAck = client.createSession(false, Session.AUTO_ACKNOWLEDGE);
            autoAck.createProducer(autoAck.createQueue(QUEUE)).send(autoAck.createTextMessage("sent"));
            assertTrue("the broker has closed the old connection by itself", first.isStopping());
            // The transaction that was open when the connection died.
            session.commit();
            assertClientReceives(2);
        });
    }

    /** As for any commit that a failover interrupts, the client rolls back because it has no answer. */
    @Test(timeout = 120000)
    public void testCommitWhileFailoverClientWaitsIsRolledBack() throws Exception {
        runWithRenamedClient(first -> {
            assertThrows(TransactionRolledBackException.class, session::commit);
            sendInTransaction();
            while (true) {
                try {
                    session.commit();
                    break;
                } catch (TransactionRolledBackException stillWaiting) {
                    sendInTransaction();
                }
            }
            assertClientReceives(1);
        });
    }

    private interface WaitingClient {
        void run(TransportConnection first) throws Exception;
    }

    /** Runs while the client, with a transaction open, is refused because its old connection is still open. */
    private void runWithRenamedClient(WaitingClient test) throws Exception {
        var proxy = new SocketProxy(connector.getConnectUri());
        try {
            connectClient("failover:(" + proxy.getUrl() + "?wireFormat.maxInactivityDuration=3000)?initialReconnectDelay=10");
            var first = onlyConnection();
            sendInTransaction();

            login.renameTo = "tom-after-rotation";
            cutOffClient(proxy);
            assertTrue("refused while the old connection is open", Wait.waitFor(
                    () -> broker.getInvalidConnectionUserIdTakeoverCount() > 0, 10000, 10));
            assertFalse("not stopped by the refused connect", first.isStopping());
            test.run(first);
        } finally {
            proxy.close();
        }
    }

    private void connectClient(String uri) throws Exception {
        client = (ActiveMQConnection) new ActiveMQConnectionFactory("tom", "tom", uri).createConnection();
        client.setClientID("tom-client");
        client.start();
        session = client.createSession(true, Session.SESSION_TRANSACTED);
    }

    private void sendInTransaction() throws Exception {
        session.createProducer(session.createQueue(QUEUE)).send(session.createTextMessage("sent"));
    }

    /** The connection is open and the transaction that was open during the connects commits. */
    private void assertClientWorks() throws Exception {
        assertFalse("the client was disconnected", client.isTransportFailed());
        session.commit();
        assertClientReceives(1);
    }

    private void assertClientReceives(int count) throws Exception {
        try (var consumer = session.createConsumer(session.createQueue(QUEUE))) {
            for (int i = 0; i < count; i++) {
                assertEquals("sent", ((TextMessage) consumer.receive(10000)).getText());
            }
            assertNull(consumer.receive(200));
            session.commit();
        }
    }

    /** Drops the client's side of the proxied connection and keeps the broker's side open. */
    private static void cutOffClient(SocketProxy proxy) {
        proxy.halfClose();
    }

    /** Returns the reason the connect was refused, or null if it was accepted. */
    private Exception connect(ConnectionId id, String clientId, String user, String password) throws Exception {
        var stub = new StubConnection(TransportFactory.connect(connector.getConnectUri()));
        stubs.add(stub);
        try {
            stub.request(connectInfo(id, clientId, user, password));
            return null;
        } catch (Exception e) {
            return e;
        }
    }

    private static ConnectionInfo connectInfo(ConnectionId id, String clientId, String user, String password) {
        var info = new ConnectionInfo(id);
        info.setClientId(clientId);
        info.setUserName(user);
        info.setPassword(password);
        info.setResponseRequired(true);
        return info;
    }

    /** The connector can list a connection a moment after the broker has answered its connect. */
    private TransportConnection onlyConnection() throws Exception {
        assertTrue("connections: " + connector.getConnections(),
                Wait.waitFor(() -> connector.getConnections().size() == 1, 10000, 20));
        return connector.getConnections().get(0);
    }

    /** Keeps every thread of the broker's task pool busy until the returned latch is counted down. */
    private CountDownLatch fillTaskPool() throws Exception {
        var release = new CountDownLatch(1);
        var busy = new AtomicInteger();
        var testThread = Thread.currentThread();
        long giveUp = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (busy.get() < TASK_THREADS && System.nanoTime() < giveUp) {
            try {
                broker.getTaskRunnerFactory().execute(() -> {
                    // A full pool can hand the task back to this thread.
                    if (Thread.currentThread() != testThread) {
                        busy.incrementAndGet();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                });
            } catch (RejectedExecutionException full) {
                // The threads that are busy are counted below.
            }
            Thread.sleep(10);
        }
        assertEquals("threads of the task pool that are kept busy", TASK_THREADS, busy.get());
        return release;
    }

    private static TransactionInfo begin(ConnectionId id, int commandId) {
        var begin = new TransactionInfo(id, new LocalTransactionId(id, 1), TransactionInfo.BEGIN);
        begin.setCommandId(commandId);
        begin.setResponseRequired(true);
        return begin;
    }

    private static SessionInfo session(ConnectionId id, int commandId) {
        var session = new SessionInfo(new SessionId(id, 1));
        session.setCommandId(commandId);
        session.setResponseRequired(true);
        return session;
    }

    private static ConsumerInfo consumer(SessionInfo session, int commandId) {
        var consumer = new ConsumerInfo(new ConsumerId(session.getSessionId(), 1));
        consumer.setDestination(new ActiveMQQueue(QUEUE));
        consumer.setPrefetchSize(10);
        consumer.setCommandId(commandId);
        consumer.setResponseRequired(true);
        return consumer;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean becomesTrue(AtomicBoolean flag, long millis) {
        long giveUp = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (!flag.get() && System.nanoTime() < giveUp) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        return flag.get();
    }

    private int consumers() throws Exception {
        return broker.getDestination(new ActiveMQQueue(QUEUE)).getConsumers().size();
    }

    /** The answer of the broker to the request with that command id, or null if there is none yet. */
    private static Response answerTo(StubTransport transport, int commandId) {
        return responses(transport).stream().filter(response -> response.getCorrelationId() == commandId)
                .findFirst().orElse(null);
    }

    private static List<Response> responses(StubTransport transport) {
        return transport.getQueue().stream().filter(Response.class::isInstance).map(Response.class::cast).toList();
    }

    private RegionBroker regionBroker() {
        return (RegionBroker) broker.getRegionBroker();
    }

    private Set<ConnectionId> openIds() {
        return regionBroker().getConnectionStates().keySet();
    }
}
