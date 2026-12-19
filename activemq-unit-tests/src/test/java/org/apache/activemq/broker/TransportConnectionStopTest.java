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
import static org.junit.Assert.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.command.ProducerId;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.ShutdownInfo;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.transport.StubTransport;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.ServiceStopper;
import org.apache.activemq.util.Wait;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * A connection stops on another thread. The JVM can fail to create one, with an
 * OutOfMemoryError that says "unable to create native thread". That must not reach the
 * broker: its shutdown waits for every connection, and it has one thread for all of its
 * scheduled tasks. The connection is still open then: it works as before, and the next stop
 * has to close it.
 */
@Category(ParallelTest.class)
public class TransportConnectionStopTest {

    private static final ActiveMQQueue QUEUE = new ActiveMQQueue("STOP.WAITS.FOR.SPACE");

    private final AtomicBoolean noThreads = new AtomicBoolean(true);
    private final CountDownLatch threadRefused = new CountDownLatch(1);
    private final CountDownLatch refuseThread = new CountDownLatch(1);
    private final CountDownLatch stopTaskHasThread = new CountDownLatch(1);
    private final HeldTransport transport = new HeldTransport();
    private volatile boolean holdRefusal;
    private volatile Runnable beforeStopIsAsked;
    private volatile Runnable whileStopHasNoThread;
    private volatile CountDownLatch runStopTask;
    private volatile boolean stopTaskEndsFirst;
    private ProducerId producer;
    private long messages;
    private Connection receiver;
    private MessageConsumer consumer;
    private TaskRunnerFactory stopTasks;
    private BrokerService broker;
    private TransportConnection connection;

    /** A transport that a test can keep in its stop. */
    private static final class HeldTransport extends StubTransport {
        private final CountDownLatch stopStarted = new CountDownLatch(1);
        private final CountDownLatch finishStop = new CountDownLatch(1);
        private final AtomicInteger stops = new AtomicInteger();
        private volatile boolean hold;

        @Override
        protected void doStop(ServiceStopper stopper) throws Exception {
            stops.incrementAndGet();
            stopStarted.countDown();
            if (hold) {
                finishStop.await();
            }
        }
    }

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        // The second message for a queue waits until the first one is consumed.
        PolicyEntry policy = new PolicyEntry();
        policy.setProducerFlowControl(true);
        policy.setMemoryLimit(1024);
        PolicyMap policies = new PolicyMap();
        policies.setDefaultEntry(policy);
        broker.setDestinationPolicy(policies);
        broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();

        stopTasks = new TaskRunnerFactory() {
            @Override
            public void execute(Runnable task) {
                if (noThreads.get()) {
                    threadRefused.countDown();
                    Runnable meanwhile = whileStopHasNoThread;
                    if (meanwhile != null) {
                        meanwhile.run();
                    }
                    if (holdRefusal) {
                        try {
                            refuseThread.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    throw new OutOfMemoryError("unable to create native thread");
                }
                CountDownLatch run = runStopTask;
                if (run == null && !stopTaskEndsFirst) {
                    super.execute(task);
                    return;
                }
                Thread thread = new Thread(() -> {
                    try {
                        if (run != null) {
                            run.await();
                        }
                        task.run();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                thread.setDaemon(true);
                thread.start();
                stopTaskHasThread.countDown();
                if (stopTaskEndsFirst) {
                    try {
                        thread.join();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        };
        // The connector lists the connection once it has started, so the broker stops it too.
        connection = new TransportConnection(broker.getTransportConnectors().get(0), transport,
                broker.getBroker(), null, stopTasks) {
            @Override
            public void stopAsync() {
                Runnable before = beforeStopIsAsked;
                if (before != null) {
                    beforeStopIsAsked = null;
                    before.run();
                }
                super.stopAsync();
            }
        };
        connection.start();
    }

    @After
    public void tearDown() throws Exception {
        refuseThread.countDown();
        transport.finishStop.countDown();
        CountDownLatch run = runStopTask;
        if (run != null) {
            run.countDown();
        }
        if (receiver != null) {
            receiver.close();
        }
        if (broker.isStarted()) {
            // Not with broker.stop() alone, it would wait for ever if a test has failed.
            Thread stopping = new Thread(() -> {
                try {
                    broker.stop();
                } catch (Exception e) {
                    // the test has its result
                }
            });
            stopping.setDaemon(true);
            stopping.start();
            stopping.join(10000);
        }
        stopTasks.shutdownNow();
    }

    @Test(timeout = 30000)
    public void testBrokerStopsWhenConnectionCannotGetAThread() throws Exception {
        connection.stopAsync();
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));
        assertEquals("the connection is still open", 1, connection.getStopped().getCount());
        assertFalse("the next stop tries again", connection.isStopping());

        broker.stop();
        broker.waitUntilStopped();
        assertEquals("no stop has found a thread", 0, transport.stops.get());
        assertEquals("the connection is still open", 1, connection.getStopped().getCount());
    }

    /** The first stop has found no thread, the second one has. Whoever waits for the second waits for its cleanup. */
    @Test(timeout = 30000)
    public void testStopWaitsForCleanupAfterStopThatCouldNotGetAThread() throws Exception {
        connection.stopAsync();
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));

        noThreads.set(false);
        transport.hold = true;
        Thread stop = stopOnAnotherThread();
        assertTrue("the second stop has a thread", transport.stopStarted.await(5, TimeUnit.SECONDS));
        stop.join(500);
        assertTrue("stop() waits while the transport is closing", stop.isAlive());
        assertEquals("the cleanup has not finished", 1, connection.getStopped().getCount());

        transport.finishStop.countDown();
        stop.join(5000);
        assertFalse("stop() returns after the cleanup", stop.isAlive());
        assertEquals(0, connection.getStopped().getCount());
        assertEquals(1, transport.stops.get());
    }

    /** One thread waits for a stop that another thread has asked for, and that stop finds no thread. */
    @Test(timeout = 30000)
    public void testStopReturnsWhenStopOfAnotherThreadCannotGetAThread() throws Exception {
        holdRefusal = true;
        Thread asking = new Thread(connection::stopAsync);
        asking.setDaemon(true);
        asking.start();
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));

        Thread stop = stopOnAnotherThread();
        assertTrue("stop() waits for the stop that is under way",
                Wait.waitFor(() -> stop.getState() == Thread.State.TIMED_WAITING, 5000, 10));

        refuseThread.countDown();
        stop.join(5000);
        assertFalse("stop() does not wait for a cleanup that nothing runs", stop.isAlive());
        assertEquals("the connection is still open", 1, connection.getStopped().getCount());
        assertFalse("the next stop tries again", connection.isStopping());
    }

    /**
     * The stop of another thread finds no thread at the moment that stop() asks for its own,
     * and its own gets one.
     */
    @Test(timeout = 30000)
    public void testStopWaitsForItsOwnCleanupWhenStopOfAnotherThreadCouldNotGetAThread() throws Exception {
        holdRefusal = true;
        Thread asking = new Thread(connection::stopAsync);
        asking.setDaemon(true);
        asking.start();
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));

        transport.hold = true;
        beforeStopIsAsked = () -> {
            refuseThread.countDown();
            try {
                asking.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            noThreads.set(false);
        };
        Thread stop = stopOnAnotherThread();
        assertTrue("the stop of this thread has a thread", transport.stopStarted.await(5, TimeUnit.SECONDS));
        stop.join(500);
        assertTrue("stop() waits while the transport is closing", stop.isAlive());

        transport.finishStop.countDown();
        stop.join(5000);
        assertFalse("stop() returns after the cleanup", stop.isAlive());
        assertEquals(0, connection.getStopped().getCount());
        assertEquals(1, transport.stops.get());
    }

    /** The connection stays open after a stop without a thread, so a send that has to wait for space still arrives. */
    @Test(timeout = 60000)
    public void testSendWaitsForSpaceAfterStopThatCouldNotGetAThread() throws Exception {
        register();
        send().join(5000);
        assertEquals("the first message fills the queue", 1, enqueued());

        connection.stopAsync();
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));

        Thread waiting = send();
        assertTrue("the send waits for space", Wait.waitFor(() -> blockedSends() == 1, 5000, 10));
        // While it waits it looks once a second whether the connection is closing.
        waiting.join(2500);
        assertTrue("the send still waits", waiting.isAlive());

        assertNotNull("the first message is consumed, which makes space", receive());
        waiting.join(10000);
        assertFalse(waiting.isAlive());
        assertEquals("the second message arrives", 2, enqueued());
        assertNotNull(receive());
    }

    /**
     * A stop that has a thread tells a send that waits for space to give up. The cleanup does
     * that itself and before anything else, as it has to wait for the send.
     */
    @Test(timeout = 60000)
    public void testStopEndsSendThatWaitsForSpace() throws Exception {
        noThreads.set(false);
        stopTaskEndsFirst = true;
        register();
        send().join(5000);
        Thread waiting = send();
        assertTrue("the send waits for space", Wait.waitFor(() -> blockedSends() == 1, 5000, 10));

        Thread stop = stopOnAnotherThread();
        stop.join(15000);
        assertFalse("stop() returns", stop.isAlive());
        waiting.join(5000);
        assertFalse(waiting.isAlive());
        assertEquals("the send that waited was given up", 1, enqueued());
        assertEquals(0, connection.getStopped().getCount());
    }

    /** Until its stop has a thread a connection is not closing: it is not marked as stopping and goes on dispatching. */
    @Test(timeout = 30000)
    public void testConnectionIsNotMarkedAsStoppingWhileItsStopHasNoThread() throws Exception {
        ConnectionContext context = register();
        AtomicBoolean marked = new AtomicBoolean();
        whileStopHasNoThread = () -> {
            marked.set(connection.isStopping() || context.getStopping().get());
            // What the dispatcher of the connection does when it runs at this moment.
            connection.iterate();
        };

        connection.stopAsync();
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));
        assertFalse("marked as stopping without a thread for the cleanup", marked.get());
        assertFalse(connection.isStopping());
        assertFalse(context.getStopping().get());
        assertFalse("the client is told that the connection shuts down",
                transport.getQueue().stream().anyMatch(ShutdownInfo.class::isInstance));
    }

    /**
     * The stop of one thread has found no thread. The stop of a second thread has one, but its
     * cleanup has not begun and the connection is not marked yet. stop() waits for that cleanup.
     */
    @Test(timeout = 30000)
    public void testStopWaitsForCleanupOfAnotherThreadThatHasNotBegun() throws Exception {
        holdRefusal = true;
        Thread first = new Thread(connection::stopAsync);
        first.setDaemon(true);
        first.start();
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));

        CountDownLatch run = new CountDownLatch(1);
        runStopTask = run;
        stopTaskEndsFirst = true;
        beforeStopIsAsked = () -> {
            refuseThread.countDown();
            try {
                first.join(5000);
                noThreads.set(false);
                Thread second = new Thread(connection::stopAsync);
                second.setDaemon(true);
                second.start();
                stopTaskHasThread.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        Thread stop = stopOnAnotherThread();
        assertTrue("the second stop has a thread", stopTaskHasThread.await(5, TimeUnit.SECONDS));
        stop.join(500);
        assertTrue("stop() waits for the cleanup that has a thread", stop.isAlive());
        assertEquals(1, connection.getStopped().getCount());

        run.countDown();
        stop.join(5000);
        assertFalse("stop() returns after the cleanup", stop.isAlive());
        assertEquals(0, connection.getStopped().getCount());
        assertEquals(1, transport.stops.get());
    }

    /** Once its stop has a thread the connection is closing, also before the cleanup has begun. */
    @Test(timeout = 30000)
    public void testConnectionIsMarkedAsStoppingOnceItsStopHasAThread() throws Exception {
        noThreads.set(false);
        ConnectionContext context = register();
        CountDownLatch run = new CountDownLatch(1);
        runStopTask = run;

        connection.stopAsync();
        assertTrue(connection.isStopping());
        assertTrue(context.getStopping().get());
        assertEquals("the cleanup has not run", 1, connection.getStopped().getCount());

        run.countDown();
        assertTrue(connection.getStopped().await(10, TimeUnit.SECONDS));
    }

    @Test(timeout = 30000)
    public void testSchedulerKeepsRunningWhenDelayedStopCannotGetAThread() throws Exception {
        connection.delayedStop(10, "test", null);
        assertTrue(threadRefused.await(5, TimeUnit.SECONDS));

        CountDownLatch nextTask = new CountDownLatch(1);
        broker.getScheduler().executeAfterDelay(nextTask::countDown, 10);
        assertTrue("the broker runs the next task", nextTask.await(5, TimeUnit.SECONDS));
    }

    /** Registers the connection with the broker, and a producer without a window. */
    private ConnectionContext register() throws Exception {
        ConnectionId id = new ConnectionId("stop-test");
        ConnectionInfo info = new ConnectionInfo(id);
        info.setClientId("stop-test");
        transport.doConsume(info);
        SessionId session = new SessionId(id, 1);
        transport.doConsume(new SessionInfo(session));
        producer = new ProducerId(session, 1);
        transport.doConsume(new ProducerInfo(producer));
        return connection.lookupConnectionState(id).getContext();
    }

    /** Sends without asking for an answer. The broker makes such a send wait for space on the thread of the command. */
    private Thread send() throws Exception {
        ActiveMQBytesMessage message = new ActiveMQBytesMessage();
        message.setMessageId(new MessageId(producer, ++messages));
        message.setProducerId(producer);
        message.setDestination(QUEUE);
        message.setContent(new ByteSequence(new byte[2048]));
        message.setResponseRequired(false);
        Thread sending = new Thread(() -> transport.doConsume(message));
        sending.setDaemon(true);
        sending.start();
        return sending;
    }

    private Message receive() throws Exception {
        if (consumer == null) {
            receiver = new ActiveMQConnectionFactory(
                    broker.getTransportConnectors().get(0).getPublishableConnectString()).createConnection();
            receiver.start();
            consumer = receiver.createSession(false, Session.AUTO_ACKNOWLEDGE).createConsumer(QUEUE);
        }
        return consumer.receive(10000);
    }

    private long enqueued() throws Exception {
        return broker.getDestination(QUEUE).getDestinationStatistics().getEnqueues().getCount();
    }

    private long blockedSends() throws Exception {
        return broker.getDestination(QUEUE).getDestinationStatistics().getBlockedSends().getCount();
    }

    private Thread stopOnAnotherThread() {
        Thread stop = new Thread(() -> {
            try {
                connection.stop();
            } catch (Exception e) {
                // the test looks at the connection
            }
        });
        stop.setDaemon(true);
        stop.start();
        return stop;
    }
}
