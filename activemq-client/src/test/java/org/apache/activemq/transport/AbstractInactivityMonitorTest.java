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

package org.apache.activemq.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;

import org.apache.activemq.command.WireFormatInfo;
import org.junit.After;
import org.junit.Test;

/**
 * The checks of all connections share two timers. These tests look at what
 * a connection leaves on them when it completes its handshake or closes.
 */
public class AbstractInactivityMonitorTest {

    private static final long NEVER = TimeUnit.HOURS.toMillis(1);

    private final List<TestMonitor> monitors = new ArrayList<>();

    @After
    public void stopMonitors() throws Exception {
        for (TestMonitor monitor : monitors) {
            monitor.stop();
        }
    }

    @Test(timeout = 30_000)
    public void closedConnectionsLeaveNothingOnTheTimers() throws Exception {
        final TestMonitor open = monitor(NEVER);
        open.start();

        for (int i = 0; i < 100; i++) {
            final TestMonitor closed = monitor(NEVER);
            closed.start();
            closed.stop();
        }

        assertEquals(1, timer("READ_CHECK_TIMER").getQueue().size());
        assertEquals(1, timer("WRITE_CHECK_TIMER").getQueue().size());

        open.stop();
        assertNull(timer("READ_CHECK_TIMER"));
        assertNull(timer("WRITE_CHECK_TIMER"));
    }

    @Test(timeout = 30_000)
    public void completedHandshakesLeaveNothingOnTheTimer() throws Exception {
        final TestMonitor waiting = monitor(NEVER);
        waiting.startConnectCheckTask(NEVER);

        for (int i = 0; i < 100; i++) {
            final TestMonitor connected = monitor(NEVER);
            connected.startConnectCheckTask(NEVER);
            assertTrue(connected.stopConnectCheckTask());
        }

        assertEquals(1, timer("READ_CHECK_TIMER").getQueue().size());
    }

    @Test(timeout = 30_000)
    public void connectTimeoutIsNotLostWhenItIsDueBeforeTheTaskIsStored() throws Exception {
        final CountDownLatch timedOut = new CountDownLatch(1);
        final TestMonitor monitor = monitor(NEVER);
        monitor.setTransportListener(new DefaultTransportListener() {
            @Override
            public void onException(IOException error) {
                timedOut.countDown();
            }
        });

        // The check is due, and its thread has time to run it, before schedule() returns
        setTimer("READ_CHECK_TIMER", new ScheduledThreadPoolExecutor(1) {
            @Override
            public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
                final ScheduledFuture<?> task = super.schedule(command, delay, unit);
                try {
                    task.get(500, TimeUnit.MILLISECONDS);
                } catch (Exception stillRunning) {
                    // it waits for the caller of this method
                }
                return task;
            }
        });

        monitor.startConnectCheckTask(1);
        assertTrue(timedOut.await(10, TimeUnit.SECONDS));
    }

    @Test(timeout = 30_000)
    public void checksGoOnAfterOneFails() throws Exception {
        final CountDownLatch checks = new CountDownLatch(3);
        final TestMonitor monitor = new TestMonitor(20, () -> {
            checks.countDown();
            throw new IllegalStateException("expected by the test");
        });
        monitors.add(monitor);
        monitor.start();
        assertTrue(checks.await(20, TimeUnit.SECONDS));
    }

    private TestMonitor monitor(long checkTime) {
        final TestMonitor monitor = new TestMonitor(checkTime, () -> 0);
        monitors.add(monitor);
        return monitor;
    }

    private static ScheduledThreadPoolExecutor timer(String name) throws Exception {
        final Field field = AbstractInactivityMonitor.class.getDeclaredField(name);
        field.setAccessible(true);
        return (ScheduledThreadPoolExecutor) field.get(null);
    }

    private static void setTimer(String name, ScheduledThreadPoolExecutor timer) throws Exception {
        final Field field = AbstractInactivityMonitor.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(null, timer);
    }

    /** A transport that does nothing. Each read check asks it for its receive counter. */
    private static Transport transport(IntSupplier receiveCounter) {
        return (Transport) Proxy.newProxyInstance(Transport.class.getClassLoader(), new Class<?>[] { Transport.class },
            (proxy, method, args) -> "getReceiveCounter".equals(method.getName()) ? receiveCounter.getAsInt() : null);
    }

    private static class TestMonitor extends AbstractInactivityMonitor {

        TestMonitor(long checkTime, IntSupplier receiveCounter) {
            super(transport(receiveCounter), null);
            setReadCheckTime(checkTime);
            setWriteCheckTime(checkTime);
            setInitialDelayTime(checkTime);
        }

        @Override
        protected void processInboundWireFormatInfo(WireFormatInfo info) throws IOException {
        }

        @Override
        protected void processOutboundWireFormatInfo(WireFormatInfo info) throws IOException {
        }

        @Override
        protected boolean configuredOk() throws IOException {
            return true;
        }
    }
}
