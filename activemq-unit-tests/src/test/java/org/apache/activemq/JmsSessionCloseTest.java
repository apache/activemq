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
package org.apache.activemq;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.Wait;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelTest.class)
public class JmsSessionCloseTest {

    @Test(timeout = 30000)
    public void testCloseStopsIdleDedicatedRunner() throws Exception {
        var factory = new ActiveMQConnectionFactory("vm://dedicated-session-close?broker.persistent=false&broker.useJmx=false");
        factory.setAlwaysSessionAsync(true);
        factory.setUseDedicatedTaskRunner(true);
        var queue = new ActiveMQQueue("DEDICATED.SESSION.CLOSE");
        var delivered = new CountDownLatch(1);
        var dispatchThread = new AtomicReference<Thread>();

        try (var connection = factory.createConnection();
             var receivingSession = connection.createSession();
             var sendingSession = connection.createSession();
             var producer = sendingSession.createProducer(queue)) {
            receivingSession.createConsumer(queue).setMessageListener(message -> {
                dispatchThread.set(Thread.currentThread());
                delivered.countDown();
            });
            connection.start();
            producer.send(sendingSession.createMessage());
            assertTrue("Listener did not receive a message", delivered.await(5, TimeUnit.SECONDS));

            var worker = dispatchThread.get();
            try {
                assertTrue("Dedicated runner did not go idle",
                        Wait.waitFor(() -> worker.getState() == Thread.State.WAITING, 5000, 10));
                receivingSession.close();
                worker.join(5000);
                assertFalse("Dedicated runner survived session close", worker.isAlive());
            } finally {
                if (worker.isAlive()) {
                    worker.interrupt();
                }
            }
        }
    }

    /**
     * Connection.start() works on a snapshot of its sessions, so it can reach a
     * session that another thread has closed in the meantime. The closed session
     * has to stay stopped, and a later wakeup must not give it a dispatch thread.
     */
    @Test(timeout = 30000)
    public void testStartAfterCloseCreatesNoRunner() throws Exception {
        var factory = new ActiveMQConnectionFactory("vm://closed-session-start?broker.persistent=false&broker.useJmx=false");
        factory.setAlwaysSessionAsync(true);
        factory.setUseDedicatedTaskRunner(true);
        var queue = new ActiveMQQueue("CLOSED.SESSION.START");

        try (var connection = factory.createConnection()) {
            var session = (ActiveMQSession) connection.createSession();
            session.createConsumer(queue).setMessageListener(message -> {
            });
            connection.start();
            // the dedicated runner names its thread after the session
            var dispatchThreadName = "ActiveMQ Session: " + session.getSessionId();
            session.close();
            assertFalse("Dispatch thread exists after close", threadExists(dispatchThreadName));

            // what Connection.start() calls for each session in its snapshot
            session.start();
            assertFalse("Closed session was started again", session.executor.isRunning());
            session.executor.wakeup();
            assertFalse("Closed session got a dispatch thread", threadExists(dispatchThreadName));
        }
    }

    private static boolean threadExists(String name) {
        return Thread.getAllStackTraces().keySet().stream().anyMatch(thread -> name.equals(thread.getName()));
    }
}
