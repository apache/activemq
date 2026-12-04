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
}
