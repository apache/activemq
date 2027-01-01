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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.CompletionListener;
import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;

import org.apache.activemq.broker.BrokerService;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Sends with a CompletionListener: a callback may send again, on its own session or another one,
 * callbacks keep the send order, a callback never runs on the thread that sent its message, and
 * closing a producer waits for its queued callbacks.
 */
public class CompletionListenerAsyncSendTest {

    private BrokerService broker;
    private Connection connection;

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.addConnector("vm://localhost");
        broker.start();
        broker.waitUntilStarted();
        final String uri = broker.getTransportConnectors().get(0).getPublishableConnectString();
        connection = new ActiveMQConnectionFactory(uri).createConnection();
        connection.start();
    }

    @After
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60000)
    public void testSendFromCompletionListenerDoesNotDeadlock() throws Exception {
        final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        final MessageProducer producer = session.createProducer(session.createQueue("nested"));
        final CountDownLatch innerCompleted = new CountDownLatch(1);
        final AtomicReference<Thread> outerCallbackThread = new AtomicReference<>();
        final AtomicReference<Thread> innerSenderThread = new AtomicReference<>();
        final AtomicReference<Thread> innerCallbackThread = new AtomicReference<>();
        final AtomicReference<Exception> failure = new AtomicReference<>();

        producer.send(session.createTextMessage("outer"), new Listener(failure) {
            @Override
            public void onCompletion(final Message message) {
                outerCallbackThread.set(Thread.currentThread());
                try {
                    innerSenderThread.set(Thread.currentThread());
                    producer.send(session.createTextMessage("inner"), new Listener(failure) {
                        @Override
                        public void onCompletion(final Message inner) {
                            innerCallbackThread.set(Thread.currentThread());
                            innerCompleted.countDown();
                        }
                    });
                } catch (final Exception e) {
                    failure.set(e);
                }
            }
        });

        assertTrue("send from a CompletionListener did not complete", innerCompleted.await(10, TimeUnit.SECONDS));
        assertNull(failure.get());
        assertNotSame("callback ran on the thread that called send", Thread.currentThread(), outerCallbackThread.get());
        assertNotNull(innerCallbackThread.get());
        assertNotSame("nested callback ran on the thread that called send", innerSenderThread.get(), innerCallbackThread.get());
    }

    @Test(timeout = 60000)
    public void testCrossSessionSendsFromCompletionListenersDoNotDeadlock() throws Exception {
        final Session first = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        final Session second = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        final MessageProducer firstProducer = first.createProducer(first.createQueue("cross.first"));
        final MessageProducer secondProducer = second.createProducer(second.createQueue("cross.second"));
        final CountDownLatch lastCompleted = new CountDownLatch(1);
        final AtomicReference<Exception> failure = new AtomicReference<>();

        // first session callback sends on the second session, whose callback sends back on the first
        firstProducer.send(first.createTextMessage("1"), new Listener(failure) {
            @Override
            public void onCompletion(final Message message) {
                try {
                    secondProducer.send(second.createTextMessage("2"), new Listener(failure) {
                        @Override
                        public void onCompletion(final Message message) {
                            try {
                                firstProducer.send(first.createTextMessage("3"), new Listener(failure) {
                                    @Override
                                    public void onCompletion(final Message message) {
                                        lastCompleted.countDown();
                                    }
                                });
                            } catch (final Exception e) {
                                failure.set(e);
                            }
                        }
                    });
                } catch (final Exception e) {
                    failure.set(e);
                }
            }
        });

        assertTrue("cross-session sends from CompletionListeners did not complete", lastCompleted.await(10, TimeUnit.SECONDS));
        assertNull(failure.get());
    }

    @Test(timeout = 60000)
    public void testProducerCloseWaitsForQueuedCompletionListener() throws Exception {
        final Session first = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        final Session second = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        final MessageProducer firstProducer = first.createProducer(first.createQueue("close.first"));
        final MessageProducer secondProducer = second.createProducer(second.createQueue("close.second"));
        final CountDownLatch inSecondCallback = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch closed = new CountDownLatch(1);
        final AtomicReference<Exception> failure = new AtomicReference<>();

        // the second session is only used from the first session's callback, so its callback is still queued
        // when the application goes on to close the second producer
        firstProducer.send(first.createTextMessage("1"), new Listener(failure) {
            @Override
            public void onCompletion(final Message message) {
                try {
                    secondProducer.send(second.createTextMessage("2"), new Listener(failure) {
                        @Override
                        public void onCompletion(final Message message) {
                            inSecondCallback.countDown();
                            try {
                                release.await(30, TimeUnit.SECONDS);
                            } catch (final InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    });
                } catch (final Exception e) {
                    failure.set(e);
                }
            }
        });
        assertTrue(inSecondCallback.await(10, TimeUnit.SECONDS));

        final Thread closer = new Thread(() -> {
            try {
                secondProducer.close();
            } catch (final Exception e) {
                failure.set(e);
            }
            closed.countDown();
        }, "producer-closer");
        closer.start();

        assertFalse("producer close returned while its CompletionListener was running",
            closed.await(500, TimeUnit.MILLISECONDS));
        release.countDown();
        assertTrue(closed.await(10, TimeUnit.SECONDS));
        assertNull(failure.get());
    }

    @Test(timeout = 60000)
    public void testCompletionListenersRunInSendOrder() throws Exception {
        final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        final MessageProducer producer = session.createProducer(session.createQueue("order"));
        final int count = 50;
        final List<String> completedOrder = new CopyOnWriteArrayList<>();
        final CountDownLatch completed = new CountDownLatch(count);
        final AtomicReference<Exception> failure = new AtomicReference<>();

        // each callback sends the next message, so nested and top-level callbacks are interleaved
        producer.send(numbered(session, 0), new Listener(failure) {
            @Override
            public void onCompletion(final Message message) {
                try {
                    final int seq = Integer.parseInt(message.getStringProperty("seq"));
                    completedOrder.add(Integer.toString(seq));
                    completed.countDown();
                    if (seq + 1 < count) {
                        producer.send(numbered(session, seq + 1), this);
                    }
                } catch (final Exception e) {
                    failure.set(e);
                }
            }
        });

        assertTrue(completed.await(30, TimeUnit.SECONDS));
        assertNull(failure.get());
        for (int i = 0; i < count; i++) {
            assertEquals(Integer.toString(i), completedOrder.get(i));
        }
    }

    private static Message numbered(final Session session, final int seq) throws Exception {
        final Message message = session.createMessage();
        message.setStringProperty("seq", Integer.toString(seq));
        return message;
    }

    private abstract static class Listener implements CompletionListener {

        private final AtomicReference<Exception> failure;

        Listener(final AtomicReference<Exception> failure) {
            this.failure = failure;
        }

        @Override
        public void onException(final Message message, final Exception exception) {
            failure.set(exception);
        }
    }
}
