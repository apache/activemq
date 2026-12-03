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
package org.apache.activemq.ra;

import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.JMSException;
import jakarta.jms.MessageListener;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.resource.ResourceException;
import jakarta.resource.spi.BootstrapContext;
import jakarta.resource.spi.UnavailableException;
import jakarta.resource.spi.endpoint.MessageEndpoint;
import jakarta.resource.spi.endpoint.MessageEndpointFactory;
import jakarta.resource.spi.work.RetryableWorkRejectedException;
import jakarta.resource.spi.work.Work;
import jakarta.resource.spi.work.WorkEvent;
import jakarta.resource.spi.work.WorkException;
import jakarta.resource.spi.work.WorkListener;
import jakarta.resource.spi.work.WorkManager;
import jakarta.resource.spi.work.WorkRejectedException;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

public class WorkRejectionRecoveryTest {
    @Test(timeout = 15000)
    public void sessionRecoversFromCheckedRejection() throws Exception {
        assertSessionRecovery(new WorkRejectedException("saturated"), "checked-session-rejection");
    }

    @Test(timeout = 15000)
    public void sessionRecoversFromExplicitlyRetryableInternalError() throws Exception {
        assertSessionRecovery(new RetryableWorkRejectedException("saturated", WorkException.INTERNAL), "retryable-internal-error");
    }

    @Test(timeout = 15000)
    public void sessionRecoversFromUncheckedRejection() throws Exception {
        assertSessionRecovery(new RejectedExecutionException("saturated"), "unchecked-session-rejection");
    }

    @Test(timeout = 15000)
    public void sessionRecoversFromRejectionAfterAcceptance() throws Exception {
        try (Fixture fixture = new Fixture("deferred-session-rejection")) {
            fixture.start();
            ActiveMQConnection original = fixture.worker.getConnection();
            fixture.send("pending");
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("accepted but never started"));
            fixture.awaitRetry().run();
            fixture.runAcceptedWork();
            assertEquals("pending", fixture.delivered.poll(5, TimeUnit.SECONDS));
            assertSame(original, fixture.worker.getConnection());
        }
    }

    @Test(timeout = 15000)
    public void permanentActivationRejectionIsPropagatedAndAllowsReactivation() throws Exception {
        try (Fixture fixture = new Fixture("permanent-activation-rejection")) {
            WorkRejectedException rejection = new WorkRejectedException("container internal error", WorkException.INTERNAL);
            fixture.rejection.set(rejection);
            ResourceException failure = assertThrows(ResourceException.class,
                    () -> fixture.adapter.endpointActivation(fixture.endpointFactory, fixture.spec));
            assertSame(rejection, failure.getCause());
            assertNull("permanent rejection must not schedule a retry", fixture.retries.poll());

            fixture.rejection.set(null);
            fixture.adapter.endpointActivation(fixture.endpointFactory, fixture.spec);
            fixture.runAcceptedWork();
            fixture.send("after reactivation");
            fixture.runAcceptedWork();
            assertEquals("after reactivation", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void permanentDeliveryRejectionUsesConnectionRecoveryInsteadOfRetry() throws Exception {
        try (Fixture fixture = new Fixture("permanent-delivery-rejection")) {
            fixture.start();
            ActiveMQConnection original = fixture.worker.getConnection();
            fixture.send("pending");
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("cannot recreate context", WorkException.TX_RECREATE_FAILED));
            fixture.runAcceptedWork(); // Connection recovery, not a delivery retry.
            assertNotSame(original, fixture.worker.getConnection());
            fixture.runAcceptedWork();
            assertEquals("pending", fixture.delivered.poll(5, TimeUnit.SECONDS));
            assertNull("permanent rejection must not schedule a retry", fixture.retries.poll());
        }
    }

    @Test(timeout = 15000)
    public void activationRecoversWhenContainerDoesNotSupportTimers() throws Exception {
        try (Fixture fixture = new Fixture("unsupported-container-timer")) {
            fixture.timerFailure.set(new UnsupportedOperationException("no timer service"));
            fixture.rejection.set(new WorkRejectedException("saturated"));
            fixture.adapter.endpointActivation(fixture.endpointFactory, fixture.spec);
            fixture.awaitRejection();

            fixture.send("during activation");
            fixture.rejection.set(null);
            fixture.runAcceptedWork();
            fixture.runAcceptedWork();
            assertEquals("during activation", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void deliveryRecoversOnSameConnectionWhenContainerTimerIsUnavailable() throws Exception {
        try (Fixture fixture = new Fixture("missing-delivery-timer")) {
            fixture.start();
            ActiveMQConnection original = fixture.worker.getConnection();
            fixture.timerFailure.set(new UnavailableException("timer unavailable"));
            fixture.send("pending");
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("accepted but never started"));
            fixture.runAcceptedWork();
            assertSame(original, fixture.worker.getConnection());
            assertEquals("pending", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void rejectedReconnectRecoversWhenContainerTimerIsUnavailable() throws Exception {
        try (Fixture fixture = new Fixture("missing-reconnect-timer")) {
            fixture.start();
            ActiveMQConnection original = fixture.worker.getConnection();
            fixture.timerFailure.set(new UnavailableException("timer unavailable"));
            fixture.rejection.set(new WorkRejectedException("saturated"));
            original.onAsyncException(new JMSException("connection failed"));
            fixture.awaitRejection(); // Initial reconnect rejected.
            fixture.awaitRejection(); // Stay saturated through the first fallback retry.

            fixture.send("while disconnected");
            fixture.rejection.set(null);
            fixture.runAcceptedWork();
            assertNotSame(original, fixture.worker.getConnection());
            fixture.runAcceptedWork();
            assertEquals("while disconnected", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void reconnectRecoversFromCheckedAndUncheckedRejections() throws Exception {
        try (Fixture fixture = new Fixture("reconnect-rejection")) {
            fixture.start();
            ActiveMQConnection original = fixture.worker.getConnection();
            fixture.send("before");
            fixture.runAcceptedWork();
            assertEquals("before", fixture.delivered.poll(5, TimeUnit.SECONDS));

            // The reconnect is initially accepted, then rejected before it starts.
            original.onAsyncException(new JMSException("connection failed"));
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("saturated"));
            TimerTask first = fixture.awaitRetry();
            fixture.rejection.set(new RejectedExecutionException("still saturated"));
            first.run();
            TimerTask second = fixture.awaitRetry();

            fixture.send("while disconnected");
            fixture.rejection.set(null);
            second.run();
            fixture.runAcceptedWork();
            assertNotSame(original, fixture.worker.getConnection());
            fixture.runAcceptedWork();
            assertEquals("while disconnected", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void pendingDeliveryRetryDoesNotRunAfterStop() throws Exception {
        try (Fixture fixture = new Fixture("stopped-retry")) {
            fixture.start();
            fixture.rejection.set(new WorkRejectedException("saturated"));
            fixture.send("pending");
            TimerTask retry = fixture.awaitRetry();
            fixture.worker.stop();
            fixture.rejection.set(null);
            // A timer callback can already have been dequeued when stop cancels the timer.
            retry.run();
            assertNull(fixture.accepted.poll());
            assertNull(fixture.worker.getConnection());
        }
    }

    @Test(timeout = 15000)
    public void blockedSubmissionDoesNotDelayAnotherSessionRetry() throws Exception {
        try (Fixture fixture = new Fixture("parallel-retries", 2)) {
            fixture.start();
            fixture.send("first");
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("retry first session"));
            TimerTask first = fixture.awaitRetry();
            fixture.send("second");
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("retry second session"));
            TimerTask second = fixture.awaitRetry();

            SubmissionBlock block = fixture.blockNextSubmission();
            try {
                first.run();
                assertTrue("the first retry did not enter WorkManager", block.entered.await(5, TimeUnit.SECONDS));
                second.run();
                fixture.runAcceptedWork();
                assertEquals("second", fixture.delivered.poll(5, TimeUnit.SECONDS));
            } finally {
                block.resume.countDown();
            }
            fixture.runAcceptedWork();
            assertEquals("first", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void submissionInFlightWhenStoppedCannotDeliverOnOldActivation() throws Exception {
        try (Fixture fixture = new Fixture("stop-during-retry")) {
            fixture.start();
            fixture.send("pending");
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("retry delivery"));
            TimerTask retry = fixture.awaitRetry();

            SubmissionBlock block = fixture.blockNextSubmission();
            try {
                retry.run();
                assertTrue("retry did not enter WorkManager", block.entered.await(5, TimeUnit.SECONDS));
                fixture.worker.stop();
            } finally {
                block.resume.countDown();
            }
            fixture.runAcceptedWork();
            assertNull("the stopped activation must not deliver", fixture.delivered.poll());

            fixture.adapter.endpointActivation(fixture.endpointFactory, fixture.spec);
            fixture.runAcceptedWork();
            fixture.runAcceptedWork();
            assertEquals("pending", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void blockedReconnectRetryDoesNotDelayStopOrRunOnRestartedWorker() throws Exception {
        try (Fixture fixture = new Fixture("stop-during-reconnect-retry")) {
            fixture.start();
            fixture.worker.getConnection().onAsyncException(new JMSException("connection failed"));
            fixture.awaitAcceptedWork().reject(new WorkRejectedException("retry reconnect"));
            TimerTask retry = fixture.awaitRetry();

            SubmissionBlock block = fixture.blockNextSubmission();
            Submission newActivation;
            try {
                retry.run();
                assertTrue("reconnect retry did not enter WorkManager", block.entered.await(5, TimeUnit.SECONDS));
                fixture.worker.stop();
                assertEquals("stop must return before the blocked submission is released", 1, block.resume.getCount());
                fixture.worker.start();
                newActivation = fixture.awaitAcceptedWork();
            } finally {
                block.resume.countDown();
            }
            fixture.runAcceptedWork(); // The old reconnect was accepted but must not connect.
            assertNull("stale work must not connect on behalf of the new activation", fixture.worker.getConnection());

            newActivation.work().run();
            fixture.send("after restart");
            fixture.runAcceptedWork();
            assertEquals("after restart", fixture.delivered.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test(timeout = 15000)
    public void sustainedConnectionRejectionWarnsAndStillRecovers() throws Exception {
        assertSustainedRejectionWarns(true);
    }

    @Test(timeout = 15000)
    public void sustainedDeliveryRejectionWarnsAndStillRecovers() throws Exception {
        assertSustainedRejectionWarns(false);
    }

    private static void assertSustainedRejectionWarns(boolean connectionWork) throws Exception {
        Class<?> source = connectionWork ? ActiveMQEndpointWorker.class : ServerSessionImpl.class;
        Logger logger = (Logger) LogManager.getLogger(source);
        BlockingQueue<Throwable> warnings = new LinkedBlockingQueue<>();
        WorkRejectedException rejection = new WorkRejectedException("sustained saturation");
        AbstractAppender appender = new AbstractAppender("rejection-warning-" + source.getSimpleName(), null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                if (event.getLevel() == Level.WARN && event.getThrown() == rejection) {
                    warnings.add(event.getThrown());
                }
            }
        };
        appender.start();
        logger.addAppender(appender);
        try (Fixture fixture = new Fixture(connectionWork ? "sustained-connect-rejection" : "sustained-delivery-rejection")) {
            if (connectionWork) {
                fixture.rejection.set(rejection);
                fixture.worker.start();
                fixture.send("pending");
            } else {
                fixture.start();
                fixture.rejection.set(rejection);
                fixture.send("pending");
            }

            for (int attempt = 0; attempt < 5; attempt++) {
                fixture.awaitRetry().run();
            }
            assertSame("sustained rejection must be visible at WARN", rejection, warnings.poll(5, TimeUnit.SECONDS));

            fixture.rejection.set(null);
            fixture.awaitRetry().run();
            if (connectionWork) {
                fixture.runAcceptedWork();
            }
            fixture.runAcceptedWork();
            assertEquals("pending", fixture.delivered.poll(5, TimeUnit.SECONDS));
        } finally {
            logger.removeAppender(appender);
            appender.stop();
        }
    }

    private static void assertSessionRecovery(Exception rejection, String brokerName) throws Exception {
        try (Fixture fixture = new Fixture(brokerName)) {
            fixture.start();
            ActiveMQConnection original = fixture.worker.getConnection();
            fixture.rejection.set(rejection);
            fixture.send("pending");
            fixture.awaitRetry().run(); // Still saturated; arrange another retry without a new dispatch.
            TimerTask retry = fixture.awaitRetry();
            fixture.rejection.set(null);
            retry.run();
            fixture.runAcceptedWork();
            assertEquals("pending", fixture.delivered.poll(5, TimeUnit.SECONDS));
            assertSame("delivery retry should not disconnect", original, fixture.worker.getConnection());
            assertNull("a listener notification plus a thrown exception must not schedule two retries", fixture.retries.poll());
        }
    }

    private record Submission(Work work, WorkListener listener) {
        void reject(WorkRejectedException failure) {
            listener.workRejected(new WorkEvent(this, WorkEvent.WORK_REJECTED, work, failure));
        }
    }

    private static final class SubmissionBlock {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);
    }

    private static final class Fixture implements AutoCloseable {
        private final BlockingQueue<Submission> accepted = new LinkedBlockingQueue<>();
        private final BlockingQueue<Exception> rejected = new LinkedBlockingQueue<>();
        private final BlockingQueue<TimerTask> retries = new LinkedBlockingQueue<>();
        private final BlockingQueue<String> delivered = new LinkedBlockingQueue<>();
        private final AtomicReference<Exception> rejection = new AtomicReference<>();
        private final AtomicReference<Exception> timerFailure = new AtomicReference<>();
        private final AtomicReference<SubmissionBlock> nextBlock = new AtomicReference<>();
        private final MessageEndpointFactory endpointFactory;
        private final ActiveMQActivationSpec spec;
        private final ActiveMQResourceAdapter adapter = new ActiveMQResourceAdapter();
        private final ActiveMQConnection producerConnection;
        private final Session producerSession;
        private final MessageProducer producer;
        private final ActiveMQEndpointWorker worker;

        private Fixture(String brokerName) throws Exception {
            this(brokerName, 1);
        }

        private Fixture(String brokerName, int maxSessions) throws Exception {
            Timer timer = mock(Timer.class);
            doAnswer(call -> retries.add(call.getArgument(0))).when(timer).schedule(any(TimerTask.class), anyLong());
            WorkManager manager = mock(WorkManager.class);
            doAnswer(call -> {
                SubmissionBlock block = nextBlock.getAndSet(null);
                if (block != null) {
                    block.entered.countDown();
                    assertTrue("submission was not released", block.resume.await(5, TimeUnit.SECONDS));
                }
                Submission submission = new Submission(call.getArgument(0), call.getArgument(3));
                Exception failure = rejection.get();
                if (failure != null) {
                    if (failure instanceof WorkRejectedException rejected) {
                        submission.reject(rejected);
                    }
                    this.rejected.add(failure);
                    throw failure;
                }
                accepted.add(submission);
                return null;
            }).when(manager).scheduleWork(any(), anyLong(), any(), any());
            BootstrapContext bootstrap = mock(BootstrapContext.class);
            when(bootstrap.createTimer()).thenAnswer(call -> {
                Exception failure = timerFailure.get();
                if (failure != null) {
                    throw failure;
                }
                return timer;
            });
            when(bootstrap.getWorkManager()).thenReturn(manager);

            MessageEndpoint endpoint = mock(MessageEndpoint.class, withSettings().extraInterfaces(MessageListener.class));
            doAnswer(call -> delivered.add(call.<TextMessage>getArgument(0).getText()))
                    .when((MessageListener) endpoint).onMessage(any());
            endpointFactory = mock(MessageEndpointFactory.class);
            when(endpointFactory.createEndpoint(any())).thenReturn(endpoint);
            spec = new ActiveMQActivationSpec();
            spec.setDestinationType(Queue.class.getName());
            spec.setDestination("rejection-test");
            spec.setMaxSessions(Integer.toString(maxSessions));
            spec.setResourceAdapter(adapter);
            spec.validate();

            String url = "vm://" + brokerName + "?broker.persistent=false";
            adapter.setServerUrl("vm://" + brokerName + "?create=false");
            adapter.start(bootstrap);
            worker = new ActiveMQEndpointWorker(adapter, new ActiveMQEndpointActivationKey(endpointFactory, spec));
            producerConnection = (ActiveMQConnection) new ActiveMQConnectionFactory(url).createConnection();
            producerSession = producerConnection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            producer = producerSession.createProducer(producerSession.createQueue(spec.getDestination()));
        }

        private void start() throws Exception {
            worker.start();
            runAcceptedWork();
        }

        private void send(String text) throws JMSException {
            producer.send(producerSession.createTextMessage(text));
        }

        private SubmissionBlock blockNextSubmission() {
            SubmissionBlock block = new SubmissionBlock();
            nextBlock.set(block);
            return block;
        }

        private void awaitRejection() throws InterruptedException {
            assertNotNull("work was not rejected", rejected.poll(5, TimeUnit.SECONDS));
        }

        private TimerTask awaitRetry() throws InterruptedException {
            TimerTask retry = retries.poll(5, TimeUnit.SECONDS);
            assertNotNull("rejected work did not arrange a retry", retry);
            return retry;
        }

        private void runAcceptedWork() throws InterruptedException {
            awaitAcceptedWork().work().run();
        }

        private Submission awaitAcceptedWork() throws InterruptedException {
            Submission submission = accepted.poll(5, TimeUnit.SECONDS);
            assertNotNull("work was not submitted to the WorkManager", submission);
            return submission;
        }

        @Override
        public void close() throws Exception {
            try {
                worker.stop();
            } finally {
                producerConnection.close();
                adapter.stop();
            }
        }
    }
}
