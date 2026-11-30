/*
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
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.URI;
import java.security.cert.X509Certificate;
import java.util.HashMap;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.transport.TransportSupport;
import org.apache.activemq.util.ServiceStopper;
import org.apache.activemq.wireformat.WireFormat;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * Verifies connection startup error propagation and cleanup. A transport that
 * fails to start must be disposed without registering the connection, and a
 * subsequent start must not restart it. Cleanup runs inline in this fixture.
 */
@Category(ParallelTest.class)
public class TransportConnectionStartupTest {

    @Test(timeout = 5000)
    public void testStartupErrorDisposesTransport() throws Exception {
        assertStartupFailure(new AssertionError("transport startup failed"));
    }

    @Test(timeout = 5000)
    public void testStartupExceptionDisposesTransport() throws Exception {
        assertStartupFailure(new IOException("transport startup failed"));
    }

    private void assertStartupFailure(Throwable failure) throws Exception {
        Broker broker = mock(Broker.class);
        RegionBroker regionBroker = mock(RegionBroker.class);
        when(broker.getBrokerService()).thenReturn(new BrokerService());
        when(broker.getAdaptor(RegionBroker.class)).thenReturn(regionBroker);
        when(regionBroker.getConnectionStates()).thenReturn(new HashMap<>());

        // Run the real connection cleanup inline, without creating an executor.
        TaskRunnerFactory stopTasks = mock(TaskRunnerFactory.class);
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(0).run();
            return null;
        }).when(stopTasks).execute(any(Runnable.class));

        TransportConnector connector = new TransportConnector();
        connector.setUri(URI.create("vm://startup-test"));
        FailingTransport transport = new FailingTransport(failure);
        TransportConnection connection = new TransportConnection(connector, transport, broker, null, stopTasks);
        try {
            Throwable thrown = assertThrows(failure.getClass(), connection::start);
            assertSame("The original startup failure must propagate", failure, thrown);
            assertTrue("Failed startup must dispose the transport before returning", transport.isDisposed());
            assertEquals(1, transport.stopCount);
            assertTrue("Failed startup must not register a connection", connector.getConnections().isEmpty());

            connection.start();
            assertEquals("A failed connection must not restart its transport", 1, transport.startCount);
            assertTrue("A second start must not register the failed connection", connector.getConnections().isEmpty());
            assertTrue(transport.isDisposed());
        } finally {
            connection.stop();
            transport.stop();
        }
    }

    private static final class FailingTransport extends TransportSupport {
        private final Throwable failure;
        private int startCount;
        private int stopCount;

        private FailingTransport(Throwable failure) {
            this.failure = failure;
        }

        @Override
        protected void doStart() throws Exception {
            startCount++;
            // Only the first attempt fails: an erroneous restart would otherwise succeed.
            if (startCount == 1) {
                if (failure instanceof Error) {
                    throw (Error) failure;
                }
                throw (Exception) failure;
            }
        }

        @Override
        protected void doStop(ServiceStopper stopper) {
            stopCount++;
        }

        @Override
        public void oneway(Object command) {
        }

        @Override
        public String getRemoteAddress() {
            return "vm://startup-test";
        }

        @Override
        public int getReceiveCounter() {
            return 0;
        }

        @Override
        public X509Certificate[] getPeerCertificates() {
            return null;
        }

        @Override
        public void setPeerCertificates(X509Certificate[] certificates) {
        }

        @Override
        public WireFormat getWireFormat() {
            return null;
        }
    }
}
