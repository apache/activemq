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
import java.io.InputStream;
import java.io.OutputStream;
import java.net.SocketException;
import java.net.URI;
import java.security.cert.X509Certificate;
import java.util.HashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.transport.InactivityIOException;
import org.apache.activemq.transport.InactivityMonitor;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportSupport;
import org.apache.activemq.transport.tcp.SslTransport;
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

    @Test(timeout = 10000)
    public void testConnectAttemptTimeoutCancelsSslHandshake() throws Exception {
        CountDownLatch handshakeStarted = new CountDownLatch(1);
        CountDownLatch socketClosed = new CountDownLatch(1);
        SocketException handshakeFailure = new SocketException("SSL socket closed");
        SSLSocket socket = mock(SSLSocket.class);
        when(socket.getSSLParameters()).thenReturn(new SSLParameters());
        when(socket.getInputStream()).thenReturn(InputStream.nullInputStream());
        when(socket.getOutputStream()).thenReturn(OutputStream.nullOutputStream());
        doAnswer(invocation -> {
            handshakeStarted.countDown();
            socketClosed.await();
            throw handshakeFailure;
        }).when(socket).startHandshake();
        doAnswer(invocation -> {
            socketClosed.countDown();
            return null;
        }).when(socket).close();

        OpenWireFormat wireFormat = new OpenWireFormat();
        SslTransport transport = new SslTransport(wireFormat, socket);
        transport.setCloseAsync(false);
        InactivityMonitor monitor = new InactivityMonitor(transport, wireFormat);
        monitor.setConnectAttemptTimeout(0);
        TransportConnector connector = new TransportConnector();
        connector.setUri(URI.create("ssl://startup-test"));
        TransportConnection connection = createConnection(connector, monitor);
        FutureTask<Void> startup = new FutureTask<>(() -> {
            connection.start();
            return null;
        });
        Thread startupThread = new Thread(startup, "SSL connection startup");
        startupThread.setDaemon(true);
        startupThread.start();
        try {
            assertTrue("TLS handshake did not start", handshakeStarted.await(3, TimeUnit.SECONDS));
            // Arm the production timeout only once the handshake is blocked.
            monitor.startConnectCheckTask(100);
            ExecutionException error = assertThrows(ExecutionException.class, () -> startup.get(3, TimeUnit.SECONDS));
            assertSame(handshakeFailure, error.getCause());
            assertTrue("Connect timeout must trigger cleanup", connection.transportException.get() instanceof InactivityIOException);
            assertTrue("Failed startup must dispose the transport", transport.isDisposed());
            assertTrue("Failed startup must not register a connection", connector.getConnections().isEmpty());
        } finally {
            socketClosed.countDown();
            connection.stop();
        }
    }

    private void assertStartupFailure(Throwable failure) throws Exception {
        TransportConnector connector = new TransportConnector();
        connector.setUri(URI.create("vm://startup-test"));
        FailingTransport transport = new FailingTransport(failure);
        TransportConnection connection = createConnection(connector, transport);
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

    private TransportConnection createConnection(TransportConnector connector, Transport transport) {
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
        return new TransportConnection(connector, transport, broker, null, stopTasks);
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
