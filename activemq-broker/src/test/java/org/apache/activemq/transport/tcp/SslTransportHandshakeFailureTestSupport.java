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
package org.apache.activemq.transport.tcp;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.BrokerServiceAware;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.transport.DefaultTransportListener;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.ServiceStopper;
import org.junit.Test;

/**
 * Shared checks for TLS startup ordering and error propagation across transport
 * types. An initial handshake failure, including an {@link OutOfMemoryError},
 * must reach the startup caller without starting command processing or handing
 * the connection from Auto detection to a protocol transport.
 *
 * <p>Protocol-specific subclasses exercise their registered server factories
 * over blocking SSL, NIO SSL, Auto SSL, and Auto NIO SSL. Each combination has
 * valid protocol bytes waiting to be read: failure cases assert no command
 * delivery or Auto handoff, while successful-handshake controls verify that
 * those same bytes reach the intended protocol parser.
 *
 * <p>Handshake failures are injected through test TLS sockets and engines for
 * deterministic coverage without exhausting the heap.
 */
public abstract class SslTransportHandshakeFailureTestSupport {
    protected static final String CLIENT_ID = "handshake-regression-client";
    private static final FactoryFinder<TransportFactory> FACTORIES = new FactoryFinder<>(
            "META-INF/services/org/apache/activemq/transport/", TransportFactory.class, null);

    private final String protocol;
    private final String mode;

    protected SslTransportHandshakeFailureTestSupport(String protocol, String mode) {
        this.protocol = protocol;
        this.mode = mode;
    }

    @Test(timeout = 5000)
    public void testHandshakeErrorPreventsProtocolCommands() throws Exception {
        Error failure = new OutOfMemoryError("injected initial handshake failure");
        Fixture fixture = new Fixture(failure);
        try (fixture) {
            Throwable thrown = assertThrows(Throwable.class, fixture::start);
            while (thrown != failure && thrown.getCause() != null) {
                thrown = thrown.getCause();
            }
            assertSame("The initial handshake failure must reach the startup caller", failure, thrown);
            assertFalse(fixture.handshakeComplete.get());
            if (mode.startsWith("auto")) {
                assertNull("Auto detection must not hand a failed TLS connection to a protocol transport", fixture.transport);
            } else {
                assertNotNull(fixture.transport);
                assertFalse("Failed TLS startup must not leave the protocol transport running", fixture.transport.isStarted());
            }
            assertTrue("Pending protocol commands must not reach the listener", fixture.commands.isEmpty());
        }
        assertTrue("Cleanup must not deliver pending protocol commands", fixture.commands.isEmpty());
    }

    @Test(timeout = 5000)
    public void testSuccessfulHandshakeDeliversProtocolCommandWithoutRenegotiation() throws Exception {
        try (Fixture fixture = new Fixture(null)) {
            fixture.start();
            Object command = fixture.commands.poll(2, TimeUnit.SECONDS);
            if (command instanceof WireFormatInfo) {
                command = fixture.commands.poll(2, TimeUnit.SECONDS);
            }
            assertNotNull("The pending protocol command must be readable after a successful handshake", command);
            assertProtocolCommand(command);
            assertFalse("No protocol command may arrive before the handshake completes", fixture.earlyCommand.get());
        }
    }

    protected abstract void assertProtocolCommand(Object command) throws Exception;

    protected abstract byte[] protocolBytes() throws Exception;

    private static final class TestSSLContext extends SSLContext {
        private TestSSLContext(SSLContext delegate, SSLEngine engine) {
            super(new SSLContextSpi() {
                @Override
                protected SSLEngine engineCreateSSLEngine() {
                    return engine;
                }

                @Override
                protected SSLEngine engineCreateSSLEngine(String host, int port) {
                    return engine;
                }

                @Override
                protected SSLServerSocketFactory engineGetServerSocketFactory() {
                    return delegate.getServerSocketFactory();
                }

                @Override
                protected SSLSocketFactory engineGetSocketFactory() {
                    return delegate.getSocketFactory();
                }

                @Override
                protected SSLSessionContext engineGetServerSessionContext() {
                    return delegate.getServerSessionContext();
                }

                @Override
                protected SSLSessionContext engineGetClientSessionContext() {
                    return delegate.getClientSessionContext();
                }

                @Override
                protected void engineInit(KeyManager[] keys, TrustManager[] trust, SecureRandom random) {
                    throw new UnsupportedOperationException("The test SSL context is already initialized");
                }
            }, delegate.getProvider(), delegate.getProtocol());
        }
    }

    private final class Fixture implements AutoCloseable {
        private final Error failure;
        private final AtomicBoolean handshakeAttempted = new AtomicBoolean();
        private final AtomicBoolean handshakeComplete = new AtomicBoolean();
        private final AtomicBoolean earlyCommand = new AtomicBoolean();
        private final BlockingQueue<Object> commands = new LinkedBlockingQueue<>();
        private TcpTransportServer server;
        private TcpTransport transport;
        private Socket socket;
        private SocketChannel peer;

        private Fixture(Error failure) {
            this.failure = failure;
        }

        private void handshake() {
            // Model a provider that can return application bytes if retried after an Error.
            if (handshakeAttempted.compareAndSet(false, true)) {
                if (failure != null) {
                    throw failure;
                }
                handshakeComplete.set(true);
            }
        }

        private void start() throws Exception {
            byte[] pending = protocolBytes();
            SSLSession session = mock(SSLSession.class);
            when(session.getPacketBufferSize()).thenReturn(8192);
            when(session.getApplicationBufferSize()).thenReturn(8192);
            when(session.getPeerCertificates()).thenReturn(new X509Certificate[0]);

            SSLEngine engine = mock(SSLEngine.class);
            when(engine.getSession()).thenReturn(session);
            AtomicReference<HandshakeStatus> status = new AtomicReference<>(HandshakeStatus.NEED_TASK);
            when(engine.getHandshakeStatus()).thenAnswer(invocation -> status.get());
            AtomicReference<Runnable> task = new AtomicReference<>(() -> {
                status.set(HandshakeStatus.NOT_HANDSHAKING);
                handshake();
            });
            when(engine.getDelegatedTask()).thenAnswer(invocation -> task.getAndSet(null));
            when(engine.unwrap(any(ByteBuffer.class), any(ByteBuffer.class))).thenAnswer(invocation -> {
                ByteBuffer encrypted = invocation.getArgument(0);
                ByteBuffer plain = invocation.getArgument(1);
                int count = encrypted.remaining();
                plain.put(encrypted);
                return new SSLEngineResult(SSLEngineResult.Status.OK, status.get(), count, count);
            });

            SSLContext context = new TestSSLContext(SSLContext.getDefault(), engine);
            SslContext sslContext = new SslContext() {
                @Override
                public SSLContext getSSLContext() {
                    return context;
                }
            };
            String scheme = mode.startsWith("auto") || protocol.equals("default") ? mode : protocol + "+" + mode;
            // Fresh factory instances keep connector configuration out of the global transport cache.
            TransportFactory factory = FACTORIES.newInstance(scheme);
            if (factory instanceof BrokerServiceAware) {
                ((BrokerServiceAware) factory).setBrokerService(new BrokerService());
            }
            String options = "?transport.needClientAuth=true&transport.verifyHostName=false";
            if (mode.startsWith("auto")) {
                options += "&auto.protocols=" + protocol + "&protocolDetectionTimeOut=2000";
            }
            SslContext previousContext = SslContext.getCurrentSslContext();
            SslContext.setCurrentSslContext(sslContext);
            try {
                server = (TcpTransportServer) factory.doBind(new URI(scheme + "://localhost:0" + options));
            } finally {
                SslContext.setCurrentSslContext(previousContext);
            }

            if (mode.contains("nio")) {
                try (ServerSocketChannel listener = ServerSocketChannel.open()) {
                    listener.bind(new InetSocketAddress("127.0.0.1", 0));
                    peer = SocketChannel.open(listener.getLocalAddress());
                    socket = listener.accept().socket();
                }
                ByteBuffer data = ByteBuffer.wrap(pending);
                while (data.hasRemaining()) {
                    peer.write(data);
                }
            } else {
                InputStream input = new FilterInputStream(new ByteArrayInputStream(pending)) {
                    @Override
                    public int read() throws IOException {
                        handshake();
                        return super.read();
                    }

                    @Override
                    public int read(byte[] data, int offset, int length) throws IOException {
                        handshake();
                        return super.read(data, offset, length);
                    }
                };
                SSLSocket sslSocket = mock(SSLSocket.class);
                socket = sslSocket;
                when(sslSocket.getSession()).thenReturn(session);
                when(sslSocket.getSSLParameters()).thenReturn(new SSLParameters());
                when(sslSocket.getInputStream()).thenReturn(input);
                when(sslSocket.getOutputStream()).thenReturn(new ByteArrayOutputStream());
                doAnswer(invocation -> {
                    if (handshakeComplete.get()) {
                        throw new SSLException("Peer does not allow TLS renegotiation");
                    }
                    handshake();
                    return null;
                }).when(sslSocket).startHandshake();
            }

            // Same-package access exercises the real accepted-socket construction and Auto detection.
            TcpTransportServer.TransportInfo info = server.configureTransport(server, socket);
            transport = (TcpTransport) info.transport;
            transport.setCloseAsync(false);
            transport.setTransportListener(new DefaultTransportListener() {
                @Override
                public void onCommand(Object command) {
                    if (!handshakeComplete.get()) {
                        earlyCommand.set(true);
                    }
                    commands.add(command);
                }
            });
            transport.start();
        }

        @Override
        public void close() throws Exception {
            try {
                if (socket != null) {
                    socket.close();
                }
            } finally {
                try {
                    if (peer != null) {
                        peer.close();
                    }
                } finally {
                    ServiceStopper stopper = new ServiceStopper();
                    if (transport != null) {
                        stopper.stop(transport);
                    }
                    if (server != null) {
                        stopper.stop(server);
                    }
                    stopper.throwFirstException();
                }
            }
        }
    }
}
