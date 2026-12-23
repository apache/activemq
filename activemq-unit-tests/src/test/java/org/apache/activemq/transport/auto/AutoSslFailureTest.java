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
package org.apache.activemq.transport.auto;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Collections;

import javax.net.ServerSocketFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;

import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.auto.nio.AutoNIOSSLTransportServer;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransport;
import org.apache.activemq.transport.tcp.TcpTransport.InitBuffer;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.wireformat.WireFormat;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Verifies TLS startup and protocol handoff for blocking and NIO Auto transports.
 * Injected handshake failures must propagate without handing off the connection;
 * successful controls verify that handoff preserves the socket and NIO engine.
 * Failures are injected at handshake entry, wrap, and unwrap.
 */
@Category(ParallelTest.class)
public class AutoSslFailureTest {
    @Test(timeout = 5000)
    public void testBlockingSuccessfulHandoffLeavesSocketOpen() throws Exception {
        try (BlockingServer server = new BlockingServer()) {
            SSLSocket socket = mock(SSLSocket.class);
            when(socket.getInputStream()).thenReturn(new ByteArrayInputStream(new byte[8]));
            server.configure(socket);
            verify(socket, never()).close();
            assertEquals(1, server.handoffs);
        }
    }

    @Test(timeout = 5000)
    public void testNioSuccessfulHandoffLeavesSocketOpen() throws Exception {
        SSLEngine engine = engine();
        when(engine.getHandshakeStatus()).thenReturn(HandshakeStatus.NOT_HANDSHAKING,
                HandshakeStatus.NOT_HANDSHAKING, HandshakeStatus.NEED_UNWRAP);
        when(engine.unwrap(any(ByteBuffer.class), any(ByteBuffer.class))).thenAnswer(invocation -> {
            ByteBuffer plain = invocation.getArgument(1);
            plain.put(new byte[8]);
            return new SSLEngineResult(SSLEngineResult.Status.OK, HandshakeStatus.NOT_HANDSHAKING, 0, 8);
        });
        SSLContext context = mock(SSLContext.class);
        when(context.createSSLEngine(anyString(), anyInt())).thenReturn(engine);
        when(context.createSSLEngine()).thenReturn(engine);
        try (SocketPair pair = new SocketPair(); NioServer server = new NioServer(context)) {
            server.configure(pair.accepted.socket());
            assertTrue(pair.accepted.isOpen());
            assertSame(engine, server.handedOffEngine);
            assertEquals(1, server.handoffs);
        }
    }

    @Test(timeout = 5000)
    public void testNioInitialHandshakeErrorPreventsHandoff() throws Exception {
        SSLEngine engine = engine();
        Error failure = new OutOfMemoryError("injected initial handshake failure");
        doThrow(failure).when(engine).beginHandshake();
        assertNioHandshakeFailurePreventsHandoff(engine, failure);
    }

    @Test(timeout = 5000)
    public void testNioInitialWrapErrorPreventsHandoff() throws Exception {
        SSLEngine engine = engine();
        Error failure = new AssertionError("initial handshake wrap failure");
        when(engine.getHandshakeStatus()).thenReturn(HandshakeStatus.NEED_WRAP);
        when(engine.wrap(any(ByteBuffer.class), any(ByteBuffer.class))).thenThrow(failure);
        assertNioHandshakeFailurePreventsHandoff(engine, failure);
    }

    @Test(timeout = 5000)
    public void testNioInitialUnwrapErrorPreventsHandoff() throws Exception {
        SSLEngine engine = engine();
        Error failure = new AssertionError("initial handshake unwrap failure");
        when(engine.getHandshakeStatus()).thenReturn(HandshakeStatus.NEED_UNWRAP);
        when(engine.unwrap(any(ByteBuffer.class), any(ByteBuffer.class))).thenThrow(failure);
        assertNioHandshakeFailurePreventsHandoff(engine, failure);
    }

    @Test(timeout = 5000)
    public void testNioInitialHandshakeExceptionPreventsHandoff() throws Exception {
        SSLEngine engine = engine();
        IOException failure = new SSLException("initial handshake exception");
        doThrow(failure).when(engine).beginHandshake();
        assertNioHandshakeFailurePreventsHandoff(engine, failure);
    }

    private static SSLEngine engine() {
        SSLEngine engine = mock(SSLEngine.class);
        SSLSession session = mock(SSLSession.class);
        when(engine.getSession()).thenReturn(session);
        when(session.getPacketBufferSize()).thenReturn(1024);
        when(session.getApplicationBufferSize()).thenReturn(1024);
        when(engine.getHandshakeStatus()).thenReturn(HandshakeStatus.NOT_HANDSHAKING);
        return engine;
    }

    private static void assertNioHandshakeFailurePreventsHandoff(SSLEngine engine, Throwable failure) throws Exception {
        SSLContext context = mock(SSLContext.class);
        when(context.createSSLEngine(anyString(), anyInt())).thenReturn(engine);
        when(context.createSSLEngine()).thenReturn(engine);
        try (SocketPair pair = new SocketPair(); NioServer server = new NioServer(context)) {
            assertFailure(failure, () -> server.configure(pair.accepted.socket()));
            assertEquals(0, server.handoffs);
        }
    }

    private static void assertFailure(Throwable failure, Operation operation) throws Exception {
        try {
            operation.run();
            fail("Expected injected failure");
        } catch (Throwable actual) {
            while (actual != failure && actual.getCause() != null) {
                actual = actual.getCause();
            }
            assertSame(failure, actual);
        }
    }

    private interface Operation {
        void run() throws Exception;
    }

    private static final class SocketPair implements AutoCloseable {
        final SocketChannel client;
        final SocketChannel accepted;

        SocketPair() throws IOException {
            try (ServerSocketChannel listener = ServerSocketChannel.open()) {
                listener.bind(new java.net.InetSocketAddress("localhost", 0));
                client = SocketChannel.open(listener.getLocalAddress());
                accepted = listener.accept();
            }
        }

        @Override
        public void close() throws IOException {
            try {
                accepted.close();
            } finally {
                client.close();
            }
        }
    }

    private static final class BlockingServer extends AutoSslTransportServer implements AutoCloseable {
        int handoffs;

        BlockingServer() throws Exception {
            super(new SslTransportFactory(), new URI("auto+ssl://localhost:0"),
                    (SSLServerSocketFactory) SSLServerSocketFactory.getDefault(), null, Collections.emptySet());
            setProtocolDetectionTimeOut(2000);
        }

        void configure(Socket socket) throws Exception {
            configureTransport(this, socket);
        }

        @Override
        protected ProtocolInfo detectProtocol(byte[] data) {
            return new ProtocolInfo(new SslTransportFactory(), new OpenWireFormatFactory());
        }

        @Override
        protected TcpTransport createTransport(Socket socket, WireFormat format,
                TcpTransportFactory factory, InitBuffer buffer) throws IOException {
            handoffs++;
            return super.createTransport(socket, format, factory, buffer);
        }

        @Override
        public void close() {
            newConnectionExecutor.shutdownNow();
            protocolDetectionExecutor.shutdownNow();
        }
    }

    private static final class NioServer extends AutoNIOSSLTransportServer implements AutoCloseable {
        int handoffs;
        SSLEngine handedOffEngine;

        NioServer(SSLContext context) throws Exception {
            super(context, new TcpTransportFactory(), new URI("auto+nio+ssl://localhost:0"),
                    ServerSocketFactory.getDefault(), null, Collections.emptySet());
            setWireFormatFactory(new OpenWireFormatFactory());
            setProtocolDetectionTimeOut(2000);
        }

        void configure(Socket socket) throws Exception {
            configureTransport(this, socket);
        }

        @Override
        protected ProtocolInfo detectProtocol(byte[] data) {
            return new ProtocolInfo(new TcpTransportFactory(), new OpenWireFormatFactory());
        }

        @Override
        protected Transport createTransport(Socket socket, WireFormat format, SSLEngine engine,
                InitBuffer buffer, ByteBuffer input, TcpTransportFactory factory) throws IOException {
            handoffs++;
            handedOffEngine = engine;
            return super.createTransport(socket, format, engine, buffer, input, factory);
        }

        @Override
        public void close() {
            newConnectionExecutor.shutdownNow();
            protocolDetectionExecutor.shutdownNow();
        }
    }
}
