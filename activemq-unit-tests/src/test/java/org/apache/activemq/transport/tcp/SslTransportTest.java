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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.URI;
import java.security.cert.X509Certificate;
import java.util.concurrent.atomic.AtomicInteger;

import javax.management.remote.JMXPrincipal;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

import junit.framework.TestCase;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.transport.StubTransportListener;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.wireformat.ObjectStreamWireFormat;
import org.junit.experimental.categories.Category;
import org.apache.activemq.test.annotations.ParallelTest;

import static org.junit.Assert.assertThrows;

/**
 * Verifies SSL transport command context and startup failure handling. Injected
 * handshake failures must propagate and close the socket before startup returns,
 * leaving pending command bytes unread and the command listener untouched.
 */
@Category(ParallelTest.class)
public class SslTransportTest extends TestCase {

    SSLSocket sslSocket;
    StubTransportListener stubListener;

    String username;
    String password;
    String certDistinguishedName;

    protected void setUp() throws Exception {
        certDistinguishedName = "ThisNameIsDistinguished";
        username = "SomeUserName";
        password = "SomePassword";
    }

    protected void tearDown() throws Exception {
        super.tearDown();
    }

    private void createTransportAndConsume(boolean wantAuth, boolean needAuth) throws IOException {
        JMXPrincipal principal = new JMXPrincipal(certDistinguishedName);
        X509Certificate cert = new StubX509Certificate(principal);
        StubSSLSession sslSession = new StubSSLSession(cert);

        sslSocket = new StubSSLSocket(sslSession);
        sslSocket.setWantClientAuth(wantAuth);
        sslSocket.setNeedClientAuth(needAuth);

        SslTransport transport = new SslTransport(new ObjectStreamWireFormat(), sslSocket);

        stubListener = new StubTransportListener();

        transport.setTransportListener(stubListener);

        ConnectionInfo sentInfo = new ConnectionInfo();

        sentInfo.setUserName(username);
        sentInfo.setPassword(password);

        transport.doConsume(sentInfo);
    }

    public void testKeepClientUserName() throws IOException {
        createTransportAndConsume(true, true);

        final ConnectionInfo receivedInfo = (ConnectionInfo)stubListener.getCommands().remove();

        X509Certificate receivedCert;

        try {
            receivedCert = ((X509Certificate[])receivedInfo.getTransportContext())[0];
        } catch (Exception e) {
            receivedCert = null;
        }

        if (receivedCert == null) {
            fail("Transmitted certificate chain was not attached to ConnectionInfo.");
        }

        assertEquals("Received certificate distinguished name did not match the one transmitted.", certDistinguishedName, receivedCert.getSubjectDN().getName());

    }

    public void testHandshakeErrorClosesSocketBeforeReadingCommands() throws Exception {
        assertHandshakeFailureClosesSocket(new OutOfMemoryError("TLS handshake failed"));
    }

    public void testHandshakeExceptionClosesSocketBeforeReadingCommands() throws Exception {
        assertHandshakeFailureClosesSocket(new IOException("TLS handshake failed"));
    }

    public void testHandshakeRuntimeExceptionClosesSocketBeforeReadingCommands() throws Exception {
        assertHandshakeFailureClosesSocket(new IllegalStateException("TLS provider failed"));
    }

    public void testConnectingSideHandshakesOnce() throws Exception {
        AtomicInteger handshakes = new AtomicInteger();
        SSLSocket socket = new StubSSLSocket(null) {
            @Override
            public void connect(SocketAddress endpoint, int timeout) {
            }

            @Override
            public InputStream getInputStream() {
                return new ByteArrayInputStream(new byte[0]);
            }

            @Override
            public OutputStream getOutputStream() {
                return new ByteArrayOutputStream();
            }

            @Override
            public void startHandshake() {
                handshakes.incrementAndGet();
            }
        };
        SSLSocketFactory factory = new SSLSocketFactory() {
            @Override
            public Socket createSocket() {
                return socket;
            }

            @Override
            public Socket createSocket(Socket s, String host, int port, boolean autoClose) {
                return socket;
            }

            @Override
            public Socket createSocket(String host, int port) {
                return socket;
            }

            @Override
            public Socket createSocket(String host, int port, InetAddress localHost, int localPort) {
                return socket;
            }

            @Override
            public Socket createSocket(InetAddress host, int port) {
                return socket;
            }

            @Override
            public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) {
                return socket;
            }

            @Override
            public String[] getDefaultCipherSuites() {
                return new String[0];
            }

            @Override
            public String[] getSupportedCipherSuites() {
                return new String[0];
            }
        };
        SslTransport transport = new SslTransport(new OpenWireFormat(), factory, new URI("ssl://localhost:61617"), null, false);
        transport.setCloseAsync(false);
        transport.setTransportListener(new StubTransportListener());
        try {
            transport.start();
            assertEquals("a second handshake renegotiates the connection", 1, handshakes.get());
        } finally {
            transport.stop();
        }
    }

    private void assertHandshakeFailureClosesSocket(Throwable failure) throws Exception {
        OpenWireFormat wireFormat = new OpenWireFormat();
        ByteSequence command = wireFormat.marshal(new ConnectionInfo());
        ByteArrayInputStream input = new ByteArrayInputStream(command.getData(), command.getOffset(), command.getLength());
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        SSLSocket socket = new StubSSLSocket(null) {
            @Override
            public InputStream getInputStream() {
                return input;
            }

            @Override
            public OutputStream getOutputStream() {
                return output;
            }

            @Override
            public void startHandshake() throws IOException {
                if (failure instanceof Error) {
                    throw (Error) failure;
                }
                if (failure instanceof RuntimeException) {
                    throw (RuntimeException) failure;
                }
                throw (IOException) failure;
            }
        };
        SslTransport transport = new SslTransport(wireFormat, socket);
        transport.setVerifyHostName(false);
        transport.setCloseAsync(false);
        StubTransportListener listener = new StubTransportListener();
        transport.setTransportListener(listener);
        try {
            assertSame(failure, assertThrows(failure.getClass(), transport::start));
            assertTrue("Failed TLS socket must be closed before start returns", socket.isClosed());
            assertFalse("Failed TLS transport must not be running", transport.isStarted());
            assertEquals("Application commands must remain unread", command.getLength(), input.available());
            assertTrue("No command may reach the listener after handshake failure", listener.getCommands().isEmpty());
        } finally {
            transport.stop();
        }
    }
}
