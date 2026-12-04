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

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.SocketException;
import java.net.URI;
import java.net.UnknownHostException;

import javax.net.ServerSocketFactory;

import org.junit.Test;

/**
 * Checks that a failed {@link TcpTransportServer#bind()} releases the socket it has
 * already bound, and does not leave the field pointing at a closed socket.
 */
public class TcpTransportServerBindTest {

    private static final String BIND_URI = "tcp://localhost:0";

    private final TcpTransportFactory transportFactory = new TcpTransportFactory();

    /**
     * Releases a real bound socket whose first configuration step fails, which is
     * what configureServerSocket() does before it looks at the transport options.
     */
    @Test
    public void testSocketIsClosedWhenSocketConfigurationFails() throws Exception {
        final ServerSocket[] created = new ServerSocket[1];
        ServerSocketFactory serverSocketFactory = new ServerSocketFactory() {
            @Override
            public ServerSocket createServerSocket() throws IOException {
                return created[0] = new FailingServerSocket();
            }

            @Override
            public ServerSocket createServerSocket(int port) throws IOException {
                return created[0] = new FailingServerSocket();
            }

            @Override
            public ServerSocket createServerSocket(int port, int backlog) throws IOException {
                return created[0] = new FailingServerSocket();
            }

            @Override
            public ServerSocket createServerSocket(int port, int backlog, InetAddress ifAddress) throws IOException {
                return created[0] = new FailingServerSocket();
            }
        };
        TcpTransportServer server = new TcpTransportServer(transportFactory, new URI(BIND_URI), serverSocketFactory);

        assertThrows(IOException.class, server::bind);

        assertNotNull("the server socket should have been created", created[0]);
        assertTrue("the socket of a failed bind must be closed", created[0].isClosed());
        assertNull("the server must not keep a reference to the closed socket", server.serverSocket);
    }

    /**
     * resolveHostName() throws UnknownHostException, which the bind() method did not
     * catch before, so the socket stayed bound with nothing left to close it.
     */
    @Test
    public void testSocketIsClosedWhenHostNameResolutionFails() throws Exception {
        final ServerSocket[] bound = new ServerSocket[1];
        TcpTransportServer server = new TcpTransportServer(transportFactory, new URI(BIND_URI), ServerSocketFactory.getDefault()) {
            @Override
            protected String resolveHostName(ServerSocket socket, InetAddress bindAddress) throws UnknownHostException {
                bound[0] = socket;
                throw new UnknownHostException("injected failure");
            }
        };

        assertThrows(IOException.class, server::bind);

        assertNotNull("the server socket should have been created", bound[0]);
        assertTrue("the socket of a failed bind must be closed", bound[0].isClosed());
        assertNull("the server must not keep a reference to the closed socket", server.serverSocket);
    }

    private static final class FailingServerSocket extends ServerSocket {

        private FailingServerSocket() throws IOException {
            bind(new InetSocketAddress("localhost", 0));
        }

        @Override
        public void setSoTimeout(int timeout) throws SocketException {
            throw new SocketException("injected failure");
        }
    }
}
