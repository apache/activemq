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
package org.apache.activemq.transport.ws;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerRegistry;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.security.AuthenticationUser;
import org.apache.activemq.security.AuthorizationEntry;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.DefaultAuthorizationMap;
import org.apache.activemq.security.SimpleAuthenticationPlugin;
import org.apache.activemq.spring.SpringSslContext;
import org.apache.activemq.transport.stomp.Stomp;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.transport.HttpClientTransportDynamic;
import org.eclipse.jetty.io.ClientConnector;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.eclipse.jetty.websocket.client.ClientUpgradeRequest;
import org.eclipse.jetty.websocket.client.WebSocketClient;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

@RunWith(Parameterized.class)
public class WSSubProtocolSecurityTest extends WSTransportTestSupport {

    @Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][] {{"ws"}, {"wss"}});
    }

    @Parameter
    public String scheme;

    private final String id = UUID.randomUUID().toString();
    private final String propertiesBrokerName = "ws-properties-" + id;
    private final String nestedBrokerName = "ws-nested-" + id;
    private WebSocketClient client;
    private SslContextFactory.Client sslContextFactory;

    @Override
    protected BrokerService createBroker(boolean deleteMessages, boolean advisorySupport) throws Exception {
        broker = new BrokerService();
        broker.setBrokerName("ws-secured-" + id);
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);

        SimpleAuthenticationPlugin authentication = new SimpleAuthenticationPlugin(Arrays.asList(
            new AuthenticationUser("user", "password", "users")));
        authentication.setAnonymousAccessAllowed(false);
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setQueue("allowed.>");
        entry.setRead("users");
        entry.setWrite("users");
        entry.setAdmin("users");
        DefaultAuthorizationMap authorization = new DefaultAuthorizationMap();
        authorization.setAuthorizationEntries(Arrays.asList(entry));
        broker.setPlugins(new BrokerPlugin[] {authentication, new AuthorizationPlugin(authorization)});

        SpringSslContext ssl = new SpringSslContext();
        ssl.setKeyStore("src/test/resources/server.keystore");
        ssl.setKeyStoreKeyPassword("password");
        ssl.setTrustStore("src/test/resources/client.keystore");
        ssl.setTrustStorePassword("password");
        ssl.afterPropertiesSet();
        broker.setSslContext(ssl);
        TransportConnector connector = broker.addConnector(scheme + "://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        wsConnectUri = connector.getPublishableConnectURI();
        return broker;
    }

    @Override
    @Before
    public void setUp() throws Exception {
        super.setUp();
        sslContextFactory = new SslContextFactory.Client();
        sslContextFactory.setTrustAll(true);
        ClientConnector connector = new ClientConnector();
        connector.setSslContextFactory(sslContextFactory);
        client = new WebSocketClient(new HttpClient(new HttpClientTransportDynamic(connector)));
        client.start();
    }

    @Override
    @After
    public void tearDown() throws Exception {
        try {
            if (client != null) {
                client.stop();
            }
        } finally {
            try {
                // Also clean up when this regression runs against vulnerable code.
                for (String brokerName : Arrays.asList(propertiesBrokerName, nestedBrokerName)) {
                    BrokerService nested = BrokerRegistry.getInstance().lookup(brokerName);
                    if (nested != null) {
                        nested.stop();
                        nested.waitUntilStopped();
                    }
                }
            } finally {
                super.tearDown();
            }
        }
    }

    @Test(timeout = 60000)
    public void testUntrustedSubProtocolsCannotCreateTransports() throws Exception {
        AtomicInteger callbacks = new AtomicInteger();
        HttpServer callback = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        callback.createContext("/broker.properties", exchange -> {
            callbacks.incrementAndGet();
            byte[] properties = ("brokerName=" + propertiesBrokerName + "\n"
                + "persistent=false\nuseJmx=false\nadvisorySupport=false\n")
                .getBytes(StandardCharsets.ISO_8859_1);
            try {
                exchange.sendResponseHeaders(200, properties.length);
                exchange.getResponseBody().write(properties);
            } finally {
                exchange.close();
            }
        });
        callback.start();
        try {
            String propertiesPayload = "vm://" + propertiesBrokerName
                + "?brokerConfig=properties:http://127.0.0.1:" + callback.getAddress().getPort()
                + "/broker.properties#";
            String nestedPayload = "vm://" + nestedBrokerName
                + "?broker.persistent=false&broker.useJmx=false#";
            Map<String, String> responses = new LinkedHashMap<>();
            for (String offer : Arrays.asList(propertiesPayload, nestedPayload,
                    "amqp://127.0.0.1:1/path?option=value#fragment",
                    "mqtt-fake", "not-stomp", "stomp-fake", "V12.STOMP", "AMQP",
                    "vm", "tcp", "ssl", "auto", "amqp+ws", "amqp+wss", "invalid,vm",
                    "invalid/token", "invalid@token", "invalid=token")) {
                responses.put(offer, rawHandshake(offer));
            }
            Map<String, String> supportedResponses = new LinkedHashMap<>();
            for (String offer : Arrays.asList(propertiesPayload + ",v12.stomp", "v12.stomp," + propertiesPayload,
                    nestedPayload + ",mqtt", "mqtt," + nestedPayload,
                    "amqp://127.0.0.1:1/path?option=value#fragment,v12.stomp",
                    "v12.stomp,invalid/token", "mqtt,invalid@token", "invalid=token,v12.stomp")) {
                supportedResponses.put(offer, rawHandshake(offer));
            }

            assertEquals("A pre-auth handshake fetched broker properties", 0, callbacks.get());
            assertNull("A pre-auth handshake created a properties-configured broker",
                BrokerRegistry.getInstance().lookup(propertiesBrokerName));
            assertNull("A pre-auth handshake created a nested broker",
                BrokerRegistry.getInstance().lookup(nestedBrokerName));
            assertSame(broker, BrokerRegistry.getInstance().lookup(broker.getBrokerName()));
            for (Map.Entry<String, String> response : responses.entrySet()) {
                assertTrue("Offer " + response.getKey() + " returned " + response.getValue(),
                    response.getValue().startsWith("HTTP/1.1 400 "));
            }
            for (Map.Entry<String, String> response : supportedResponses.entrySet()) {
                assertTrue("Offer " + response.getKey() + " returned " + response.getValue(),
                    response.getValue().startsWith("HTTP/1.1 101 "));
            }
        } finally {
            callback.stop(0);
        }
    }

    private String rawHandshake(String protocols) throws Exception {
        try (Socket socket = "wss".equals(scheme)
                ? sslContextFactory.getSslContext().getSocketFactory().createSocket()
                : new Socket()) {
            socket.connect(new InetSocketAddress("localhost", wsConnectUri.getPort()), 5000);
            socket.setSoTimeout(5000);
            String request = "GET / HTTP/1.1\r\nHost: localhost:" + wsConnectUri.getPort() + "\r\n"
                + "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                + "Sec-WebSocket-Protocol: " + protocols + "\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.ISO_8859_1));
            socket.getOutputStream().flush();
            BufferedReader response = new BufferedReader(new InputStreamReader(
                socket.getInputStream(), StandardCharsets.ISO_8859_1));
            String status = response.readLine();
            assertNotNull("No HTTP response for " + protocols, status);
            String header;
            while ((header = response.readLine()) != null && !header.isEmpty()) {
                // Read the complete handshake response, not a timing-based failure signal.
            }
            return status;
        }
    }

    @Test(timeout = 60000)
    public void testMessagingRequiresAuthenticationAndAuthorization() throws Exception {
        try (StompConnection anonymous = connect()) {
            anonymous.sendRawFrame("CONNECT\naccept-version:1.2\nhost:localhost\n\n" + Stomp.NULL);
            assertTrue(anonymous.receiveFrame().startsWith("ERROR"));
        }
        try (StompConnection authorized = connect()) {
            authorized.sendRawFrame(authenticatedConnect());
            assertTrue(authorized.receiveFrame().startsWith("CONNECTED"));
            authorized.sendRawFrame("SEND\ndestination:/queue/allowed.messages\nreceipt:sent\n\n"
                + "secured-message" + Stomp.NULL);
            String receipt = authorized.receiveFrame();
            assertTrue(receipt, receipt.startsWith("RECEIPT"));
            assertTrue(receipt, receipt.contains("receipt-id:sent"));
            authorized.sendRawFrame("SUBSCRIBE\nid:sub\ndestination:/queue/allowed.messages\nack:auto\n\n"
                + Stomp.NULL);
            String message = authorized.receiveFrame();
            assertTrue(message, message.startsWith("MESSAGE"));
            assertTrue(message, message.contains("secured-message"));
        }
        try (StompConnection forbidden = connect()) {
            forbidden.sendRawFrame(authenticatedConnect());
            assertTrue(forbidden.receiveFrame().startsWith("CONNECTED"));
            forbidden.sendRawFrame("SEND\ndestination:/queue/forbidden.messages\nreceipt:denied\n\n"
                + "must-not-be-enqueued" + Stomp.NULL);
            assertTrue(forbidden.receiveFrame().startsWith("ERROR"));
        }
    }

    private String authenticatedConnect() {
        return "CONNECT\naccept-version:1.2\nhost:localhost\nlogin:user\npasscode:password\n\n" + Stomp.NULL;
    }

    private StompConnection connect() throws Exception {
        StompConnection connection = new StompConnection();
        ClientUpgradeRequest request = new ClientUpgradeRequest();
        request.setSubProtocols("v12.stomp");
        client.connect(connection, wsConnectUri, request).get(5, TimeUnit.SECONDS);
        assertTrue(connection.awaitConnection(5, TimeUnit.SECONDS));
        return connection;
    }

    public static class StompConnection extends StompWSConnection implements AutoCloseable {
        private final BlockingQueue<String> frames = new LinkedBlockingQueue<>();

        @Override
        public void onWebSocketText(String data) {
            frames.add(data);
        }

        String receiveFrame() throws Exception {
            // ERROR may be followed immediately by a close; read the delivered frame even then.
            String frame = frames.poll(5, TimeUnit.SECONDS);
            assertNotNull("No STOMP response", frame);
            return frame;
        }
    }
}
