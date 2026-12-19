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
package org.apache.activemq.blob;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManagerFactory;

import jakarta.jms.JMSException;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.ActiveMQSslConnectionFactory;
import org.apache.activemq.ActiveMQXASslConnectionFactory;
import org.apache.activemq.broker.DefaultSslContext;
import org.apache.activemq.broker.SslBrokerService;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.ActiveMQBlobMessage;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

/**
 * The broker advertises an https blob server, and only the connection factory knows its certificate.
 */
public class BlobSslConnectionFactoryTest {

    private static final String KEY_STORE = "src/test/resources/server.keystore";
    private static final String TRUST_STORE = "src/test/resources/client.keystore";
    private static final String PASSWORD = "password";

    private final Map<String, byte[]> blobs = new ConcurrentHashMap<>();
    private HttpsServer blobServer;
    private SslBrokerService broker;
    private String brokerUrl;
    private String tcpBrokerUrl;
    private ActiveMQConnection connection;

    @Before
    public void setUp() throws Exception {
        final KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(keyStore(KEY_STORE), PASSWORD.toCharArray());

        blobServer = HttpsServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        blobServer.setHttpsConfigurator(new HttpsConfigurator(
            new DefaultSslContext(keyManagers.getKeyManagers(), null, null).getSSLContext()));
        blobServer.createContext("/uploads/", exchange -> {
            final String path = exchange.getRequestURI().getPath();
            final byte[] content = exchange.getRequestBody().readAllBytes();
            switch (exchange.getRequestMethod()) {
                case "PUT":
                    blobs.put(path, content);
                    exchange.sendResponseHeaders(204, -1);
                    break;
                case "DELETE":
                    exchange.sendResponseHeaders(blobs.remove(path) == null ? 404 : 204, -1);
                    break;
                default:
                    final byte[] blob = blobs.get(path);
                    exchange.sendResponseHeaders(blob == null ? 404 : 200, blob == null ? -1 : blob.length);
                    if (blob != null) {
                        exchange.getResponseBody().write(blob);
                    }
            }
            exchange.close();
        });
        blobServer.start();

        broker = new SslBrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        final TransportConnector connector =
            broker.addSslConnector("ssl://localhost:0", keyManagers.getKeyManagers(), null, null);
        connector.getBrokerInfo().setBrokerUploadUrl(
            "https://localhost:" + blobServer.getAddress().getPort() + "/uploads/");
        final TransportConnector tcpConnector = broker.addConnector("tcp://localhost:0");
        broker.start();
        broker.waitUntilStarted();
        brokerUrl = connector.getPublishableConnectString();
        tcpBrokerUrl = tcpConnector.getPublishableConnectString();
    }

    @After
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (broker != null) {
            broker.stop();
        }
        if (blobServer != null) {
            blobServer.stop(0);
        }
    }

    private static KeyStore keyStore(String file) throws Exception {
        final KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
        try (InputStream in = new FileInputStream(file)) {
            keyStore.load(in, PASSWORD.toCharArray());
        }
        return keyStore;
    }

    private static SslContext trustServer() throws Exception {
        final TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(keyStore(TRUST_STORE));
        return new DefaultSslContext(null, factory.getTrustManagers(), null);
    }

    private <T extends ActiveMQSslConnectionFactory> T trustServer(T factory) throws Exception {
        factory.setBrokerURL(brokerUrl);
        factory.setTrustStore(TRUST_STORE);
        factory.setTrustStorePassword(PASSWORD);
        return factory;
    }

    private void connect(ActiveMQConnectionFactory factory) throws Exception {
        connection = (ActiveMQConnection) factory.createConnection();
        connection.start();
    }

    private void transferBlob() throws Exception {
        final ActiveMQSession session = (ActiveMQSession) connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        session.createProducer(session.createQueue("blobs"))
            .send(session.createBlobMessage(new ByteArrayInputStream("blob".getBytes())));
        final ActiveMQBlobMessage message =
            (ActiveMQBlobMessage) session.createConsumer(session.createQueue("blobs")).receive(10000);
        assertNotNull(message);
        try (InputStream in = message.getInputStream()) {
            assertEquals("blob", new String(in.readAllBytes()));
        }
        message.deleteFile();
        assertTrue(blobs.isEmpty());
    }

    @Test(timeout = 60000)
    public void testBlobTransferUsesTrustStoreOfTheFactory() throws Exception {
        connect(trustServer(new ActiveMQSslConnectionFactory()));
        transferBlob();
    }

    @Test(timeout = 60000)
    public void testBlobTransferUsesTrustStoreOfTheXAFactory() throws Exception {
        final ActiveMQXASslConnectionFactory factory = trustServer(new ActiveMQXASslConnectionFactory());
        connection = (ActiveMQConnection) factory.createXAConnection();
        assertNotNull(connection.getBlobTransferPolicy().getSslContext());
    }

    @Test(timeout = 60000)
    public void testTrustStoreOfTheFactoryIsNotUsedWhenDisabled() throws Exception {
        brokerUrl += "?jms.blobTransferPolicy.useConnectionFactorySslContext=false";
        final ActiveMQSslConnectionFactory factory = trustServer(new ActiveMQSslConnectionFactory());
        connect(factory);
        assertNull(connection.getBlobTransferPolicy().getSslContext());
        // the JVM does not know the blob server
        assertThrows(JMSException.class, this::transferBlob);
        assertTrue(blobs.isEmpty());
        connection.close();

        // a context of the policy does not depend on the setting
        factory.getBlobTransferPolicy().setSslContext(trustServer());
        connect(factory);
        transferBlob();
    }

    @Test(timeout = 60000)
    public void testContextOfTheBlobTransferPolicyIsKept() throws Exception {
        // a context without managers uses the trust of the JVM, which does not know the blob server
        final SslContext jvmDefault = new DefaultSslContext();
        final ActiveMQSslConnectionFactory factory = trustServer(new ActiveMQSslConnectionFactory());
        factory.getBlobTransferPolicy().setSslContext(jvmDefault);
        connect(factory);

        assertSame(jvmDefault, connection.getBlobTransferPolicy().getSslContext());
        assertThrows(JMSException.class, this::transferBlob);
        assertTrue(blobs.isEmpty());
    }

    @Test(timeout = 60000)
    public void testConnectionsDoNotChangeTheFactory() throws Exception {
        final ActiveMQSslConnectionFactory factory = trustServer(new ActiveMQSslConnectionFactory());
        connect(factory);
        final SslContext first = connection.getBlobTransferPolicy().getSslContext();
        connection.close();
        assertNull(factory.getBlobTransferPolicy().getSslContext());

        connect(factory);
        assertNotSame("new managers are used for a new connection", first,
            connection.getBlobTransferPolicy().getSslContext());
    }

    @Test(timeout = 60000)
    public void testBlobTransferWithOtherConnectionFactory() throws Exception {
        final ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(tcpBrokerUrl);
        factory.getBlobTransferPolicy().setUploadUrl(
            "https://localhost:" + blobServer.getAddress().getPort() + "/uploads/");
        connect(factory);
        assertNull(connection.getBlobTransferPolicy().getSslContext());
        assertThrows(JMSException.class, this::transferBlob);
        connection.close();

        factory.getBlobTransferPolicy().setSslContext(trustServer());
        connect(factory);
        transferBlob();
    }
}
