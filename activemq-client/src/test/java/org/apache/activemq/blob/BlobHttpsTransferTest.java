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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

import org.apache.activemq.broker.DefaultSslContext;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.command.ActiveMQBlobMessage;
import org.apache.activemq.command.MessageId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;

/**
 * Transfers blobs with an https server whose certificate the JVM does not trust.
 */
public class BlobHttpsTransferTest {

    private static final String SERVER = "/ssl/server.keystore";
    private static final String CLIENT = "/ssl/client.keystore";

    private final Map<String, byte[]> blobs = new ConcurrentHashMap<>();
    private final Set<Integer> connections = ConcurrentHashMap.newKeySet();
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private volatile boolean needClientAuth;
    private HttpsServer server;
    private BlobTransferPolicy policy;

    @Before
    public void setUp() throws Exception {
        server = HttpsServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        server.setExecutor(executor);
        final SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers(SERVER), trustManagers(CLIENT), null);
        server.setHttpsConfigurator(new HttpsConfigurator(context) {
            @Override
            public void configure(HttpsParameters params) {
                final SSLParameters sslParameters = getSSLContext().getDefaultSSLParameters();
                sslParameters.setNeedClientAuth(needClientAuth);
                params.setSSLParameters(sslParameters);
            }
        });
        server.createContext("/", exchange -> {
            connections.add(exchange.getRemoteAddress().getPort());
            final String path = exchange.getRequestURI().getPath();
            final byte[] content = exchange.getRequestBody().readAllBytes();
            byte[] body = null;
            int code = 204;
            if (path.startsWith("/redirect/")) {
                exchange.getResponseHeaders().add("Location", path.replace("/redirect/", "/uploads/"));
                code = 302;
            } else if (exchange.getRequestMethod().equals("PUT")) {
                blobs.put(path, content);
            } else if (exchange.getRequestMethod().equals("DELETE")) {
                code = blobs.remove(path) == null ? 404 : 204;
            } else {
                body = blobs.get(path);
                code = body == null ? 404 : 200;
            }
            exchange.sendResponseHeaders(code, body == null ? -1 : body.length);
            if (body != null) {
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.start();

        policy = new BlobTransferPolicy();
        policy.setUploadUrl(url("localhost", "/uploads/"));
    }

    @After
    public void tearDown() {
        server.stop(0);
        executor.shutdownNow();
    }

    private String url(String host, String path) {
        return "https://" + host + ":" + server.getAddress().getPort() + path;
    }

    private static KeyStore keyStore(String resource) throws Exception {
        final KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
        try (InputStream in = BlobHttpsTransferTest.class.getResourceAsStream(resource)) {
            keyStore.load(in, "password".toCharArray());
        }
        return keyStore;
    }

    private static KeyManager[] keyManagers(String resource) throws Exception {
        final KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keyStore(resource), "password".toCharArray());
        return factory.getKeyManagers();
    }

    private static TrustManager[] trustManagers(String resource) throws Exception {
        final TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(keyStore(resource));
        return factory.getTrustManagers();
    }

    private static SslContext trustServer() throws Exception {
        return new DefaultSslContext(null, trustManagers(SERVER), null);
    }

    private ActiveMQBlobMessage upload(String messageId) throws Exception {
        final ActiveMQBlobMessage message = new ActiveMQBlobMessage();
        message.setMessageId(new MessageId(messageId));
        message.setURL(new BlobUploader(policy, new ByteArrayInputStream("blob".getBytes())).upload(message));
        // every message has its own copy of the policy
        message.setBlobDownloader(new BlobDownloader(policy));
        return message;
    }

    private static String download(ActiveMQBlobMessage message) throws Exception {
        try (InputStream in = message.getInputStream()) {
            return new String(in.readAllBytes());
        }
    }

    private void assertRoundTrip() throws Exception {
        final ActiveMQBlobMessage message = upload("ID:test-1:1:1:1");
        assertEquals("blob", download(message));
        message.deleteFile();
        assertTrue(blobs.isEmpty());
    }

    @Test
    public void testServerIsNotTrustedByDefault() {
        assertNull(policy.getSslContext());
        assertTlsFailure();
    }

    private void assertTlsFailure() {
        final IOException ex = assertThrows(IOException.class, () -> upload("ID:test-1:1:1:1"));
        Throwable cause = ex;
        while (cause != null && !(cause instanceof SSLException)) {
            cause = cause.getCause();
        }
        assertTrue(ex.toString(), cause != null);
        assertTrue(blobs.isEmpty());
    }

    @Test
    public void testContextOfThePolicyIsTrusted() throws Exception {
        policy.setSslContext(trustServer());
        assertRoundTrip();
    }

    @Test
    public void testContextAppliesAfterARedirect() throws Exception {
        policy.setSslContext(trustServer());
        blobs.put("/uploads/file", "blob".getBytes());
        policy.setUploadUrl(url("localhost", "/redirect/"));
        policy.setAllowedRedirectDomains("localhost");
        final ActiveMQBlobMessage message = new ActiveMQBlobMessage();
        message.setRemoteBlobUrl(url("localhost", "/redirect/file"));
        message.setBlobDownloader(new BlobDownloader(policy));

        assertEquals("blob", download(message));
        message.deleteFile();
        assertTrue(blobs.isEmpty());
    }

    @Test
    public void testHostNameIsChecked() throws Exception {
        // the certificate is for localhost
        policy.setSslContext(trustServer());
        policy.setUploadUrl(url("127.0.0.1", "/uploads/"));
        assertTlsFailure();
    }

    @Test
    public void testClientCertificate() throws Exception {
        needClientAuth = true;
        policy.setSslContext(trustServer());
        assertThrows(IOException.class, () -> upload("ID:test-1:1:1:1"));
        assertTrue(blobs.isEmpty());

        policy.setSslContext(new DefaultSslContext(keyManagers(CLIENT), trustManagers(SERVER), null));
        assertRoundTrip();
    }

    @Test
    public void testMessagesShareAConnection() throws Exception {
        policy.setSslContext(trustServer());
        for (int i = 0; i < 10; i++) {
            assertEquals("blob", download(upload("ID:test-1:1:1:" + i)));
        }
        assertEquals("the connection is kept alive", 1, connections.size());
    }

    @Test
    public void testReloadedContextIsUsed() throws Exception {
        final SSLContext[] current = {new DefaultSslContext().getSSLContext()};
        policy.setSslContext(new SslContext() {
            @Override
            public SSLContext getSSLContext() {
                return current[0];
            }
        });
        assertTlsFailure();

        current[0] = trustServer().getSSLContext();
        assertRoundTrip();
    }

    @Test
    public void testCopyKeepsTheContext() throws Exception {
        final SslContext context = trustServer();
        policy.setSslContext(context);
        final BlobTransferPolicy copy = policy.copy();
        assertSame(context, copy.getSslContext());
        assertSame(policy.getSslSocketFactory(), copy.getSslSocketFactory());

        copy.setSslContext(null);
        assertNull(copy.getSslContext());
        assertSame(context, policy.getSslContext());
    }
}
