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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.activemq.command.ActiveMQBlobMessage;
import org.apache.activemq.command.MessageId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import com.sun.net.httpserver.HttpServer;

public class BlobHttpRedirectTest {

    private static final String BLOB = "/uploads/ID:test-1:1:1:1";
    private static final String TARGET = "/uploads/moved/target";
    private static final String OUTSIDE = "/elsewhere/target";

    private final List<String> requests = new CopyOnWriteArrayList<>();
    private volatile int redirectCode = 302;
    private volatile String location = TARGET;
    private HttpServer server;
    private BlobTransferPolicy transferPolicy;

    @Before
    public void setUp() throws Exception {
        // reached as localhost and as 127.0.0.1, which are different hosts to the policy
        server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
            exchange.getRequestBody().readAllBytes();
            if (exchange.getRequestURI().getPath().endsWith("/target")) {
                final byte[] body = "moved".getBytes();
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } else {
                if (location != null) {
                    exchange.getResponseHeaders().add("Location", location);
                }
                exchange.sendResponseHeaders(redirectCode, -1);
            }
            exchange.close();
        });
        server.start();

        transferPolicy = new BlobTransferPolicy();
        transferPolicy.setUploadUrl("http://localhost:" + port() + "/uploads/");
        transferPolicy.setAllowedProtocols("http");
    }

    @After
    public void tearDown() {
        System.clearProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY);
        if (server != null) {
            server.stop(0);
        }
    }

    private int port() {
        return server.getAddress().getPort();
    }

    private ActiveMQBlobMessage message() throws Exception {
        final ActiveMQBlobMessage message = new ActiveMQBlobMessage();
        message.setMessageId(new MessageId("ID:test-1:1:1:1"));
        message.setURL(new URL("http://localhost:" + port() + BLOB));
        return message;
    }

    private String download() throws Exception {
        try (var in = transferPolicy.getDownloadStrategy().getInputStream(message())) {
            return new String(in.readAllBytes());
        }
    }

    private void delete() throws Exception {
        transferPolicy.getDownloadStrategy().deleteFile(message());
    }

    private void assertRefused(String reason, ThrowingRunnable transfer) {
        requests.clear();
        IOException ex = assertThrows(IOException.class, transfer);
        assertTrue(ex.getMessage(), ex.getMessage().contains(reason));
        assertEquals(requests.toString(), 1, requests.size());
    }

    @Test
    public void testDownloadAndDeleteFollowRedirectByDefault() throws Exception {
        assertTrue(transferPolicy.isFollowRedirects());

        for (int code : new int[] {301, 302, 307, 308}) {
            requests.clear();
            redirectCode = code;
            assertEquals("moved", download());
            delete();
            assertEquals(List.of("GET " + BLOB, "GET " + TARGET, "DELETE " + BLOB, "DELETE " + TARGET), requests);
        }
    }

    @Test
    public void testSettingOverridesJvmWideDefault() throws Exception {
        final boolean jvmWide = HttpURLConnection.getFollowRedirects();
        try {
            HttpURLConnection.setFollowRedirects(false);
            assertEquals("moved", download());

            HttpURLConnection.setFollowRedirects(true);
            transferPolicy.setFollowRedirects(false);
            assertRefused("redirects are disabled", this::download);
            assertRefused("redirects are disabled", this::delete);
        } finally {
            HttpURLConnection.setFollowRedirects(jvmWide);
        }
    }

    private void assertNeedsAllowedDomain(String redirect, String domain) throws Exception {
        location = redirect;
        transferPolicy.setAllowedRedirectDomains(null);
        assertRefused("that is not below the upload URL", this::download);
        assertRefused("that is not below the upload URL", this::delete);

        transferPolicy.setAllowedRedirectDomains(domain);
        assertEquals("moved", download());
        delete();
    }

    @Test
    public void testRedirectToOtherPathNeedsAllowedDomain() throws Exception {
        assertNeedsAllowedDomain(OUTSIDE, "localhost");
        assertNeedsAllowedDomain("/uploads/../elsewhere/target", "localhost");
        assertNeedsAllowedDomain("/uploads-other/target", "localhost");
    }

    @Test
    public void testRedirectToOtherPortNeedsAllowedDomain() throws Exception {
        final List<String> others = new CopyOnWriteArrayList<>();
        final HttpServer other = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        other.createContext("/", exchange -> {
            others.add(exchange.getRequestMethod());
            exchange.sendResponseHeaders(200, 5);
            exchange.getResponseBody().write("moved".getBytes());
            exchange.close();
        });
        other.start();
        try {
            final String redirect = "http://localhost:" + other.getAddress().getPort() + TARGET;
            location = redirect;
            assertRefused("that is not below the upload URL", this::download);
            assertRefused("that is not below the upload URL", this::delete);
            assertTrue(others.isEmpty());

            assertNeedsAllowedDomain(redirect, "localhost");
            assertEquals(List.of("GET", "DELETE"), others);
        } finally {
            other.stop(0);
        }
    }

    @Test
    public void testRedirectToOtherHostNeedsAllowedDomain() throws Exception {
        assertNeedsAllowedDomain("http://127.0.0.1:" + port() + TARGET, "127.0.0.1");
        // the list replaces nothing, a redirect below the upload URL still works
        location = TARGET;
        assertEquals("moved", download());
    }

    @Test
    public void testAcceptingAnyMessageUrlDoesNotAllowARedirect() throws Exception {
        transferPolicy.setUseMessageUrlOnConsume(true);
        location = OUTSIDE;
        assertRefused("that is not below the upload URL", this::download);
        assertRefused("that is not below the upload URL", this::delete);
    }

    @Test
    public void testEveryRedirectIsChecked() throws Exception {
        server.createContext("/uploads/first", exchange -> {
            requests.add(exchange.getRequestMethod() + " /uploads/first");
            exchange.getResponseHeaders().add("Location", "http://127.0.0.1:" + port() + TARGET + "?signature=secret");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        location = "/uploads/first";

        IOException ex = assertThrows(IOException.class, this::download);
        assertTrue(ex.getMessage(), ex.getMessage().contains("127.0.0.1"));
        assertFalse(ex.getMessage(), ex.getMessage().contains("secret"));
        assertEquals(List.of("GET " + BLOB, "GET /uploads/first"), requests);
    }

    @Test
    public void testRedirectFromHttpsBackToHttpUploadUrlIsRefused() throws Exception {
        transferPolicy.setAllowedProtocols("http,https");
        transferPolicy.setAllowedRedirectDomains("localhost");
        // sends the https request to the http server of the test, only the redirects matter here
        transferPolicy.setDownloadStrategy(new DefaultBlobDownloadStrategy(transferPolicy) {
            @Override
            protected HttpURLConnection openHttpConnection(URL url) throws IOException {
                return super.openHttpConnection("https".equals(url.getProtocol())
                    ? new URL("http", url.getHost(), url.getPort(), url.getFile()) : url);
            }
        });
        server.createContext("/uploads/secure", exchange -> {
            requests.add(exchange.getRequestMethod() + " /uploads/secure");
            exchange.getResponseHeaders().add("Location", "http://localhost:" + port() + TARGET);
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        location = "https://localhost:" + port() + "/uploads/secure";

        IOException ex = assertThrows(IOException.class, this::download);
        assertTrue(ex.getMessage(), ex.getMessage().contains("from https to http"));
        ex = assertThrows(IOException.class, this::delete);
        assertTrue(ex.getMessage(), ex.getMessage().contains("from https to http"));
        assertEquals(List.of("GET " + BLOB, "GET /uploads/secure", "DELETE " + BLOB, "DELETE /uploads/secure"), requests);

        // the https location itself is fine
        location = "https://localhost:" + port() + TARGET;
        assertEquals("moved", download());
        delete();
    }

    @Test
    public void testRefusedRedirectDoesNotNameTheSignature() throws Exception {
        for (String path : new String[] {OUTSIDE, "/uploads/a b"}) {
            location = path + "?signature=secret";
            final StringWriter trace = new StringWriter();
            assertThrows(IOException.class, this::download).printStackTrace(new PrintWriter(trace, true));
            assertFalse(trace.toString(), trace.toString().contains("secret"));
        }
    }

    @Test
    public void testRedirectToOtherProtocolIsRefused() throws Exception {
        location = "https://localhost:" + port() + TARGET;
        assertRefused("'https' is not allowed", this::download);

        transferPolicy.setAllowedProtocols("http,file");
        location = "file://localhost/etc/hosts";
        assertRefused("that is not below the upload URL", this::download);
        transferPolicy.setAllowedRedirectDomains("localhost");
        assertRefused("needs an http or https URL", this::download);
        assertRefused("needs an http or https URL", this::delete);
    }

    @Test
    public void testRedirectLoopEnds() throws Exception {
        location = BLOB;
        IOException ex = assertThrows(IOException.class, this::download);
        assertTrue(ex.getMessage(), ex.getMessage().contains("after 20 other redirects"));
        assertEquals(21, requests.size());
    }

    @Test
    public void testRedirectWithoutLocationIsRefused() throws Exception {
        location = null;
        assertRefused("without a location", this::download);
    }

    @Test
    public void testDeleteDoesNotFollowSeeOther() throws Exception {
        redirectCode = 303;
        assertEquals("moved", download());
        assertRefused("DELETE was not successful: 303", this::delete);
    }

    @Test
    public void testUploadIsNotRedirected() throws Exception {
        assertRefused("was not successful: 302", () -> transferPolicy.getUploadStrategy()
            .uploadStream(message(), new ByteArrayInputStream(new byte[] {1})));
    }

    @Test
    public void testFollowRedirectsPropertyValues() throws Exception {
        assertTrue("followed when not set", transferPolicy.isFollowRedirects());

        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "true");
        assertTrue(transferPolicy.isFollowRedirects());
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, " TRUE ");
        assertTrue(transferPolicy.isFollowRedirects());

        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "false");
        assertFalse(transferPolicy.isFollowRedirects());
        // anything that is not true turns redirects off
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "");
        assertFalse(transferPolicy.isFollowRedirects());
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "no");
        assertFalse(transferPolicy.isFollowRedirects());
    }
}
