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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import jakarta.jms.JMSException;

import org.apache.activemq.command.ActiveMQBlobMessage;
import org.apache.activemq.command.MessageId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class HttpBlobTransferTest {

    private Path root;
    private LocalFileBlobServer blobServer;
    private BlobTransferPolicy policy;

    @Before
    public void setUp() throws Exception {
        root = Files.createTempDirectory("http-blob-test");
        blobServer = new LocalFileBlobServer(root);
        blobServer.start();
        policy = new BlobTransferPolicy();
        policy.setUploadUrl(blobServer.getUploadUrl());
        policy.setAllowedProtocols("http");
    }

    @After
    public void tearDown() throws Exception {
        if (blobServer != null) {
            blobServer.stop();
        }
        if (root != null) {
            try (var paths = Files.walk(root)) {
                paths.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private ActiveMQBlobMessage blobMessage(String messageId) {
        var message = new ActiveMQBlobMessage();
        message.setMessageId(new MessageId(messageId));
        return message;
    }

    @Test
    public void testUploadDownloadDeleteRoundTrip() throws Exception {
        var message = blobMessage("ID:producer:1:1:1");
        var content = "large out-of-band payload".getBytes(StandardCharsets.UTF_8);

        var url = new DefaultBlobUploadStrategy(policy)
                .uploadStream(message, new ByteArrayInputStream(content));
        message.setURL(url);
        assertTrue("blob should be stored on the server", blobServer.exists("ID:producer:1:1:1"));

        var download = new DefaultBlobDownloadStrategy(policy);
        try (var in = download.getInputStream(message)) {
            assertEquals(new String(content, StandardCharsets.UTF_8),
                    new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }

        download.deleteFile(message);
        assertFalse("blob should be deleted from the server", blobServer.exists("ID:producer:1:1:1"));
    }

    private String download(ActiveMQBlobMessage message) throws Exception {
        try (var in = new DefaultBlobDownloadStrategy(policy).getInputStream(message)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    public void testMessageUrlIdentifiesTheBlobNotTheMessageId() throws Exception {
        for (int setting = 0; setting < 3; setting++) {
            policy.setUseMessageUrlOnConsume(setting == 1);
            policy.setUseUploadUrlOnConsume(setting == 2);
            blobServer.put("ID:producer:1:1:1", "blob".getBytes(StandardCharsets.UTF_8));
            blobServer.put("ID:consumer:9:9:9", "other".getBytes(StandardCharsets.UTF_8));
            // sent on by a consumer, so the message has a new id
            var message = blobMessage("ID:consumer:9:9:9");
            message.setURL(new URL(blobServer.getUploadUrl() + "ID:producer:1:1:1"));

            assertEquals("blob", download(message));
            new DefaultBlobDownloadStrategy(policy).deleteFile(message);
            assertFalse(blobServer.exists("ID:producer:1:1:1"));
            assertTrue(blobServer.exists("ID:consumer:9:9:9"));
        }
    }

    @Test
    public void testBlobIdIsTheWholePathBelowTheUploadUrl() throws Exception {
        blobServer.put("server/chosen/location", "nested".getBytes(StandardCharsets.UTF_8));
        blobServer.put("location", "other".getBytes(StandardCharsets.UTF_8));
        var message = blobMessage("ID:producer:9:9:9");
        message.setURL(new URL(blobServer.getUploadUrl() + "server/chosen/location"));

        assertEquals("nested", download(message));
        new DefaultBlobDownloadStrategy(policy).deleteFile(message);
        assertFalse(blobServer.exists("server/chosen/location"));
        assertTrue(blobServer.exists("location"));
    }

    private void assertRefused(String part, String url) throws Exception {
        var message = blobMessage("ID:producer:4:4:4");
        message.setURL(new URL(url));
        for (var refused : List.of(assertThrows(url, IOException.class, () -> download(message)),
                assertThrows(url, IOException.class, () -> new DefaultBlobDownloadStrategy(policy).deleteFile(message)))) {
            assertTrue(refused.getMessage(), refused.getMessage().startsWith("The message URL " + part + " is incorrect"));
            assertTrue(refused.getMessage(), refused.getMessage().contains("useMessageUrlOnConsume"));
            assertTrue(refused.getMessage(), refused.getMessage().contains("useUploadUrlOnConsume"));
        }
    }

    @Test
    public void testMessageUrlHasToMatchTheUploadUrlByDefault() throws Exception {
        var id = "ID:producer:4:4:4";
        var port = new URL(policy.getUploadUrl()).getPort();
        blobServer.put(id, "blob".getBytes(StandardCharsets.UTF_8));

        assertRefused("protocol", "https://localhost:" + port + "/uploads/" + id);
        assertRefused("host", "http://127.0.0.1:" + port + "/uploads/" + id);
        assertRefused("port", "http://localhost:" + (port + 1) + "/uploads/" + id);
        assertRefused("port", "http://localhost/uploads/" + id);
        assertRefused("path", "http://localhost:" + port + "/other/" + id);
        assertTrue(blobServer.exists(id));
    }

    @Test
    public void testDefaultPortMatches() throws Exception {
        policy.setAllowedProtocols("https");
        policy.setUploadUrl("https://blob-server:443/uploads/");
        var strategy = new DefaultBlobDownloadStrategy(policy);
        assertNull(strategy.findMismatch(new URL("https://Blob-Server/uploads/file")));
        assertEquals("port", strategy.findMismatch(new URL("https://blob-server:8443/uploads/file")));
    }

    @Test
    public void testUseUploadUrlOnConsumeReplacesTheOrigin() throws Exception {
        policy.setUseUploadUrlOnConsume(true);
        blobServer.put("ID:producer:4:4:4", "blob".getBytes(StandardCharsets.UTF_8));
        var message = blobMessage("ID:producer:4:4:4");
        message.setURL(new URL("https://alias.example.com/uploads/ID:producer:4:4:4"));
        assertEquals("blob", download(message));

        // the blob id needs the same path
        assertRefused("protocol", "https://alias.example.com/other/ID:producer:4:4:4");
        new DefaultBlobDownloadStrategy(policy).deleteFile(message);
        assertFalse(blobServer.exists("ID:producer:4:4:4"));
    }

    @Test
    public void testMessageWithoutUrlHasNoBlob() throws Exception {
        blobServer.put("ID:producer:6:6:6", "blob".getBytes(StandardCharsets.UTF_8));
        var message = blobMessage("ID:producer:6:6:6");

        assertNull(new DefaultBlobDownloadStrategy(policy).getInputStream(message));
        new DefaultBlobDownloadStrategy(policy).deleteFile(message);
        assertTrue(blobServer.exists("ID:producer:6:6:6"));
    }

    @Test
    public void testUploadUrlWithoutTrailingSlash() throws Exception {
        policy.setUploadUrl(blobServer.getUploadUrl().replaceAll("/$", ""));
        var message = blobMessage("ID:producer:5:5:5");
        message.setURL(new DefaultBlobUploadStrategy(policy)
                .uploadStream(message, new ByteArrayInputStream("payload".getBytes(StandardCharsets.UTF_8))));

        assertEquals(blobServer.getUploadUrl() + "ID:producer:5:5:5", message.getURL().toString());
        assertEquals("payload", download(message));
    }

    @Test
    public void testDeleteFileWithoutDownloaderIsNoOp() throws Exception {
        var message = blobMessage("ID:producer:2:2:2");
        message.deleteFile();
    }

    @Test
    public void testDeleteFileViaMessageWithDownloader() throws Exception {
        var message = blobMessage("ID:producer:3:3:3");
        var url = new DefaultBlobUploadStrategy(policy)
                .uploadStream(message, new ByteArrayInputStream("payload".getBytes(StandardCharsets.UTF_8)));
        message.setURL(url);
        message.setBlobDownloader(new BlobDownloader(policy));
        assertTrue(blobServer.exists("ID:producer:3:3:3"));

        message.deleteFile();

        assertFalse(blobServer.exists("ID:producer:3:3:3"));
    }

    @Test
    public void testSetDownloadStrategy() {
        var custom = new DefaultBlobDownloadStrategy(policy);
        policy.setDownloadStrategy(custom);
        assertSame("explicitly set download strategy should be returned",
                custom, policy.getDownloadStrategy());
    }

    @Test
    public void testBlobOnOtherServerIsNotMistakenForTheOwnOne() throws Exception {
        final Path otherRoot = Files.createTempDirectory("http-blob-test");
        final LocalFileBlobServer otherServer = new LocalFileBlobServer(otherRoot);
        otherServer.start();
        try {
            final String id = "ID:producer:4:4:4";
            var message = blobMessage(id);
            message.setURL(new URL(otherServer.getUploadUrl() + id));
            blobServer.put(id, "upload URL".getBytes(StandardCharsets.UTF_8));
            otherServer.put(id, "message URL".getBytes(StandardCharsets.UTF_8));

            assertRefused("port", message.getURL().toString());
            assertTrue(blobServer.exists(id));
            assertTrue(otherServer.exists(id));

            policy.setUseMessageUrlOnConsume(true);
            assertEquals("message URL", download(message));
            new DefaultBlobDownloadStrategy(policy).deleteFile(message);
            assertFalse(otherServer.exists(id));
            assertTrue(blobServer.exists(id));

            // used instead of the other setting
            policy.setUseUploadUrlOnConsume(true);
            assertEquals("upload URL", download(message));
        } finally {
            otherServer.stop();
            Files.deleteIfExists(otherRoot);
        }
    }

    @Test
    public void testMessageUrlNeedsTheProtocolOfTheUploadUrl() throws Exception {
        policy.setAllowedProtocols("http,file");
        policy.setUseMessageUrlOnConsume(true);
        var message = blobMessage("ID:producer:4:4:4");
        message.setURL(Files.createFile(root.resolve("local")).toUri().toURL());
        assertRefused("protocol", message.getURL().toString());
    }
}
