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

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import jakarta.jms.JMSException;
import org.apache.activemq.command.ActiveMQBlobMessage;

/**
 * A default implementation of {@link BlobDownloadStrategy} which uses the URL
 * class to download files or streams from a remote URL
 */
public class DefaultBlobDownloadStrategy extends DefaultStrategy implements BlobDownloadStrategy {

    public DefaultBlobDownloadStrategy(BlobTransferPolicy transferPolicy) {
        super(transferPolicy);
    }

    public InputStream getInputStream(ActiveMQBlobMessage message) throws IOException, JMSException {
        URL value = message.getURL();
        if (value == null) {
            return null;
        }
        validateMessageURL(value);
        return openConnection(value).getInputStream();
    }

    public void deleteFile(ActiveMQBlobMessage message) throws IOException, JMSException {
        // Delete the BLOB at the URL the message actually carries, not a URL
        // reconstructed from the upload URL + message id: the stored location
        // may differ (for example when the consumer's configured upload URL
        // differs from the producer's, or when the server assigned a richer
        // path), in which case a reconstructed URL would target the wrong
        // object. getInputStream() already follows the stored URL; deleting
        // must follow the same one.
        URL url = message.getURL();
        if (url == null) {
            return;
        }
        validateMessageURL(url);

        HttpURLConnection connection = openConnection(url);
        connection.setRequestMethod("DELETE");
        try {
            connection.connect();
        } catch (IOException e) {
            throw new IOException("DELETE failed on: " + url, e);
        } finally {
            connection.disconnect();
        }
        if (!isSuccessfulCode(connection.getResponseCode())) {
            throw new IOException("DELETE was not successful: " + connection.getResponseCode() + " "
                                  + connection.getResponseMessage());
        }
    }

    /**
     * Validates a URL carried by a received message before any network access:
     * its scheme must be one of the transfer policy's allowed protocols, and its
     * host and port must match the configured upload URL. Shared by
     * {@link #getInputStream} and {@link #deleteFile} so both honour the same
     * guard against being pointed at an arbitrary protocol or host.
     */
    protected void validateMessageURL(URL messageURL) throws IOException {
        URL uploadURL = new URL(super.transferPolicy.getUploadUrl());

        if (!transferPolicy.isProtocolAllowed(messageURL.getProtocol())) {
            throw new IOException("The message URL protocol '" + messageURL.getProtocol()
                                  + "' is not allowed; permitted protocols: " + transferPolicy.getAllowedProtocols());
        }
        if (!messageURL.getHost().equals(uploadURL.getHost())) {
            throw new IOException("The message URL host is incorrect");
        }
        if (uploadURL.getPort() != 0 && messageURL.getPort() != uploadURL.getPort()) {
            throw new IOException("The message URL port is incorrect");
        }
    }

}
