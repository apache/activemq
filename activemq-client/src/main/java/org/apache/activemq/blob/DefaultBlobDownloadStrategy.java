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
        if (message.getURL() == null) {
            return null;
        }
        final URL url = getBlobURL(message.getURL());

        if (!isHttp(url)) {
            return url.openStream();
        }
        return sendRequest("GET", url).getInputStream();
    }

    public void deleteFile(ActiveMQBlobMessage message) throws IOException, JMSException {
        if (message.getURL() == null) {
            return;
        }
        final URL url = getBlobURL(message.getURL());

        final HttpURLConnection connection = sendRequest("DELETE", url);
        final int responseCode = connection.getResponseCode();
        final String responseMessage = connection.getResponseMessage();
        connection.disconnect();
        if (!isSuccessfulCode(responseCode)) {
            throw new IOException("DELETE was not successful: " + responseCode + " " + responseMessage);
        }
    }

    private static boolean isHttp(URL url) {
        return "http".equalsIgnoreCase(url.getProtocol()) || "https".equalsIgnoreCase(url.getProtocol());
    }

    /**
     * Returns the URL to request the blob of a received message from. The message URL identifies
     * the blob. The message id does not, because a message gets a new one when it is sent on or
     * repeated by the scheduler.
     * <p>
     * The message URL has to be below the upload URL, unless the policy accepts any message URL
     * or adds the blob id to the upload URL.
     */
    protected URL getBlobURL(URL messageURL) throws IOException {
        URL url = messageURL;
        if (transferPolicy.isUseUploadUrlOnConsume()) {
            final URL uploadURL = createUploadDirectoryURL();
            if (messageURL.getPath().startsWith(uploadURL.getPath())) {
                url = new URL(uploadURL.toExternalForm()
                    + messageURL.getFile().substring(uploadURL.getPath().length()));
            }
        } else if (transferPolicy.isUseMessageUrlOnConsume()
                // the upload URL selected this strategy, another protocol can need another one
                && messageURL.getProtocol().equalsIgnoreCase(createUploadDirectoryURL().getProtocol())) {
            checkProtocolAllowed(messageURL);
            return messageURL;
        }
        final String mismatch = findMismatch(url);
        if (mismatch != null) {
            throw new IOException("The message URL " + mismatch + " is incorrect, the URL is not below the upload URL."
                + " Other URLs are accepted with " + BlobTransferPolicy.USE_MESSAGE_URL_ON_CONSUME_PROPERTY
                + " or " + BlobTransferPolicy.USE_UPLOAD_URL_ON_CONSUME_PROPERTY);
        }
        checkProtocolAllowed(url);
        return url;
    }

}
