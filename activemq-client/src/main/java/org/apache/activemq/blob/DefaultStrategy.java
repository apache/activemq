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
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLSocketFactory;

import jakarta.jms.JMSException;

import org.apache.activemq.command.ActiveMQBlobMessage;

public class DefaultStrategy {

    private static final int DEFAULT_MAX_REDIRECTS = 20;

    protected BlobTransferPolicy transferPolicy;

    public DefaultStrategy(BlobTransferPolicy transferPolicy) {
        this.transferPolicy = transferPolicy;
    }

    protected void checkProtocolAllowed(URL url) throws IOException {
        transferPolicy.checkProtocolAllowed(url.getProtocol());
    }

    /**
     * Opens a connection that does not follow redirects on its own, whatever the JVM wide
     * default is. {@link #sendRequest(String, URL)} follows them.
     */
    protected HttpURLConnection openHttpConnection(URL url) throws IOException {
        checkProtocolAllowed(url);
        final URLConnection connection = url.openConnection();
        if (!(connection instanceof HttpURLConnection)) {
            throw new IOException("The default blob strategy needs an http or https URL to upload or delete"
                + " but the protocol is '" + url.getProtocol() + "'");
        }
        final HttpURLConnection http = (HttpURLConnection) connection;
        http.setInstanceFollowRedirects(false);
        final SSLSocketFactory socketFactory = transferPolicy.getSslSocketFactory();
        if (socketFactory != null && http instanceof HttpsURLConnection) {
            ((HttpsURLConnection) http).setSSLSocketFactory(socketFactory);
        }
        return http;
    }

    /**
     * Sends a request without a body and follows redirects as the policy allows. Returns the
     * connection of the last response, which is not a redirect that can be followed.
     */
    protected HttpURLConnection sendRequest(String method, URL url) throws IOException {
        final boolean get = "GET".equals(method);
        final int maxRedirects = Integer.getInteger("http.maxRedirects", DEFAULT_MAX_REDIRECTS);
        URL target = url;
        for (int redirects = 0; ; redirects++) {
            final HttpURLConnection connection = openHttpConnection(target);
            connection.setRequestMethod(method);
            final int responseCode;
            try {
                responseCode = connection.getResponseCode();
            } catch (IOException e) {
                throw get ? e : new IOException(method + " failed on: " + url, e);
            }
            // a 303 leads to a page about the result, which must not be deleted
            if (!isRedirectCode(responseCode) || (responseCode == HttpURLConnection.HTTP_SEE_OTHER && !get)) {
                return connection;
            }
            final String location = connection.getHeaderField("Location");
            connection.disconnect();

            // names the first URL only, a redirect location can contain a signature
            final String redirected = method + " of " + url + " was redirected (" + responseCode + ")";
            if (!transferPolicy.isFollowRedirects()) {
                throw new IOException(redirected + " and redirects are disabled on the blob transfer policy");
            }
            if (location == null) {
                throw new IOException(redirected + " without a location");
            }
            if (redirects >= maxRedirects) {
                throw new IOException(redirected + " after " + maxRedirects + " other redirects");
            }
            final URL next = new URL(target, location);
            checkRedirect(redirected, target, next);
            target = next;
        }
    }

    private void checkRedirect(String redirected, URL from, URL to) throws IOException {
        checkProtocolAllowed(to);
        // also when the upload URL is http and an earlier redirect led to https
        if ("https".equalsIgnoreCase(from.getProtocol()) && !"https".equalsIgnoreCase(to.getProtocol())) {
            throw new IOException(redirected + " from https to " + to.getProtocol());
        }
        if (findMismatch(to) == null) {
            return;
        }
        if (!transferPolicy.isRedirectHostAllowed(to.getHost())) {
            throw new IOException(redirected + " to a location on the host '" + to.getHost()
                + "' that is not below the upload URL. Allowed domains are set with "
                + BlobTransferPolicy.ALLOWED_REDIRECT_DOMAINS_PROPERTY);
        }
    }

    /**
     * Compares a URL with the upload URL. Returns the part that keeps it from being below the
     * upload URL, or null when it is below.
     */
    protected String findMismatch(URL url) throws IOException {
        final URL uploadURL = createUploadDirectoryURL();
        if (!url.getProtocol().equalsIgnoreCase(uploadURL.getProtocol())) {
            return "protocol";
        }
        if (!url.getHost().equalsIgnoreCase(uploadURL.getHost())) {
            return "host";
        }
        if (getPort(url) != getPort(uploadURL)) {
            return "port";
        }
        try {
            final String directory = uploadURL.toURI().getPath();
            final String path = url.toURI().getPath();
            return path.startsWith(directory) && isBelowDirectory(path.substring(directory.length())) ? null : "path";
        } catch (URISyntaxException e) {
            // not used as a cause, because it names the whole URL
            return "path";
        }
    }

    private static int getPort(URL url) {
        return url.getPort() == -1 ? url.getDefaultPort() : url.getPort();
    }

    /**
     * Refuses the directory itself and every "." and ".." segment, because servers resolve
     * them differently. Some servers also ignore a path parameter such as "..;a", or accept a
     * backslash as a separator.
     */
    private static boolean isBelowDirectory(String path) {
        boolean named = false;
        for (String segment : path.split("[/\\\\]")) {
            final int parameter = segment.indexOf(';');
            final String name = parameter < 0 ? segment : segment.substring(0, parameter);
            if (name.equals(".") || name.equals("..")) {
                return false;
            }
            named |= !name.isEmpty();
        }
        return named;
    }

    protected boolean isRedirectCode(int responseCode) {
        return responseCode >= 300 && responseCode < 400;
    }

    protected boolean isSuccessfulCode(int responseCode) {
        return responseCode >= 200 && responseCode < 300; // 2xx => successful
    }

    /**
     * Returns the upload URL as a directory, with a trailing slash.
     */
    protected URL createUploadDirectoryURL() throws MalformedURLException {
        final URL url = new URL(transferPolicy.getUploadUrl());
        if (url.getQuery() != null || url.getRef() != null) {
            throw new MalformedURLException("The upload URL is a directory, it can not have a query or a fragment");
        }
        return url.getPath().endsWith("/") ? url : new URL(url.toExternalForm() + "/");
    }

    /**
     * Returns the URL to upload the blob of the message to. The message id names the blob.
     */
    protected URL createMessageURL(ActiveMQBlobMessage message) throws JMSException, MalformedURLException {
        if (message.getMessageId() == null) {
            throw new JMSException("The message has no message id to create the blob URL from");
        }
        return new URL(createUploadDirectoryURL().toExternalForm() + message.getMessageId());
    }

}
