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
import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

import javax.net.ssl.SSLSocketFactory;

import org.apache.activemq.broker.SslContext;

/**
 * The policy for configuring how BLOBs (Binary Large OBjects) are transferred
 * out of band between producers, brokers and consumers.
 *
 * 
 */
public class BlobTransferPolicy {

    /**
     * The comma separated protocols allowed for blob transfer when neither the policy
     * nor the {@value #ALLOWED_PROTOCOLS_PROPERTY} system property set a value.
     */
    public static final String DEFAULT_ALLOWED_PROTOCOLS = "file,https";

    /**
     * System property consulted by {@link #getAllowedProtocols()} when the protocols
     * are not set on the policy.
     */
    public static final String ALLOWED_PROTOCOLS_PROPERTY = "org.apache.activemq.blob.allowedProtocols";

    /**
     * Whether HTTP redirects are followed when neither the policy nor the
     * {@value #FOLLOW_REDIRECTS_PROPERTY} system property set a value.
     */
    public static final boolean DEFAULT_FOLLOW_REDIRECTS = true;

    /**
     * System property consulted by {@link #isFollowRedirects()} when the behaviour is
     * not set on the policy.
     */
    public static final String FOLLOW_REDIRECTS_PROPERTY = "org.apache.activemq.blob.followRedirects";

    /**
     * System property consulted by {@link #getAllowedRedirectDomains()} when the domains
     * are not set on the policy.
     */
    public static final String ALLOWED_REDIRECT_DOMAINS_PROPERTY = "org.apache.activemq.blob.allowedRedirectDomains";

    /**
     * Whether the URL of a received message is used as it is when neither the policy nor the
     * {@value #USE_MESSAGE_URL_ON_CONSUME_PROPERTY} system property set a value.
     */
    public static final boolean DEFAULT_USE_MESSAGE_URL_ON_CONSUME = false;

    /**
     * System property consulted by {@link #isUseMessageUrlOnConsume()} when the behaviour is
     * not set on the policy.
     */
    public static final String USE_MESSAGE_URL_ON_CONSUME_PROPERTY = "org.apache.activemq.blob.useMessageUrlOnConsume";

    /**
     * Whether the blob id of a received message is added to the upload URL when neither the
     * policy nor the {@value #USE_UPLOAD_URL_ON_CONSUME_PROPERTY} system property set a value.
     */
    public static final boolean DEFAULT_USE_UPLOAD_URL_ON_CONSUME = false;

    /**
     * System property consulted by {@link #isUseUploadUrlOnConsume()} when the behaviour is
     * not set on the policy.
     */
    public static final String USE_UPLOAD_URL_ON_CONSUME_PROPERTY = "org.apache.activemq.blob.useUploadUrlOnConsume";

    /**
     * Whether symbolic links in the upload folder are followed when neither the policy nor
     * the {@value #FOLLOW_SYMBOLIC_LINKS_PROPERTY} system property set a value.
     */
    public static final boolean DEFAULT_FOLLOW_SYMBOLIC_LINKS = true;

    /**
     * System property consulted by {@link #isFollowSymbolicLinks()} when the behaviour is
     * not set on the policy.
     */
    public static final String FOLLOW_SYMBOLIC_LINKS_PROPERTY = "org.apache.activemq.blob.followSymbolicLinks";

    /**
     * Whether the key and trust managers of the connection factory are used when neither the
     * policy nor the {@value #USE_CONNECTION_FACTORY_SSL_CONTEXT_PROPERTY} system property set
     * a value.
     */
    public static final boolean DEFAULT_USE_CONNECTION_FACTORY_SSL_CONTEXT = true;

    /**
     * System property consulted by {@link #isUseConnectionFactorySslContext()} when the
     * behaviour is not set on the policy.
     */
    public static final String USE_CONNECTION_FACTORY_SSL_CONTEXT_PROPERTY =
        "org.apache.activemq.blob.useConnectionFactorySslContext";

    private String defaultUploadUrl = "https://localhost:8080/uploads/";
    private String brokerUploadUrl;
    private String uploadUrl;
    private int bufferSize = 128 * 1024;
    private BlobUploadStrategy uploadStrategy;
    private BlobDownloadStrategy downloadStrategy;
    // created for this policy and its upload URL, so a copy creates its own
    private BlobUploadStrategy createdUploadStrategy;
    private BlobDownloadStrategy createdDownloadStrategy;
    private String allowedProtocols;
    private Boolean followRedirects;
    private String allowedRedirectDomains;
    private Boolean useMessageUrlOnConsume;
    private Boolean useUploadUrlOnConsume;
    private Boolean followSymbolicLinks;
    private Boolean useConnectionFactorySslContext;
    private BlobSslContext sslContext;

    /**
     * Returns a copy of this policy object. The copy has the same settings. It shares a
     * strategy that was set, which keeps the policy that it was created with.
     */
    public BlobTransferPolicy copy() {
        BlobTransferPolicy that = new BlobTransferPolicy();
        that.defaultUploadUrl = this.defaultUploadUrl;
        that.brokerUploadUrl = this.brokerUploadUrl;
        that.uploadUrl = this.uploadUrl;
        that.bufferSize = this.bufferSize;
        that.uploadStrategy = this.uploadStrategy;
        that.downloadStrategy = this.downloadStrategy;
        that.allowedProtocols = this.allowedProtocols;
        that.followRedirects = this.followRedirects;
        that.allowedRedirectDomains = this.allowedRedirectDomains;
        that.useMessageUrlOnConsume = this.useMessageUrlOnConsume;
        that.useUploadUrlOnConsume = this.useUploadUrlOnConsume;
        that.followSymbolicLinks = this.followSymbolicLinks;
        that.useConnectionFactorySslContext = this.useConnectionFactorySslContext;
        that.sslContext = this.sslContext;
        return that;
    }

    public String getUploadUrl() {
        if (uploadUrl != null) {
            return uploadUrl;
        }
        return getBrokerUploadUrl() != null ? getBrokerUploadUrl() : getDefaultUploadUrl();
    }

    /**
     * Sets the upload URL to use explicitly on the client which will
     * overload the default or the broker's URL. This allows the client to decide
     * where to upload files to irrespective of the brokers configuration.
     * <p>
     * The upload URL is a directory. A missing trailing slash is added when a blob URL
     * is created or checked.
     */
    public void setUploadUrl(String uploadUrl) {
        this.uploadUrl = uploadUrl;
    }

    public String getBrokerUploadUrl() {
        return brokerUploadUrl;
    }

    /**
     * Called by the JMS client when a broker advertises its upload URL
     */
    public void setBrokerUploadUrl(String brokerUploadUrl) {
        this.brokerUploadUrl = brokerUploadUrl;
    }

    public String getDefaultUploadUrl() {
        return defaultUploadUrl;
    }

    /**
     * Sets the default upload URL to use if the broker does not
     * have a configured upload URL
     */
    public void setDefaultUploadUrl(String defaultUploadUrl) {
        this.defaultUploadUrl = defaultUploadUrl;
    }

    public BlobUploadStrategy getUploadStrategy() {
        if (uploadStrategy != null) {
            return uploadStrategy;
        }
        if (createdUploadStrategy == null) {
            createdUploadStrategy = createUploadStrategy();
        }
        return createdUploadStrategy;
    }

    public BlobDownloadStrategy getDownloadStrategy() {
        if (downloadStrategy != null) {
            return downloadStrategy;
        }
        if (createdDownloadStrategy == null) {
            createdDownloadStrategy = createDownloadStrategy();
        }
        return createdDownloadStrategy;
    }

    /**
     * Sets the upload strategy to use for uploading BLOBs to some URL
     */
    public void setUploadStrategy(BlobUploadStrategy uploadStrategy) {
        this.uploadStrategy = uploadStrategy;
    }

    /**
     * Sets the download strategy to use for downloading BLOBs from some URL
     */
    public void setDownloadStrategy(BlobDownloadStrategy downloadStrategy) {
        this.downloadStrategy = downloadStrategy;
    }

    public int getBufferSize() {
        return bufferSize;
    }

    /**
     * Sets the default buffer size used when uploading or downloading files
     */
    public void setBufferSize(int bufferSize) {
        this.bufferSize = bufferSize;
    }

    /**
     * The comma separated list of URL protocols allowed for blob transfer. Returns the
     * value set on this policy, otherwise the {@value #ALLOWED_PROTOCOLS_PROPERTY} system
     * property, otherwise {@value #DEFAULT_ALLOWED_PROTOCOLS}.
     */
    public String getAllowedProtocols() {
        if (allowedProtocols != null) {
            return allowedProtocols;
        }
        final String configured = System.getProperty(ALLOWED_PROTOCOLS_PROPERTY);
        return configured != null ? configured : DEFAULT_ALLOWED_PROTOCOLS;
    }

    /**
     * Sets the comma separated list of URL protocols allowed for blob transfer, for
     * example "file,https". When left unset the {@value #ALLOWED_PROTOCOLS_PROPERTY}
     * system property or the default is used.
     */
    public void setAllowedProtocols(String allowedProtocols) {
        this.allowedProtocols = allowedProtocols;
    }

    public boolean isProtocolAllowed(String protocol) {
        final String name = protocol == null ? "" : protocol.trim().toLowerCase(Locale.ROOT);
        return splitList(getAllowedProtocols()).contains(name);
    }

    public void checkProtocolAllowed(String protocol) throws IOException {
        if (!isProtocolAllowed(protocol)) {
            throw new IOException("The URL protocol '" + protocol + "' is not allowed for blob transfer."
                + " Allowed protocols are set with " + ALLOWED_PROTOCOLS_PROPERTY);
        }
    }

    private static Set<String> splitList(String list) {
        return Arrays.stream(list.split(","))
            .map(entry -> entry.trim().toLowerCase(Locale.ROOT))
            .filter(entry -> !entry.isEmpty())
            .collect(Collectors.toUnmodifiableSet());
    }

    private static boolean resolve(Boolean value, String property, boolean defaultValue) {
        if (value != null) {
            return value;
        }
        final String configured = System.getProperty(property);
        return configured == null ? defaultValue : Boolean.parseBoolean(configured.trim());
    }

    /**
     * Whether HTTP redirects are followed for a download or a delete. Returns the value set
     * on this policy, otherwise the {@value #FOLLOW_REDIRECTS_PROPERTY} system property,
     * otherwise {@value #DEFAULT_FOLLOW_REDIRECTS}.
     */
    public boolean isFollowRedirects() {
        return resolve(followRedirects, FOLLOW_REDIRECTS_PROPERTY, DEFAULT_FOLLOW_REDIRECTS);
    }

    /**
     * Sets whether HTTP redirects are followed for a download or a delete. When left unset
     * the {@value #FOLLOW_REDIRECTS_PROPERTY} system property or the default is used. The
     * setting of {@link java.net.HttpURLConnection#setFollowRedirects(boolean)} has no effect.
     * <p>
     * A redirect has to stay below the upload URL, unless {@link #setAllowedRedirectDomains(String)}
     * allows its host. A redirect from https to another protocol is always refused. An upload
     * is never redirected, because its stream can not be sent a second time.
     */
    public void setFollowRedirects(boolean followRedirects) {
        this.followRedirects = followRedirects;
    }

    /**
     * The comma separated list of domains a redirect may lead to. Returns the value set on
     * this policy, otherwise the {@value #ALLOWED_REDIRECT_DOMAINS_PROPERTY} system property,
     * otherwise null, which allows none.
     */
    public String getAllowedRedirectDomains() {
        return allowedRedirectDomains != null ? allowedRedirectDomains
            : System.getProperty(ALLOWED_REDIRECT_DOMAINS_PROPERTY);
    }

    /**
     * Sets the comma separated list of domains a redirect may lead to, for example
     * ".us-east1.company.com,.us-east2.company.com". An entry that starts with a dot allows
     * every host below that domain, any other entry allows that one host.
     * <p>
     * A redirect that stays below the upload URL, with the same protocol, host and port, does
     * not need an entry. The list allows any port and path of a host, for a download and for a
     * delete. List the host of the upload URL to allow its other ports and paths.
     */
    public void setAllowedRedirectDomains(String allowedRedirectDomains) {
        this.allowedRedirectDomains = allowedRedirectDomains;
    }

    /**
     * Whether the host is in the list of domains a redirect may lead to.
     */
    public boolean isRedirectHostAllowed(String host) {
        final String domains = getAllowedRedirectDomains();
        if (domains == null || host == null) {
            return false;
        }
        final String name = host.toLowerCase(Locale.ROOT);
        final String target = name.endsWith(".") ? name.substring(0, name.length() - 1) : name;
        return splitList(domains).stream()
            .anyMatch(domain -> domain.startsWith(".") ? target.endsWith(domain) : target.equals(domain));
    }

    /**
     * Whether a download or a delete uses the URL of the received message as it is. Returns the
     * value set on this policy, otherwise the {@value #USE_MESSAGE_URL_ON_CONSUME_PROPERTY}
     * system property, otherwise {@value #DEFAULT_USE_MESSAGE_URL_ON_CONSUME}.
     */
    public boolean isUseMessageUrlOnConsume() {
        return resolve(useMessageUrlOnConsume, USE_MESSAGE_URL_ON_CONSUME_PROPERTY,
            DEFAULT_USE_MESSAGE_URL_ON_CONSUME);
    }

    /**
     * Sets whether a download or a delete accepts any location in the URL of the received
     * message. By default that URL has to be below the upload URL, with the same protocol, host
     * and port, and any other URL is refused.
     * <p>
     * When true, the URL may lead to any host or folder with the protocol of the upload URL. The
     * sender of the message then selects the location that is downloaded or deleted.
     */
    public void setUseMessageUrlOnConsume(boolean useMessageUrlOnConsume) {
        this.useMessageUrlOnConsume = useMessageUrlOnConsume;
    }

    /**
     * Whether a download or a delete adds the blob id of the received message to the upload URL.
     * Returns the value set on this policy, otherwise the
     * {@value #USE_UPLOAD_URL_ON_CONSUME_PROPERTY} system property, otherwise
     * {@value #DEFAULT_USE_UPLOAD_URL_ON_CONSUME}.
     */
    public boolean isUseUploadUrlOnConsume() {
        return resolve(useUploadUrlOnConsume, USE_UPLOAD_URL_ON_CONSUME_PROPERTY,
            DEFAULT_USE_UPLOAD_URL_ON_CONSUME);
    }

    /**
     * Sets whether a download or a delete replaces the protocol, host and port in the URL of the
     * received message with those of the upload URL, which the broker sends when the client
     * connects unless the client sets one. The blob id is the part of the message URL that
     * follows the path of the upload URL, so that path has to be the same.
     * <p>
     * Use it when the sender reaches the same blob server by another address. With different blob
     * servers the request leads to another blob than the one the message identifies.
     * <p>
     * This is used instead of {@link #setUseMessageUrlOnConsume(boolean)} when both are set. It
     * has no effect on a file upload URL.
     */
    public void setUseUploadUrlOnConsume(boolean useUploadUrlOnConsume) {
        this.useUploadUrlOnConsume = useUploadUrlOnConsume;
    }

    /**
     * Whether symbolic links in the upload folder of a file upload URL are followed. Returns
     * the value set on this policy, otherwise the {@value #FOLLOW_SYMBOLIC_LINKS_PROPERTY}
     * system property, otherwise {@value #DEFAULT_FOLLOW_SYMBOLIC_LINKS}.
     */
    public boolean isFollowSymbolicLinks() {
        return resolve(followSymbolicLinks, FOLLOW_SYMBOLIC_LINKS_PROPERTY, DEFAULT_FOLLOW_SYMBOLIC_LINKS);
    }

    /**
     * Sets whether symbolic links in the upload folder of a file upload URL are followed.
     * Links let an operator spread the folder over several disks, and a link may lead outside
     * of the folder, so the folder and the links in it have to be trusted. When false, a blob
     * that is reached through a link is refused. The upload folder itself may be a link in
     * both cases.
     */
    public void setFollowSymbolicLinks(boolean followSymbolicLinks) {
        this.followSymbolicLinks = followSymbolicLinks;
    }

    /**
     * The SSL context for an https upload URL, or null for the default of the JVM.
     */
    public SslContext getSslContext() {
        return sslContext == null ? null : sslContext.getSslContext();
    }

    /**
     * Sets the SSL context for an https upload URL. It holds the certificates to trust and the
     * client certificate, so that the settings of the JVM do not have to be changed for a blob
     * server. The host name in the certificate of the server is checked in any case.
     * <p>
     * When left unset, the key and trust managers of the connection factory are used, see
     * {@link #setUseConnectionFactorySslContext(boolean)}, and without them the default of the JVM.
     * <p>
     * The context is also used for the host that a redirect leads to.
     */
    public void setSslContext(SslContext sslContext) {
        this.sslContext = sslContext == null ? null : new BlobSslContext(sslContext);
    }

    /**
     * Whether the key and trust managers of the connection factory are used for an https upload
     * URL. Returns the value set on this policy, otherwise the
     * {@value #USE_CONNECTION_FACTORY_SSL_CONTEXT_PROPERTY} system property, otherwise
     * {@value #DEFAULT_USE_CONNECTION_FACTORY_SSL_CONTEXT}.
     */
    public boolean isUseConnectionFactorySslContext() {
        return resolve(useConnectionFactorySslContext, USE_CONNECTION_FACTORY_SSL_CONTEXT_PROPERTY,
            DEFAULT_USE_CONNECTION_FACTORY_SSL_CONTEXT);
    }

    /**
     * Sets whether the key and trust managers of an
     * {@link org.apache.activemq.ActiveMQSslConnectionFactory} are used for an https upload URL
     * when this policy has no SSL context. Set it to false to use the default of the JVM, for
     * example when the trust store of the factory does not have the certificate of the blob
     * server. It is read when the connection is created.
     */
    public void setUseConnectionFactorySslContext(boolean useConnectionFactorySslContext) {
        this.useConnectionFactorySslContext = useConnectionFactorySslContext;
    }

    /**
     * The socket factory of the SSL context, or null when there is none.
     */
    SSLSocketFactory getSslSocketFactory() throws IOException {
        return sslContext == null ? null : sslContext.getSocketFactory();
    }

    /**
     * Returns the upload strategy for the upload URL: the file system
     * strategy for a file URL, otherwise the default strategy, which
     * supports http and https.
     * 
     * @return
     */
    protected BlobUploadStrategy createUploadStrategy() {
    	BlobUploadStrategy strategy;
    	try {
            URL url = new URL(getUploadUrl());

            if (url.getProtocol().equalsIgnoreCase("FILE")) {
                strategy = new FileSystemBlobStrategy(this);
            } else {
                strategy = new DefaultBlobUploadStrategy(this);
            }
        } catch (MalformedURLException e) {
            strategy = new DefaultBlobUploadStrategy(this);
        } catch (URISyntaxException e) {
            strategy = new DefaultBlobUploadStrategy(this);
        }
        return strategy;
    }
    
    /**
     * Returns the download strategy for the upload URL: the file system
     * strategy for a file URL, otherwise the default strategy, which
     * supports http and https.
     * 
     * @return
     */
    protected BlobDownloadStrategy createDownloadStrategy() {
        BlobDownloadStrategy strategy;
        try {
            URL url = new URL(getUploadUrl());
            
            if (url.getProtocol().equalsIgnoreCase("FILE")) {
                strategy = new FileSystemBlobStrategy(this);
            } else {
                strategy = new DefaultBlobDownloadStrategy(this);
            }
        } catch (MalformedURLException e) {
            strategy = new DefaultBlobDownloadStrategy(this);
        } catch (URISyntaxException e) {
            strategy = new DefaultBlobDownloadStrategy(this);
        }
        return strategy;
    }

    
}
