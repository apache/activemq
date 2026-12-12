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

import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;

/**
 * The policy for configuring how BLOBs (Binary Large OBjects) are transferred
 * out of band between producers, brokers and consumers.
 *
 * 
 */
public class BlobTransferPolicy {

    /** Default comma-separated list of URL schemes a received BLOB message URL may use. */
    public static final String DEFAULT_ALLOWED_PROTOCOLS = "http,https";

    /** System property consulted by {@link #getAllowedProtocols()} when not set on the instance. */
    public static final String ALLOWED_PROTOCOLS_PROPERTY = "org.apache.activemq.blob.allowedProtocols";

    /** Default for whether HTTP(S) BLOB transfers follow redirects. */
    public static final boolean DEFAULT_FOLLOW_REDIRECTS = true;

    /** System property consulted by {@link #isFollowRedirects()} when not set on the instance. */
    public static final String FOLLOW_REDIRECTS_PROPERTY = "org.apache.activemq.blob.followRedirects";

    private String defaultUploadUrl = "http://localhost:8080/uploads/";
    private String brokerUploadUrl;
    private String uploadUrl;
    private int bufferSize = 128 * 1024;
    private BlobUploadStrategy uploadStrategy;
    private BlobDownloadStrategy downloadStrategy;
    // null means "not set explicitly": resolve from the system property, then the default.
    private String allowedProtocols;
    private Boolean followRedirects;

    /**
     * Returns a copy of this policy object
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
        return that;
    }

    public String getUploadUrl() {
        if (uploadUrl == null) {
            uploadUrl = getBrokerUploadUrl();
            if (uploadUrl == null) {
                uploadUrl = getDefaultUploadUrl();
            }
        }
        return uploadUrl;
    }

    /**
     * Sets the upload URL to use explicitly on the client which will
     * overload the default or the broker's URL. This allows the client to decide
     * where to upload files to irrespective of the brokers configuration.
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
        if (uploadStrategy == null) {
            uploadStrategy = createUploadStrategy();
        }
        return uploadStrategy;
    }

    public BlobDownloadStrategy getDownloadStrategy() {
        if(downloadStrategy == null) {
            downloadStrategy = createDownloadStrategy();
        }
        return downloadStrategy;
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
     * The comma-separated list of URL schemes a received BLOB message URL is
     * allowed to use (for example {@code "http,https"}), checked by the download
     * strategy before any network access. Resolution order: the value set on this
     * instance, else the {@value #ALLOWED_PROTOCOLS_PROPERTY} system property, else
     * {@value #DEFAULT_ALLOWED_PROTOCOLS}.
     */
    public String getAllowedProtocols() {
        if (allowedProtocols != null) {
            return allowedProtocols;
        }
        return System.getProperty(ALLOWED_PROTOCOLS_PROPERTY, DEFAULT_ALLOWED_PROTOCOLS);
    }

    /**
     * Restricts the URL schemes a received BLOB message URL may use. A null value
     * (the default) falls back to the {@value #ALLOWED_PROTOCOLS_PROPERTY} system
     * property and then {@value #DEFAULT_ALLOWED_PROTOCOLS}.
     */
    public void setAllowedProtocols(String allowedProtocols) {
        this.allowedProtocols = allowedProtocols;
    }

    /**
     * Whether the given URL scheme is one of {@link #getAllowedProtocols()},
     * compared without regard to case or surrounding whitespace.
     */
    public boolean isProtocolAllowed(String protocol) {
        if (protocol == null) {
            return false;
        }
        for (String allowed : getAllowedProtocols().split(",")) {
            if (allowed.trim().equalsIgnoreCase(protocol)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether HTTP(S) BLOB transfers follow redirects. On by default: the message
     * URL is validated (protocol, host and port) before the request, so a redirect
     * is one returned by the already-trusted endpoint. Set it false to refuse to
     * follow redirects at all. Resolution order: the value set on this instance,
     * else the {@value #FOLLOW_REDIRECTS_PROPERTY} system property, else
     * {@value #DEFAULT_FOLLOW_REDIRECTS}.
     */
    public boolean isFollowRedirects() {
        if (followRedirects != null) {
            return followRedirects;
        }
        String value = System.getProperty(FOLLOW_REDIRECTS_PROPERTY);
        if (value != null) {
            return Boolean.parseBoolean(value);
        }
        return DEFAULT_FOLLOW_REDIRECTS;
    }

    /**
     * Sets whether HTTP(S) BLOB transfers follow redirects, overriding the
     * {@value #FOLLOW_REDIRECTS_PROPERTY} system property and the default.
     */
    public void setFollowRedirects(boolean followRedirects) {
        this.followRedirects = followRedirects;
    }

    /**
     * Returns the upload strategy depending on the information from the
     * uploadURL. Currently supportet HTTP 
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
     * Returns the download strategy depending on the information from the
     * uploadURL. Currently supportet HTTP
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
