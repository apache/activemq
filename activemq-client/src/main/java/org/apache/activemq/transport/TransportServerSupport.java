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
package org.apache.activemq.transport;

import java.net.URI;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Map;

import org.apache.activemq.broker.SslContext;
import org.apache.activemq.util.ServiceSupport;

/**
 * A useful base class for implementations of {@link TransportServer}
 * 
 * 
 */
public abstract class TransportServerSupport extends ServiceSupport implements TransportServer {

    private URI connectURI;
    private URI bindLocation;
    private TransportAcceptListener acceptListener;
    protected Map<String, Object> transportOptions;
    private SslContext sslContext;
    private boolean optionsChecked;
    protected boolean allowLinkStealing;

    public TransportServerSupport() {
    }

    public TransportServerSupport(URI location) {
        this.connectURI = location;
        this.bindLocation = location;
    }

    /**
     * @return Returns the acceptListener.
     */
    public TransportAcceptListener getAcceptListener() {
        return acceptListener;
    }

    /**
     * Registers an accept listener
     * 
     * @param acceptListener
     */
    public void setAcceptListener(TransportAcceptListener acceptListener) {
        this.acceptListener = acceptListener;
    }

    /**
     * @return Returns the location.
     */
    public URI getConnectURI() {
        return connectURI;
    }

    /**
     * @param location The location to set.
     */
    public void setConnectURI(URI location) {
        this.connectURI = location;
    }

    protected void onAcceptError(Exception e) {
        if (acceptListener != null) {
            acceptListener.onAcceptError(e);
        }
    }

    public URI getBindLocation() {
        return bindLocation;
    }

    public void setBindLocation(URI bindLocation) {
        this.bindLocation = bindLocation;
    }

    public void setTransportOption(Map<String, Object> transportOptions) {
        this.transportOptions = transportOptions;
    }

    public Map<String, Object> getTransportOptions() {
        return transportOptions;
    }

    /**
     * @return whether the broker has created this server and checked its options
     */
    public boolean isOptionsChecked() {
        return optionsChecked;
    }

    /** not a setter, which an option of the bind URI could call */
    public void markOptionsChecked() {
        this.optionsChecked = true;
    }

    /**
     * @return whether client certificates are required, optional or off, or null without TLS
     */
    public String getClientCertificateMode() {
        return null;
    }

    protected static String clientCertificateMode(boolean need, boolean want) {
        return need ? "required" : want ? "optional" : "off";
    }

    /**
     * @return the SslContext this server was bound with, or null for the default of the JVM
     */
    public SslContext getSslContext() {
        return sslContext;
    }

    public void setSslContext(SslContext sslContext) {
        this.sslContext = sslContext;
    }

    /**
     * @return the certificates from a key store of the server itself, empty when they come from an SslContext
     */
    public List<X509Certificate> getServerCertificates() {
        return List.of();
    }

    @Override
    public boolean isAllowLinkStealing() {
        return allowLinkStealing;
    }

    public void setAllowLinkStealing(boolean allowLinkStealing) {
        this.allowLinkStealing = allowLinkStealing;
    }

}
