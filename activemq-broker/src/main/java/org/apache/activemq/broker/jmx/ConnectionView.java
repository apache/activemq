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
package org.apache.activemq.broker.jmx;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Set;

import javax.management.ObjectName;
import javax.net.ssl.SSLSession;

import org.apache.activemq.broker.Connection;
import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.util.IOExceptionSupport;

public class ConnectionView implements ConnectionViewMBean {

    private final Connection connection;
    private final ManagementContext managementContext;
    private String userName;

    public ConnectionView(Connection connection) {
        this(connection, null);
    }

    public ConnectionView(Connection connection, ManagementContext managementContext) {
        this.connection = connection;
        this.managementContext = managementContext;
    }

    @Override
    public void start() throws Exception {
        connection.start();
    }

    @Override
    public void stop() throws Exception {
        connection.stop();
    }

    /**
     * @return true if the Connection is slow
     */
    @Override
    public boolean isSlow() {
        return connection.isSlow();
    }

    /**
     * @return if after being marked, the Connection is still writing
     */
    @Override
    public boolean isBlocked() {
        return connection.isBlocked();
    }

    /**
     * @return true if the Connection is connected
     */
    @Override
    public boolean isConnected() {
        return connection.isConnected();
    }

    /**
     * @return true if the Connection is active
     */
    @Override
    public boolean isActive() {
        return connection.isActive();
    }

    @Override
    public int getDispatchQueueSize() {
        return connection.getDispatchQueueSize();
    }

    /**
     * Resets the statistics
     */
    @Override
    public void resetStatistics() {
        connection.getStatistics().reset();
    }

    @Override
    public String getRemoteAddress() {
        return connection.getRemoteAddress();
    }

    @Override
    public String getClientId() {
        return connection.getClientId();
    }

    @Override
    public String getConnectionId() {
        return connection.getConnectionId();
    }

    @Override
    public String getUserName() {
        return userName;
    }

    public void setUserName(String userName) {
        this.userName = userName;
    }

    @Override
    public ObjectName[] getConsumers() {
        ObjectName[] result = null;

        if (connection != null && managementContext != null) {

            try {
                ObjectName query = createConsumerQuery(connection.getClientId());
                Set<ObjectName> names = managementContext.queryNames(query, null);
                result = names.toArray(new ObjectName[0]);
            } catch (Exception e) {
            }
        }

        return result;
    }

    @Override
    public ObjectName[] getProducers() {
        ObjectName[] result = null;

        if (connection != null && managementContext != null) {

            try {
                ObjectName query = createProducerQueury(connection.getClientId());
                Set<ObjectName> names = managementContext.queryNames(query, null);
                result = names.toArray(new ObjectName[0]);
            } catch (Exception e) {
            }
        }

        return result;
    }

    private ObjectName createConsumerQuery(String clientId) throws IOException {
        try {
            return BrokerMBeanSupport.createConsumerQueury(managementContext.getJmxDomainName(), clientId);
        } catch (Throwable e) {
            throw IOExceptionSupport.create(e);
        }
    }

    private ObjectName createProducerQueury(String clientId) throws IOException {
        try {
            return BrokerMBeanSupport.createProducerQueury(managementContext.getJmxDomainName(), clientId);
        } catch (Throwable e) {
            throw IOExceptionSupport.create(e);
        }
    }

    @Override
    public int getActiveTransactionCount() {
        return connection.getActiveTransactionCount();
    }

    @Override
    public Long getOldestActiveTransactionDuration() {
        return connection.getOldestActiveTransactionDuration();
    }

    @Override
    public long getOpenTransactionLimitExceededCount() {
        return connection.getStatistics().getOpenTransactionLimitExceeded().getCount();
    }

    @Override
    public boolean isFaultTolerantConnection() {
        return connection.isFaultTolerantConnection();
    }

    @Override
    public boolean isManageable() {
        return connection.isManageable();
    }

    @Override
    public boolean isNetworkConnection() {
        return connection.isNetworkConnection();
    }

    @Override
    public long getConnectedTimestamp() {
        return connection.getConnectedTimestamp();
    }

    @Override
    public String getWireFormatInfo() {
        if (connection instanceof TransportConnection) {
            WireFormatInfo info = ((TransportConnection) connection).getRemoteWireFormatInfo();
            return (info != null) ? info.toString() : "WireFormatInfo not available";
        }
        return "WireFormatInfo not available";
    }

    @Override
    public boolean isSsl() {
        return connection.getConnector() != null && connection.getConnector().isSsl();
    }

    @Override
    public String getSslProtocol() {
        SSLSession session = SslView.session(connection);
        return session != null ? session.getProtocol() : null;
    }

    @Override
    public String getSslCipherSuite() {
        SSLSession session = SslView.session(connection);
        return session != null ? session.getCipherSuite() : null;
    }

    @Override
    public String getSslKeyExchange() {
        return SslView.keyExchange(connection);
    }

    @Override
    public String getSslRequestedServerName() {
        return SslView.requestedServerName(SslView.session(connection));
    }

    @Override
    public boolean isSslClientCertificate() {
        return SslView.clientCertificate(connection) != null;
    }

    @Override
    public String getSslClientSubject() {
        X509Certificate certificate = SslView.clientCertificate(connection);
        return certificate != null ? certificate.getSubjectX500Principal().getName() : null;
    }

    @Override
    public String getSslClientIssuer() {
        X509Certificate certificate = SslView.clientCertificate(connection);
        return certificate != null ? certificate.getIssuerX500Principal().getName() : null;
    }

    @Override
    public String getSslClientSerialNumber() {
        X509Certificate certificate = SslView.clientCertificate(connection);
        return certificate != null ? certificate.getSerialNumber().toString(16) : null;
    }

    @Override
    public Long getSslClientCertificateExpiry() {
        X509Certificate certificate = SslView.clientCertificate(connection);
        return certificate != null ? certificate.getNotAfter().getTime() : null;
    }
}
