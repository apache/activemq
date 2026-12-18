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

import org.apache.activemq.broker.Connector;
import org.apache.activemq.command.BrokerInfo;
import org.apache.activemq.transport.tcp.SslParameterSupport;

import java.net.URI;
import java.util.Map;

public class ConnectorView implements ConnectorViewMBean {

    private final Connector connector;

    public ConnectorView(Connector connector) {
        this.connector = connector;
    }

    @Override
    public void start() throws Exception {
        connector.start();
    }

    @Override
    public String getBrokerName() {
        return getBrokerInfo().getBrokerName();
    }

    @Override
    public void stop() throws Exception {
        connector.stop();
    }

    public String getBrokerURL() {
        return getBrokerInfo().getBrokerURL();
    }

    public BrokerInfo getBrokerInfo() {
        return connector.getBrokerInfo();
    }

    /**
     * Resets the statistics
     */
    @Override
    public void resetStatistics() {
        connector.resetStatistics();
    }

    /**
     * enable statistics gathering
     */
    @Override
    public void enableStatistics() {
        connector.getStatistics().setEnabled(true);
    }

    /**
     * disable statistics gathering
     */
    @Override
    public void disableStatistics() {
        connector.getStatistics().setEnabled(false);
    }

    /**
     * Returns true if statistics is enabled
     *
     * @return true if statistics is enabled
     */
    @Override
    public boolean isStatisticsEnabled() {
        return connector.getStatistics().isEnabled();
    }

    @Override
    public long getOpenTransactionLimitExceededCount() {
        return connector.getStatistics().getOpenTransactionLimitExceeded().getCount();
    }

    @Override
    public long getInvalidTransactionIdCount() {
        return connector.getStatistics().getInvalidTransactionIds().getCount();
    }

    @Override
    public boolean isSsl() {
        return connector.isSsl();
    }

    /**
     * Returns the number of current connections
     */
    @Override
    public int connectionCount() {
        return connector.connectionCount();
    }

    /**
     * Returns true if updating cluster client URL is enabled
     *
     * @return true if update cluster client URL is enabled
     */
    @Override
    public boolean isUpdateClusterClients() {
        return this.connector.isUpdateClusterClients();
    }

    /**
     * Returns true if rebalancing cluster clients is enabled
     *
     * @return true if rebalance cluster clients is enabled
     */
    @Override
    public boolean isRebalanceClusterClients() {
        return this.connector.isRebalanceClusterClients();
    }

    /**
     * Returns true if updating cluster client URL when brokers are removed is
     * enabled
     *
     * @return true if update cluster client URL when brokers are removed is
     *         enabled
     */
    @Override
    public boolean isUpdateClusterClientsOnRemove() {
        return this.connector.isUpdateClusterClientsOnRemove();
    }

    /**
     * @return The comma separated string of regex patterns to match broker
     *         names for cluster client updates
     */
    @Override
    public String getUpdateClusterFilter() {
        return this.connector.getUpdateClusterFilter();
    }

    @Override
    public boolean isAllowLinkStealingEnabled() {
        return this.connector.isAllowLinkStealing();
    }

    @Override
    public long getMaxConnectionExceededCount() {
        return this.connector.getMaxConnectionExceededCount();
    }

    @Override
    public boolean isAutoStart() {
        return this.connector.isAutoStart();
    }

    @Override
    public boolean isStarted() {
        return this.connector.isStarted();
    }

    @Override
    public String getConnectURI() {
        URI tmpConnectUri = null;
        try {
            tmpConnectUri = this.connector.getConnectUri();
        } catch (Exception e) {}
        return (tmpConnectUri != null ? tmpConnectUri.toString() : null);
    }

    @Override
    public String getPublishableConnectURI() {
        URI publishableConnectURI = null;
        try {
            publishableConnectURI = this.connector.getPublishableConnectURI();
        } catch (Exception e) {}

        return (publishableConnectURI != null ? publishableConnectURI.toString() : null);
    }

    @Override
    public String getBrokerInfoString() {
        return getBrokerInfo().toString();
    }

    /**
     * Returns true the status monitor is enabled
     *
     * @return true if status monitor is enabled
     */
    @Override
    public boolean isEnableStatusMonitor() {
        return this.connector.isEnableStatusMonitor();
    }

    @Override
    public String getURI() {
        URI tmpURI = this.connector.getUri();
        return (tmpURI != null ? tmpURI.toString() : null);
    }

    @Override
    public String getDiscoveryURI() {
        URI tmpDiscoveryURI = this.connector.getDiscoveryUri();
        return (tmpDiscoveryURI != null ? tmpDiscoveryURI.toString() : null);
    }

    @Override
    public boolean isAuditNetworkProducers() {
        return this.connector.isAuditNetworkProducers();
    }

    /**
     * Returns the number of maximum producers allowed per-connection
     */
    @Override
    public int getMaximumProducersAllowedPerConnection() {
        return this.connector.getMaximumProducersAllowedPerConnection();
    }

    /**
     * Returns the number of maximum consumers allowed per-connection
     */
    @Override
    public int getMaximumConsumersAllowedPerConnection() {
        return this.connector.getMaximumConsumersAllowedPerConnection();
    }

    /**
     * Returns the number of current connections
     */
    @Override
    public int getConnectionCount() {
        return this.connector.connectionCount();
    }

    @Override
    public String getName() {
        return this.connector.getName();
    }

    @Override
    public String[] getNamedGroups() {
        return SslParameterSupport.namedGroups(SslView.options(this.connector));
    }

    @Override
    public boolean isRequirePostQuantumKeyExchange() {
        return SslParameterSupport.isPostQuantumRequired(SslView.options(this.connector));
    }

    @Override
    public String getSslClientCertificateMode() {
        return SslView.clientCertificateMode(this.connector);
    }

    @Override
    public Long getSslCertificateExpiry() {
        return SslView.certificateExpiry(this.connector);
    }

    @Override
    public Map<String, Integer> getSslConnectionCounts() {
        return SslView.connectionCounts(this.connector);
    }

    @Override
    public long getSslHandshakeFailureCount() {
        return this.connector.getStatistics().getSslHandshakeFailures().getCount();
    }
}
