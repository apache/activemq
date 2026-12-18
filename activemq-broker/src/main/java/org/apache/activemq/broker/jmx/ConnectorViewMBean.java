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

import java.util.Map;

import org.apache.activemq.Service;

import java.net.URI;

public interface ConnectorViewMBean extends Service {

    // [AMQ-9815] Non-getter makes this a JMX operation v attribute
    // TODO: Remove for 7.0
    @Deprecated(forRemoval = true)
    @MBeanInfo("Connection count")
    int connectionCount();

    /**
     * Resets the statistics
     */
    @MBeanInfo("Resets the statistics")
    void resetStatistics();

    /**
     * enable statistics gathering
     */
    @MBeanInfo("Enables statistics gathering")
    void enableStatistics();

    /**
     * disable statistics gathering
     */
    @MBeanInfo("Disables statistics gathering")
    void disableStatistics();

    /**
     * Returns true if statistics is enabled
     *
     * @return true if statistics is enabled
     */
    @MBeanInfo("Statistics gathering enabled")
    boolean isStatisticsEnabled();

    /**
     * @return the number of transaction begins on this connector's connections refused
     * because an open transaction limit was reached
     */
    @MBeanInfo("The number of transaction begins on this connector's connections refused because an open transaction limit was reached")
    long getOpenTransactionLimitExceededCount();

    /**
     * @return the number of commands on this connector's connections refused because
     * the transaction id did not belong to the client
     */
    @MBeanInfo("The number of commands on this connector's connections refused because the transaction id did not belong to the client")
    long getInvalidTransactionIdCount();

    @MBeanInfo("Connections are protected by SSL/TLS")
    boolean isSsl();

    /**
     * Returns true if link stealing is enabled on this Connector
     *
     * @return true if link stealing is enabled.
     */
    @MBeanInfo("Link Stealing enabled")
    boolean isAllowLinkStealingEnabled();

    /**
     * @return true if update client connections when brokers leave/join a cluster
     */
    @MBeanInfo("Update client URL's when brokers leave/join a custer enabled")
    boolean isUpdateClusterClients();

    /**
     * @return true if clients should be re-balanced across the cluster
     */
    @MBeanInfo("Rebalance clients across the broker cluster enabled")
    boolean isRebalanceClusterClients();

    /**
     * @return true if clients should be updated when
     * a broker is removed from a broker
     */
    @MBeanInfo("Update clients when a broker is removed from a network enabled.")
    boolean isUpdateClusterClientsOnRemove();

    /**
     * @return The comma separated string of regex patterns to match
     * broker names for cluster client updates
     */
    @MBeanInfo("Comma separated list of regex patterns to match broker names for cluster client updates.")
    String getUpdateClusterFilter();

    /**
     * @return The number of occurrences the max connection count
     * has been exceed
     */
    @MBeanInfo("Max connection exceeded count")
    long getMaxConnectionExceededCount();

    /**
     * @return true if transport connector auto start is enabled
     */
    @MBeanInfo("Auto-start enabled")
    boolean isAutoStart();

    /**
     * @return true if transport connector is started
     */
    @MBeanInfo("Connector started")
    boolean isStarted();

    /**
     * @return The direct connect uri
     */
    @MBeanInfo("Direct connect uri")
    public String getConnectURI();

    /**
     * @return The publishable connect uri
     */
    @MBeanInfo("Publishable connect uri")
    public String getPublishableConnectURI();

    @MBeanInfo("Broker name")
    public String getBrokerName();

    @MBeanInfo("String of the BrokerInfo data")
    public String getBrokerInfoString();

    @MBeanInfo("StatusMonitor enabled")
    public boolean isEnableStatusMonitor();

    @MBeanInfo("Connector URI")
    public String getURI();

    @MBeanInfo("DiscoveryURI")
    public String getDiscoveryURI();

    @MBeanInfo("AuditNetworkProducers enabled")
    public boolean isAuditNetworkProducers();

    @MBeanInfo("Maximum number of producers allowed per-connection")
    public int getMaximumProducersAllowedPerConnection();

    @MBeanInfo("Maximum number of consumers allowed per-connection")
    public int getMaximumConsumersAllowedPerConnection();

    @MBeanInfo("Connection count")
    public int getConnectionCount();

    @MBeanInfo("Connector name")
    String getName();

    @MBeanInfo("TLS named groups the connector is limited to, unset is the default of the JDK")
    String[] getNamedGroups();

    @MBeanInfo("Only post-quantum key exchange is accepted")
    boolean isRequirePostQuantumKeyExchange();

    @MBeanInfo("Client certificates are required, optional or off. Unset without SSL/TLS or while the connector is stopped.")
    String getSslClientCertificateMode();

    @MBeanInfo("Estimated time in ms since epoch when the certificate of the connector expires: the earliest of those in its key store or chosen by its key managers for each key type, which may not be the one a client gets. Unset while the connector is stopped, and until a client connects if the key store is set by javax.net.ssl system properties.")
    Long getSslCertificateExpiry();

    @MBeanInfo("Current connections for each negotiated TLS version, such as TLSv1.2. An https connection counts as unknown.")
    Map<String, Integer> getSslConnectionCounts();

    @MBeanInfo("The number of TLS handshakes on the connector that failed. A client that only closes its connection is not counted.")
    long getSslHandshakeFailureCount();
}
