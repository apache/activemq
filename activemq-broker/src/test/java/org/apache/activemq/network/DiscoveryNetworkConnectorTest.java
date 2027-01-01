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
package org.apache.activemq.network;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.net.URI;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.command.DiscoveryEvent;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.discovery.DiscoveryAgent;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class DiscoveryNetworkConnectorTest {

    @Test
    public void failedBridgeStartDoesNotPreventRediscovery() throws Exception {
        assertFailedBridgeStartCanBeRetried(false);
    }

    @Test
    public void failedDiscoveryNotificationDoesNotLeaveBridgeBehind() throws Exception {
        assertFailedBridgeStartCanBeRetried(true);
    }

    private void assertFailedBridgeStartCanBeRetried(boolean notificationFails) throws Exception {
        NetworkBridge bridge = mock(NetworkBridge.class);
        Transport transport = mock(Transport.class);
        DiscoveryAgent agent = mock(DiscoveryAgent.class);
        doThrow(new IOException("start failed")).doNothing().when(bridge).start();

        DiscoveryNetworkConnector connector = new DiscoveryNetworkConnector() {
            @Override
            protected Transport createLocalTransport() {
                return transport;
            }

            @Override
            protected NetworkBridge createBridge(Transport local, Transport remote, DiscoveryEvent event) {
                return bridge;
            }
        };
        connector.setLocalUri(URI.create("vm://local"));
        connector.setBrokerService(mock(BrokerService.class));
        connector.setDiscoveryAgent(agent);

        DiscoveryEvent first = new DiscoveryEvent("tcp://remote:61616");
        DiscoveryEvent second = new DiscoveryEvent("tcp://remote:61616");
        if (notificationFails) {
            doThrow(new IOException("notification failed")).when(agent).serviceFailed(first);
        }
        try (MockedStatic<TransportFactory> factory = Mockito.mockStatic(TransportFactory.class)) {
            factory.when(() -> TransportFactory.connect(any(URI.class), nullable(SslContext.class)))
                    .thenReturn(transport);
            connector.onServiceAdd(first);
            assertTrue(connector.activeBridges().isEmpty());
            verify(agent).serviceFailed(first);

            connector.onServiceAdd(second);
            assertEquals(1, connector.activeBridges().size());
            assertSame(bridge, connector.activeBridges().iterator().next());
            connector.onServiceRemove(first);
            assertEquals(1, connector.activeBridges().size());
        }
    }
}
