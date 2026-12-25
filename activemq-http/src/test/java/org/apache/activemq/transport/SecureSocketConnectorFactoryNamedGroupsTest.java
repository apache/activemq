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

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.Test;

/**
 * An SslContextFactory or a Jetty connector handed in by the application is used as
 * it is, so the key exchange options of the connector cannot be applied to it.
 */
public class SecureSocketConnectorFactoryNamedGroupsTest {

    @Test
    public void keyExchangeOptionsAreRefusedWithASuppliedSslContextFactory() throws Exception {
        for (String option : new String[] {"requirePostQuantumKeyExchange", "namedGroups"}) {
            var factory = new SecureSocketConnectorFactory(new SslContextFactory.Server());
            factory.setTransportOptions(new HashMap<>(Map.of(option, "true")));
            var thrown = assertThrows(IllegalArgumentException.class, () -> factory.createConnector(new Server()));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains(option));
        }
    }

    @Test
    public void otherOptionsAreAcceptedWithASuppliedSslContextFactory() throws Exception {
        var factory = new SecureSocketConnectorFactory(new SslContextFactory.Server());
        factory.setTransportOptions(new HashMap<>(Map.of("needClientAuth", "true")));
        assertNotNull(factory.createConnector(new Server()));
    }

    /** The https and wss transports take a Jetty configuration from the application, they ignore one in the URI. */
    @Test(timeout = 60000)
    public void keyExchangeOptionsAreRefusedWithAConnectorOfTheJettyConfiguration() throws Exception {
        for (String location : new String[] {"https://localhost:0", "wss://localhost:0"}) {
            for (String option : new String[] {"requirePostQuantumKeyExchange=true", "namedGroups=X25519MLKEM768"}) {
                var server = serverWithAJettyConfiguration(location + "?transport." + option);
                try {
                    var thrown = assertThrows(location + " " + option, IllegalArgumentException.class, server::start);
                    assertTrue(thrown.getMessage(), thrown.getMessage().contains("Jetty configuration"));
                } finally {
                    server.stop();
                }
            }
        }
    }

    @Test(timeout = 60000)
    public void otherOptionsAreAcceptedWithAConnectorOfTheJettyConfiguration() throws Exception {
        var server = serverWithAJettyConfiguration("https://localhost:0?transport.needClientAuth=true");
        try {
            server.start();
            assertTrue(server.getConnectURI().getPort() > 0);
        } finally {
            server.stop();
        }
    }

    private static WebTransportServerSupport serverWithAJettyConfiguration(String location) throws Exception {
        var server = (WebTransportServerSupport) TransportFactory.bind(new URI(location));
        server.setJettyOptions(new HashMap<>(Map.of("config", "src/test/resources/jetty.xml")));
        server.setAcceptListener(new TransportAcceptListener() {
            @Override
            public void onAccept(Transport transport) {
            }

            @Override
            public void onAcceptError(Exception error) {
            }
        });
        return server;
    }
}
