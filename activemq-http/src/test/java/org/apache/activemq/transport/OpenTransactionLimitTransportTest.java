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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.TimeUnit;

import javax.jms.MessageProducer;
import javax.jms.Session;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.transport.stomp.Stomp;
import org.apache.activemq.transport.ws.StompWSConnection;
import org.apache.activemq.transport.ws.WSTransportTestSupport;
import org.apache.activemq.util.Wait;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.eclipse.jetty.websocket.client.ClientUpgradeRequest;
import org.eclipse.jetty.websocket.client.WebSocketClient;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies the per-connection open transaction limit on the transports that
 * live in the activemq-http module: STOMP over WebSocket and OpenWire over the
 * HTTP tunnel. The core matrix (OpenWire-tcp, STOMP-tcp, MQTT) lives in
 * {@code OpenTransactionLimitTest} in activemq-unit-tests; AMQP is covered by
 * {@code AmqpTransactionLimitTest} in activemq-amqp. STOMP over WebSocket
 * reports a refused begin synchronously (an ERROR frame); OpenWire over HTTP
 * sends the begin asynchronously, so the refusal shows up as the transaction
 * never being created and the broker count not rising.
 */
public class OpenTransactionLimitTransportTest extends WSTransportTestSupport {

    private WebSocketClient wsClient;
    private StompWSConnection wsStompConnection;
    private URIHolder httpUri;

    private static final class URIHolder {
        String value;
    }

    @Override
    protected void addAdditionalConnectors(BrokerService service) throws Exception {
        TransportConnector http = service.startTransportConnector(service.addConnector("http://localhost:0"));
        httpUri = new URIHolder();
        httpUri.value = http.getPublishableConnectURI().toString();
    }

    @Override
    @Before
    public void setUp() throws Exception {
        super.setUp();

        wsStompConnection = new StompWSConnection();
        ClientUpgradeRequest request = new ClientUpgradeRequest();
        request.setSubProtocols("v11.stomp");

        wsClient = new WebSocketClient(new HttpClient(new SslContextFactory.Client()));
        wsClient.start();
        wsClient.connect(wsStompConnection, wsConnectUri, request);
        if (!wsStompConnection.awaitConnection(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Could not connect to the STOMP WebSocket endpoint");
        }

        String connect = "STOMP\n" + "accept-version:1.1\n" + "host:localhost\n" + "\n" + Stomp.NULL;
        wsStompConnection.sendRawFrame(connect);
        String connected = wsStompConnection.receive(30, TimeUnit.SECONDS);
        assertNotNull(connected);
        assertTrue(connected.startsWith("CONNECTED"));
    }

    @Override
    @After
    public void tearDown() throws Exception {
        if (wsStompConnection != null) {
            wsStompConnection.close();
            wsStompConnection = null;
            wsClient = null;
        }
        super.tearDown();
    }

    @Test(timeout = 60000)
    public void testStompOverWebSocketEnforcesPerConnectionLimit() throws Exception {
        broker.setMaxOpenLocalTransactionsPerConnection(5);

        for (int i = 1; i <= 5; i++) {
            beginOverWebSocket("tx-" + i);
        }
        assertTrue(Wait.waitFor(() -> broker.getCurrentOpenTransactionCount() == 5, 10000));

        wsStompConnection.sendRawFrame("BEGIN\ntransaction:tx-over\nreceipt:r-tx-over\n\n" + Stomp.NULL);
        String response = wsStompConnection.receive(5, TimeUnit.SECONDS);
        assertNotNull(response);
        assertTrue(response, response.startsWith(Stomp.Responses.ERROR));
        assertTrue(response, response.contains("maximum number of open local transactions"));
        assertEquals(5, broker.getCurrentOpenTransactionCount());
    }

    @Test(timeout = 60000)
    public void testOpenWireOverHttpEnforcesPerConnectionLimit() throws Exception {
        broker.setMaxOpenLocalTransactionsPerConnection(5);

        ActiveMQConnection connection =
                (ActiveMQConnection) new ActiveMQConnectionFactory(httpUri.value).createConnection();
        try {
            connection.start();
            ActiveMQQueue queue = new ActiveMQQueue("OPEN.TX.LIMIT");
            for (int i = 0; i < 5; i++) {
                Session session = connection.createSession(true, Session.SESSION_TRANSACTED);
                MessageProducer producer = session.createProducer(queue);
                producer.send(session.createTextMessage("open"));
            }
            assertTrue(Wait.waitFor(() -> broker.getCurrentOpenTransactionCount() == 5, 10000));

            // OpenWire sends the begin asynchronously, so the refusal surfaces
            // on the next synchronous round-trip: committing the transaction the
            // broker refused to start fails.
            boolean refused = false;
            try {
                Session over = connection.createSession(true, Session.SESSION_TRANSACTED);
                MessageProducer producer = over.createProducer(queue);
                producer.send(over.createTextMessage("over"));
                over.commit();
            } catch (javax.jms.JMSException expected) {
                refused = true;
            }
            assertTrue("the over-limit transaction should be refused", refused);

            // Only the refused transaction is lost: the connection and the
            // transactions it already holds stay open.
            assertFalse("the refusal should not fail the connection", connection.isTransportFailed());
            assertEquals(5, broker.getCurrentOpenTransactionCount());
        } finally {
            connection.close();
        }
    }

    private void beginOverWebSocket(String txId) throws Exception {
        String receipt = "r-" + txId;
        wsStompConnection.sendRawFrame("BEGIN\n" + "transaction:" + txId + "\n" + "receipt:" + receipt + "\n\n" + Stomp.NULL);
        String response = wsStompConnection.receive(5, TimeUnit.SECONDS);
        if (response == null || !response.startsWith(Stomp.Responses.RECEIPT)) {
            throw new IllegalStateException("Broker did not accept the begin: " + response);
        }
    }
}
