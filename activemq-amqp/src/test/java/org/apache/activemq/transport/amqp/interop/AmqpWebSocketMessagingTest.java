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
package org.apache.activemq.transport.amqp.interop;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.security.AuthenticationUser;
import org.apache.activemq.security.SimpleAuthenticationPlugin;
import org.apache.activemq.transport.amqp.client.AmqpClient;
import org.apache.activemq.transport.amqp.client.AmqpClientTestSupport;
import org.apache.activemq.transport.amqp.client.AmqpConnection;
import org.apache.activemq.transport.amqp.client.AmqpMessage;
import org.apache.activemq.transport.amqp.client.AmqpReceiver;
import org.apache.activemq.transport.amqp.client.AmqpSender;
import org.apache.activemq.transport.amqp.client.AmqpSession;
import org.apache.activemq.transport.amqp.client.sasl.PlainMechanism;
import org.apache.qpid.proton.amqp.messaging.AmqpValue;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

@RunWith(Parameterized.class)
public class AmqpWebSocketMessagingTest extends AmqpClientTestSupport {

    private static final String USER = "user";
    private static final String PASSWORD = "password";

    @Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][] {
            {"amqp+ws", false},
            {"amqp+wss", true}
        });
    }

    public AmqpWebSocketMessagingTest(String connectorScheme, boolean secure) {
        super(connectorScheme, secure);
    }

    @Override
    protected void addAdditionalPlugins(List<BrokerPlugin> plugins) throws Exception {
        plugins.add(new SimpleAuthenticationPlugin(Arrays.asList(
            new AuthenticationUser(USER, PASSWORD, "users"))));
    }

    @Test(timeout = 30000)
    public void testAuthenticatedMessageRoundTrip() throws Exception {
        // The Proton test client's WebSocket transport offers exactly "amqp".
        AmqpClient client = createAmqpClient(USER, PASSWORD);
        client.setMechanismRestriction(PlainMechanism.MECH_NAME);
        AmqpConnection connection = trackConnection(client.connect());
        AmqpSession session = connection.createSession();
        String address = "queue://" + getTestName();
        AmqpSender sender = session.createSender(address);
        AmqpReceiver receiver = session.createReceiver(address);

        AmqpMessage message = new AmqpMessage();
        message.setMessageId("websocket-message");
        message.setText("AMQP over " + getConnectorScheme());
        sender.send(message);

        receiver.flow(1);
        AmqpMessage received = receiver.receive(10, TimeUnit.SECONDS);
        assertNotNull("Should receive the message over WebSocket", received);
        assertEquals(message.getMessageId(), received.getMessageId());
        assertEquals("AMQP over " + getConnectorScheme(),
            ((AmqpValue) received.getWrappedMessage().getBody()).getValue());
        received.accept();

        receiver.close();
        sender.close();
        connection.close();
    }
}
