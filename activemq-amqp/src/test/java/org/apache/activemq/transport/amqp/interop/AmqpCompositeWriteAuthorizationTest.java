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

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.filter.DestinationMapEntry;
import org.apache.activemq.security.AuthenticationUser;
import org.apache.activemq.security.AuthorizationEntry;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.DefaultAuthorizationMap;
import org.apache.activemq.security.SimpleAuthenticationPlugin;
import org.apache.activemq.security.TempDestinationAuthorizationEntry;
import org.apache.activemq.transport.amqp.client.AmqpClientTestSupport;
import org.apache.activemq.transport.amqp.client.AmqpConnection;
import org.apache.activemq.transport.amqp.client.AmqpMessage;
import org.apache.activemq.transport.amqp.client.AmqpReceiver;
import org.apache.activemq.transport.amqp.client.AmqpSender;
import org.apache.activemq.transport.amqp.client.AmqpSession;
import org.junit.Test;

/** An AMQP client reaches a destination through a composite only if it could send to that destination directly. */
public class AmqpCompositeWriteAuthorizationTest extends AmqpClientTestSupport {

    @Override
    protected void addAdditionalPlugins(List<BrokerPlugin> plugins) throws Exception {
        TempDestinationAuthorizationEntry temporary = new TempDestinationAuthorizationEntry();
        temporary.setRead("*");
        temporary.setWrite("guests,admins");
        temporary.setAdmin("*");
        DefaultAuthorizationMap map = new DefaultAuthorizationMap(List.<DestinationMapEntry>of(
                queueEntry(">", "admins"), queueEntry("GUEST.>", "guests")));
        map.setTempDestinationAuthorizationEntry(temporary);
        plugins.add(new AuthorizationPlugin(map));
        plugins.add(new SimpleAuthenticationPlugin(List.of(
                new AuthenticationUser("guest", "password", "guests"),
                new AuthenticationUser("admin", "password", "admins"))));
    }

    /** The queue has to exist, or the missing permission to create it stops the message as well. */
    @Override
    protected void performAdditionalConfiguration(BrokerService brokerService) throws Exception {
        brokerService.setDestinations(new ActiveMQDestination[] {new ActiveMQQueue("PAYMENTS")});
    }

    private static AuthorizationEntry queueEntry(String name, String roles) throws Exception {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setQueue(name);
        entry.setRead(roles);
        entry.setWrite(roles);
        entry.setAdmin(roles);
        return entry;
    }

    @Test(timeout = 60000)
    public void compositeLinkNeedsWritePermissionForEachDestination() throws Exception {
        assertRefused(() -> {
            AmqpConnection connection = trackConnection(createAmqpConnection("guest", "password"));
            AmqpSender sender = connection.createSession().createSender("GUEST.jobs,PAYMENTS");
            sender.send(message());
        });
        assertPaymentsReceivesOnlyFromAdmin(session -> session.createSender("GUEST.jobs,PAYMENTS").send(message()));
    }

    @Test(timeout = 60000)
    public void compositeInMessageNeedsWritePermissionForEachDestination() throws Exception {
        List<String> composites = List.of("GUEST.jobs,PAYMENTS", "temp-queue://queue://PAYMENTS,",
                "temp-queue://queue://GUEST.jobs,queue://PAYMENTS");
        for (String composite : composites) {
            assertRefused(() -> sendTo(composite, trackConnection(createAmqpConnection("guest", "password")).createSession()));
        }
        assertPaymentsReceivesOnlyFromAdmin(composites.stream()
                .<SendWith>map(composite -> session -> sendTo(composite, session)).toArray(SendWith[]::new));
    }

    private static void sendTo(String destination, AmqpSession session) throws Exception {
        AmqpMessage message = message();
        message.setAddress(destination);
        session.createSender().send(message);
    }

    private static AmqpMessage message() {
        AmqpMessage message = new AmqpMessage();
        message.setText("payment");
        return message;
    }

    private interface Send {
        void run() throws Exception;
    }

    private interface SendWith {
        void run(AmqpSession session) throws Exception;
    }

    private static void assertRefused(Send send) {
        Exception refused = assertThrows(Exception.class, send::run);
        assertTrue(refused.toString(), refused.getMessage().contains("User guest is not authorized to write to"));
    }

    private void assertPaymentsReceivesOnlyFromAdmin(SendWith... sends) throws Exception {
        AmqpSession session = trackConnection(createAmqpConnection("admin", "password")).createSession();
        AmqpReceiver payments = session.createReceiver("PAYMENTS");
        payments.flow(sends.length);
        assertNull(payments.receive(500, TimeUnit.MILLISECONDS));
        for (SendWith send : sends) {
            send.run(session);
            assertNotNull(payments.receive(5, TimeUnit.SECONDS));
        }
    }
}
