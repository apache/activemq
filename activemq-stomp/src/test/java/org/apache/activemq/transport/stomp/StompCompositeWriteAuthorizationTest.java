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
package org.apache.activemq.transport.stomp;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.jms.Connection;
import javax.jms.MessageConsumer;
import javax.jms.Session;
import javax.jms.TextMessage;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.filter.DestinationMapEntry;
import org.apache.activemq.security.AuthorizationEntry;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.DefaultAuthorizationMap;
import org.apache.activemq.security.TempDestinationAuthorizationEntry;
import org.junit.Test;

/** A STOMP client reaches a destination through a composite only if it could send to that destination directly. */
public class StompCompositeWriteAuthorizationTest extends StompTestSupport {

    @Override
    protected BrokerPlugin configureAuthorization() throws Exception {
        TempDestinationAuthorizationEntry temporary = new TempDestinationAuthorizationEntry();
        temporary.setRead("*");
        temporary.setWrite("guests,admins");
        temporary.setAdmin("*");
        DefaultAuthorizationMap map = new DefaultAuthorizationMap(List.<DestinationMapEntry>of(
                queueEntry(">", "admins"), queueEntry("GUEST.>", "guests")));
        map.setTempDestinationAuthorizationEntry(temporary);
        return new AuthorizationPlugin(map);
    }

    private static AuthorizationEntry queueEntry(String name, String roles) throws Exception {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setQueue(name);
        entry.setRead(roles);
        entry.setWrite(roles);
        entry.setAdmin(roles);
        return entry;
    }

    @Test(timeout = 30000)
    public void compositeNeedsWritePermissionForEachDestination() throws Exception {
        cf.setWatchTopicAdvisories(false);
        try (Connection connection = cf.createConnection("system", "manager")) {
            connection.start();
            Session session = connection.createSession();
            // The queue has to exist, or the missing permission to create it stops the message as well.
            MessageConsumer payments = session.createConsumer(session.createQueue("PAYMENTS"));

            List<String> composites = List.of("/queue/GUEST.jobs,/queue/PAYMENTS",
                    "/remote-temp-queue/queue://PAYMENTS,/queue/PAYMENTS",
                    "/remote-temp-queue/queue://GUEST.jobs,/queue/PAYMENTS");
            for (String composite : composites) {
                StompFrame refused = send("guest", "password", composite);
                assertEquals(composite, Stomp.Responses.ERROR, refused.getAction());
                assertTrue(refused.getBody(), refused.getBody().contains("User guest is not authorized to write to"));
            }
            assertNull(payments.receive(500));

            for (String composite : composites) {
                assertEquals(composite, Stomp.Responses.RECEIPT, send("system", "manager", composite).getAction());
                TextMessage message = (TextMessage) payments.receive(2000);
                assertNotNull(composite, message);
                assertEquals("from system", message.getText());
            }
        }
    }

    private StompFrame send(String user, String password, String destination) throws Exception {
        StompConnection connection = new StompConnection();
        stompConnect(connection);
        try {
            connection.connect(user, password);
            connection.send(destination, "from " + user, null, new HashMap<>(Map.of(Stomp.Headers.RECEIPT_REQUESTED, "sent")));
            return connection.receive(5000);
        } finally {
            connection.close();
        }
    }
}
