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
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;

import jakarta.jms.Connection;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import org.junit.Test;

public class StompWildcardPublishAuthorizationTest extends StompTestSupport {

    @Test(timeout = 15000)
    public void wildcardPublishRequiresFullWriteCoverage() throws Exception {
        stompConnect().connect("guest", "password");
        stompConnection.send("/queue/GUEST.*", "authorized", null,
                new HashMap<>(Map.of(Stomp.Headers.RECEIPT_REQUESTED, "allowed")));
        StompFrame allowed = stompConnection.receive(2000);
        assertEquals(Stomp.Responses.RECEIPT, allowed.getAction());
        assertEquals("allowed", allowed.getHeaders().get(Stomp.Headers.Response.RECEIPT_ID));

        try (Connection connection = cf.createConnection("guest", "password")) {
            connection.start();
            Session session = connection.createSession();
            var consumer = session.createConsumer(session.createQueue("GUEST.jobs"));
            TextMessage message = (TextMessage) consumer.receive(2000);
            assertNotNull(message);
            assertEquals("authorized", message.getText());
        }

        stompConnection.send("/queue/*.jobs", "denied", null,
                new HashMap<>(Map.of(Stomp.Headers.RECEIPT_REQUESTED, "denied")));
        StompFrame denied = stompConnection.receive(2000);
        assertEquals(Stomp.Responses.ERROR, denied.getAction());
        assertEquals("denied", denied.getHeaders().get(Stomp.Headers.Response.RECEIPT_ID));
        assertTrue(denied.getBody().contains("not authorized to write to"));
    }
}
