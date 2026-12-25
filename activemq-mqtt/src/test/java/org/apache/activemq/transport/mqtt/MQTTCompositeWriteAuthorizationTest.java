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
package org.apache.activemq.transport.mqtt;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

import java.util.concurrent.TimeUnit;

import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.filter.DestinationMap;
import org.apache.activemq.jaas.GroupPrincipal;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.SimpleAuthorizationMap;
import org.fusesource.mqtt.client.BlockingConnection;
import org.fusesource.mqtt.client.MQTT;
import org.fusesource.mqtt.client.Message;
import org.fusesource.mqtt.client.QoS;
import org.fusesource.mqtt.client.Topic;
import org.junit.Test;

/** An MQTT client reaches a topic through a name with a comma only if it could publish to that topic directly. */
public class MQTTCompositeWriteAuthorizationTest extends MQTTAuthTestSupport {

    @Override
    protected BrokerPlugin configureAuthorization() throws Exception {
        DestinationMap acls = new DestinationMap();
        acls.put(new ActiveMQTopic(">"), new GroupPrincipal("admins"));
        acls.put(new ActiveMQTopic("GUEST.>"), new GroupPrincipal("guests"));
        return new AuthorizationPlugin(new SimpleAuthorizationMap(acls, acls, acls));
    }

    @Test(timeout = 60000)
    public void compositeNeedsWritePermissionForEachTopic() throws Exception {
        BlockingConnection admin = connect("admin", "admin", "admin");
        admin.subscribe(new Topic[] {new Topic("PAYMENTS", QoS.AT_LEAST_ONCE), new Topic("GUEST/jobs", QoS.AT_LEAST_ONCE)});

        BlockingConnection guest = connect("guest", "password", "guest");
        // MQTT 3 has no answer for a refused message, so only its arrival counts
        guest.publish("GUEST/jobs,PAYMENTS", "refused".getBytes(), QoS.AT_MOST_ONCE, false);
        assertNull(admin.receive(1, TimeUnit.SECONDS));

        BlockingConnection allowedGuest = connect("guest", "password", "allowed-guest");
        allowedGuest.publish("GUEST/jobs", "allowed".getBytes(), QoS.AT_MOST_ONCE, false);
        assertReceived("allowed", admin);

        admin.publish("GUEST/jobs,PAYMENTS", "from admin".getBytes(), QoS.AT_MOST_ONCE, false);
        assertReceived("from admin", admin);
        assertReceived("from admin", admin);

        admin.kill();
        allowedGuest.kill();
        guest.kill();
    }

    private BlockingConnection connect(String user, String password, String clientId) throws Exception {
        MQTT mqtt = createMQTTConnection(clientId, true);
        mqtt.setUserName(user);
        mqtt.setPassword(password);
        mqtt.setReconnectAttemptsMax(0);
        BlockingConnection connection = mqtt.blockingConnection();
        connection.connect();
        return connection;
    }

    private static void assertReceived(String text, BlockingConnection connection) throws Exception {
        Message message = connection.receive(5, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(text, new String(message.getPayload()));
        message.ack();
    }
}
