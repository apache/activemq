/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.security;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;

import jakarta.jms.JMSSecurityException;
import jakarta.jms.TextMessage;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.QueueRegion;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.command.ActiveMQQueue;
import org.junit.Test;

public class QueueRecreationAuthorizationTest {

    @Test(timeout = 15_000)
    public void deniedExactConsumerDoesNotBlockQueueRecreation() throws Exception {
        var queue = new ActiveMQQueue("events");
        var broker = new BrokerService();
        broker.setBrokerName(getClass().getSimpleName());
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.setPlugins(new BrokerPlugin[] {
            new SimpleAuthenticationPlugin(List.of(new AuthenticationUser("reader", "password", "reader"),
                    new AuthenticationUser("writer", "password", "writer"))),
            new AuthorizationPlugin(authorizationMap(queue, "reader,writer"))
        });
        try {
            broker.start();
            broker.waitUntilStarted();
            broker.getDestination(queue);
            var factory = new ActiveMQConnectionFactory(broker.getVmConnectorURI());
            factory.setWatchTopicAdvisories(false);
            factory.setAlwaysSyncSend(true);
            try (var reader = factory.createConnection("reader", "password");
                 var readerSession = reader.createSession(); var denied = readerSession.createConsumer(queue);
                 var writer = factory.createConnection("writer", "password");
                 var writerSession = writer.createSession(); var allowed = writerSession.createConsumer(queue)) {
                var root = broker.getBroker();
                var authorization = (AuthorizationBroker) root.getAdaptor(AuthorizationBroker.class);
                var region = (RegionBroker) root.getAdaptor(RegionBroker.class);
                root.removeDestination(broker.getAdminConnectionContext(), queue, -1);
                assertNull("The original queue must be removed", region.getDestinationMap(queue).get(queue));
                var deniedId = ((ActiveMQMessageConsumer) denied).getConsumerId();
                var registered = ((QueueRegion) region.getQueueRegion()).getSubscriptions();
                assertTrue("The denied consumer must still be registered for reattachment", registered.containsKey(deniedId));
                authorization.setAuthorizationMap(authorizationMap(queue, "writer"));

                try (var producer = writerSession.createProducer(queue)) {
                    producer.send(writerSession.createTextMessage("after recreation"));
                }

                var recreated = region.getDestinationMap(queue).get(queue);
                assertNotNull("The authorized writer must be able to recreate the queue", recreated);
                assertTrue("The denied consumer must remain detached", recreated.getConsumers().stream()
                        .noneMatch(sub -> deniedId.equals(sub.getConsumerInfo().getConsumerId())));
                writer.start();
                var message = (TextMessage) allowed.receive(2_000);
                assertNotNull("The authorized consumer must receive from the recreated queue", message);
                assertEquals("after recreation", message.getText());
                assertThrows(JMSSecurityException.class, () -> readerSession.createConsumer(queue));
            }
        } finally {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    private static DefaultAuthorizationMap authorizationMap(ActiveMQQueue queue, String reader) throws Exception {
        var entry = new AuthorizationEntry();
        entry.setDestination(queue);
        entry.setRead(reader);
        entry.setWrite("writer");
        entry.setAdmin("writer");
        return new DefaultAuthorizationMap(List.of(entry));
    }
}
