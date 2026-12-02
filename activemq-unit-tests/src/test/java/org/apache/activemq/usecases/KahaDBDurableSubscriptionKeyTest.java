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
package org.apache.activemq.usecases;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.security.AuthenticationUser;
import org.apache.activemq.security.AuthorizationEntry;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.DefaultAuthorizationMap;
import org.apache.activemq.security.SimpleAuthenticationPlugin;
import org.apache.activemq.store.kahadb.KahaDBPersistenceAdapter;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.DefaultIOExceptionHandler;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
@Category(ParallelTest.class)
public class KahaDBDurableSubscriptionKeyTest {

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] {
            {"ascii", "c".repeat(40000), "s".repeat(40000)},
            {"multibyte-client-id", "\u3042".repeat(21845), "s"},
            {"multibyte-subscription-name", "c", "\u3042".repeat(21845)}
        });
    }

    @Rule
    public TemporaryFolder dataDirectory = new TemporaryFolder();

    private final String clientId;
    private final String subscriptionName;
    private final AtomicReference<IOException> storeFailure = new AtomicReference<>();
    private BrokerService broker;
    private ActiveMQConnectionFactory factory;

    public KahaDBDurableSubscriptionKeyTest(String name, String clientId, String subscriptionName) {
        this.clientId = clientId;
        this.subscriptionName = subscriptionName;
    }

    @Before
    public void startBroker() throws Exception {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setTopic("TestTopic");
        entry.setRead("readers");
        entry.setWrite("writers");
        entry.setAdmin("admins");

        broker = new BrokerService();
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.setDestinations(new ActiveMQDestination[] {new ActiveMQTopic("TestTopic")});
        broker.setPlugins(new BrokerPlugin[] {
            new SimpleAuthenticationPlugin(Arrays.asList(
                    new AuthenticationUser("reader", "reader-password", "readers"),
                    new AuthenticationUser("writer", "writer-password", "writers"))),
            new AuthorizationPlugin(new DefaultAuthorizationMap(Collections.singletonList(entry)))
        });
        KahaDBPersistenceAdapter adapter = new KahaDBPersistenceAdapter();
        adapter.setDirectory(dataDirectory.getRoot());
        broker.setPersistenceAdapter(adapter);
        broker.setIoExceptionHandler(new DefaultIOExceptionHandler() {
            @Override
            public void handle(IOException exception) {
                storeFailure.compareAndSet(null, exception);
                super.handle(exception);
            }
        });
        TransportConnector connector = broker.addConnector(
                "tcp://localhost:0?wireFormat.maxFrameSize=10485760");
        broker.start();
        broker.waitUntilStarted();

        // Each field fits writeUTF; the combined KahaDB key does not. Tight
        // encoding would reject these fields locally before reaching the broker.
        factory = new ActiveMQConnectionFactory("tcp://localhost:"
                + connector.getPublishableConnectURI().getPort() + "?wireFormat.tightEncodingEnabled=false");
        factory.setWatchTopicAdvisories(false);
        factory.setSendTimeout(5000);
    }

    @After
    public void stopBroker() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 30000)
    public void testRejectsOversizedKeyWithoutStoppingBroker() throws Exception {
        try (Connection connection = factory.createConnection("reader", "reader-password")) {
            connection.setClientID(clientId);
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Topic topic = session.createTopic("TestTopic");
            JMSException error = assertThrows(JMSException.class,
                    () -> session.createDurableSubscriber(topic, subscriptionName));
            assertTrue(error.getMessage().contains("Subscription key exceeds max length"));
            // Recorded synchronously before the default handler starts its
            // shutdown thread, so an asynchronous broker stop cannot race this check.
            assertNull("Invalid client input reached the broker I/O handler", storeFailure.get());
        }

        try (Connection reader = factory.createConnection("reader", "reader-password");
             Connection writer = factory.createConnection("writer", "writer-password")) {
            reader.setClientID("healthy-client");
            reader.start();
            Session readSession = reader.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Topic topic = readSession.createTopic("TestTopic");
            MessageConsumer consumer = readSession.createDurableSubscriber(topic, "healthy-subscription");
            Session writeSession = writer.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = writeSession.createProducer(topic);
            producer.send(writeSession.createTextMessage("still running"));
            TextMessage message = (TextMessage) consumer.receive(5000);
            assertNotNull("Broker must still deliver messages after rejecting the key", message);
            assertEquals("still running", message.getText());
        }
        assertNull("Broker must not report a store failure", storeFailure.get());
        assertTrue(broker.isStarted());
        assertFalse(broker.isStopping());
    }
}
