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
package org.apache.activemq.store.kahadb;

import static org.junit.Assert.assertEquals;

import java.util.Set;
import java.util.TreeSet;

import jakarta.jms.Connection;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A wildcard durable subscription gets a topic that was created while it was offline. After
 * a restart the broker may load that topic before the one that restores the subscription.
 */
@RunWith(Parameterized.class)
public class DurableSubscriptionMissingTopicTest {

    private static final String BROKER_NAME = "subscription-missing-topic";

    @Parameterized.Parameters(name = "keepDurableSubsActive={0}")
    public static Object[] parameters() {
        return new Object[] {true, false};
    }

    @Parameterized.Parameter
    public boolean keepDurableSubsActive;

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private BrokerService broker;

    @Before
    public void startBroker() throws Exception {
        broker = new BrokerService();
        broker.setBrokerName(BROKER_NAME);
        broker.setKeepDurableSubsActive(keepDurableSubsActive);
        broker.setAdvisorySupport(false);
        broker.setUseJmx(false);
        KahaDBPersistenceAdapter adapter = new KahaDBPersistenceAdapter();
        adapter.setDirectory(temporaryFolder.getRoot());
        broker.setPersistenceAdapter(adapter);
        broker.start();
        broker.waitUntilStarted();
    }

    @After
    public void stopBroker() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
    }

    @Test(timeout = 60000)
    public void testTopicCreatedWhileOffline() throws Exception {
        checkTopicCreatedWhileOffline(false);
    }

    @Test(timeout = 60000)
    public void testTopicCreatedWhileOfflineBeforeRestart() throws Exception {
        checkTopicCreatedWhileOffline(true);
    }

    private void checkTopicCreatedWhileOffline(boolean restart) throws Exception {
        // The order in which the broker loads the two topics depends on their names.
        for (String[] names : new String[][] {{"offline.ab.a", "offline.ab.b"}, {"offline.ba.b", "offline.ba.a"}}) {
            String wildcard = names[0].substring(0, names[0].length() - 1) + "*";
            send(names[0], "creates the first topic");
            receive(wildcard, 0);
            send(names[1], "creates the second topic");
            if (restart) {
                stopBroker();
                startBroker();
            }

            // With keepDurableSubsActive the subscription got the message of the new topic already.
            receive(wildcard, keepDurableSubsActive ? 1 : 0);
            send(names[0], "first");
            send(names[1], "second");
            assertEquals(wildcard, Set.of("first", "second"), receive(wildcard, 2));
        }
    }

    private Set<String> receive(String topic, int count) throws Exception {
        Set<String> received = new TreeSet<>();
        try (Connection connection = factory().createConnection()) {
            connection.setClientID("client-" + topic.hashCode());
            connection.start();
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try (var subscriber = session.createDurableSubscriber(session.createTopic(topic), "durable")) {
                for (int i = 0; i < count; i++) {
                    var message = subscriber.receive(2000);
                    if (message != null) {
                        received.add(message.getBody(String.class));
                    }
                }
            }
        }
        return received;
    }

    private void send(String topic, String text) throws Exception {
        try (Connection connection = factory().createConnection()) {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createProducer(session.createTopic(topic)).send(session.createTextMessage(text));
        }
    }

    private static ActiveMQConnectionFactory factory() {
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false");
        factory.setWatchTopicAdvisories(false);
        return factory;
    }
}
