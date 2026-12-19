/*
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
package org.apache.activemq.broker.region;

import static org.junit.Assert.assertEquals;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.Connection;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.store.MessageRecoveryListener;
import org.apache.activemq.store.PersistenceAdapter;
import org.apache.activemq.store.ProxyTopicMessageStore;
import org.apache.activemq.store.TopicMessageStore;
import org.apache.activemq.store.jdbc.JDBCPersistenceAdapter;
import org.apache.activemq.store.jdbc.adapter.H2JDBCAdapter;
import org.apache.activemq.store.jdbc.h2.H2DB;
import org.apache.activemq.store.kahadb.KahaDBPersistenceAdapter;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * A topic browse reads from the head of the store even when a durable subscription recovers
 * from the same store right before the browse reads, as dispatch to an active durable
 * subscriber can at any time. On KahaDB the durable subscription recovery moves the topic's
 * batch position, so a browse that reads from it (resetBatching() + recoverNextMessages())
 * would start where the subscription stopped instead of at the head.
 */
@RunWith(Parameterized.class)
public class TopicBrowseBatchPositionTest {

    private static final int MESSAGE_COUNT = 50;
    private static final int PAGE_SIZE = 10;
    private static final int SUB_RECOVERED = 20;

    @Parameters(name = "{0}")
    public static Collection<Object[]> stores() {
        return Arrays.asList(new Object[][] {{"jdbc"}, {"kahadb"}});
    }

    @Rule
    public Timeout globalTimeout = new Timeout(60, TimeUnit.SECONDS);

    @Rule
    public TemporaryFolder dataFileDir = new TemporaryFolder(new File("target"));

    private final String storeType;
    private final ActiveMQTopic topic = new ActiveMQTopic("test.topic");
    private final AtomicBoolean interleave = new AtomicBoolean();
    private final AtomicInteger subRecovered = new AtomicInteger();
    private BrokerService broker;
    private Connection connection;

    public TopicBrowseBatchPositionTest(String storeType) {
        this.storeType = storeType;
    }

    // once, right before the browse reads (whichever store read it uses), recover a page for
    // durable sub "sub1"
    private TopicMessageStore interleaving(final TopicMessageStore store) {
        return new ProxyTopicMessageStore(store) {
            @Override
            public void recover(MessageRecoveryListener listener) throws Exception {
                recoverDurableSubPage(store);
                super.recover(listener);
            }

            @Override
            public void recover(MessageRecoveryListener listener, int maxReturned) throws Exception {
                recoverDurableSubPage(store);
                super.recover(listener, maxReturned);
            }

            @Override
            public void recoverNextMessages(int maxReturned, MessageRecoveryListener listener) throws Exception {
                recoverDurableSubPage(store);
                super.recoverNextMessages(maxReturned, listener);
            }
        };
    }

    private void recoverDurableSubPage(TopicMessageStore store) throws Exception {
        if (interleave.compareAndSet(true, false)) {
            store.recoverNextMessages("clientId", "sub1", SUB_RECOVERED, new CountingListener());
        }
    }

    private PersistenceAdapter createPersistenceAdapter() throws IOException {
        if ("jdbc".equals(storeType)) {
            JDBCPersistenceAdapter jdbc = new JDBCPersistenceAdapter() {
                @Override
                public TopicMessageStore createTopicMessageStore(ActiveMQTopic destination) throws IOException {
                    return interleaving(super.createTopicMessageStore(destination));
                }
            };
            jdbc.setDataSource(H2DB.createDataSource("TopicBrowseBatchPositionTest"));
            jdbc.setAdapter(new H2JDBCAdapter());
            return jdbc;
        }
        KahaDBPersistenceAdapter kahaDB = new KahaDBPersistenceAdapter() {
            @Override
            public TopicMessageStore createTopicMessageStore(ActiveMQTopic destination) throws IOException {
                return interleaving(super.createTopicMessageStore(destination));
            }
        };
        kahaDB.setDirectory(new File(dataFileDir.getRoot(), "kahadb"));
        return kahaDB;
    }

    @Before
    public void startBroker() throws Exception {
        broker = new BrokerService();
        broker.setUseJmx(false);
        broker.setSchedulerSupport(false);
        broker.setDataDirectoryFile(dataFileDir.getRoot());
        broker.setPersistenceAdapter(createPersistenceAdapter());
        broker.setDeleteAllMessagesOnStartup(true);

        PolicyMap policyMap = new PolicyMap();
        PolicyEntry policy = new PolicyEntry();
        policy.setExpireMessagesPeriod(0);
        policy.setMaxBrowsePageSize(PAGE_SIZE);
        policyMap.setDefaultEntry(policy);
        broker.setDestinationPolicy(policyMap);
        broker.start();
        broker.waitUntilStarted();

        connection = new ActiveMQConnectionFactory("vm://localhost").createConnection();
        connection.setClientID("clientId");
        connection.start();
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
        session.createDurableSubscriber(topic, "sub1").close();
        MessageProducer producer = session.createProducer(topic);
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            producer.send(session.createTextMessage("message" + i));
        }
        session.close();
    }

    @After
    public void stopBroker() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test
    public void testBrowseStartsAtTheHead() throws Exception {
        Destination destination = broker.getDestination(topic);
        interleave.set(true);
        Message[] browsed = destination.browse();
        // the interleaved durable sub recovery really happened
        assertEquals(SUB_RECOVERED, subRecovered.get());
        assertEquals(PAGE_SIZE, browsed.length);
        assertEquals("message0", ((ActiveMQTextMessage) browsed[0]).getText());
    }

    private class CountingListener implements MessageRecoveryListener {
        @Override
        public boolean recoverMessage(Message message) {
            subRecovered.incrementAndGet();
            return true;
        }

        @Override
        public boolean recoverMessageReference(MessageId ref) {
            return true;
        }

        @Override
        public boolean hasSpace() {
            return true;
        }

        @Override
        public boolean isDuplicate(MessageId ref) {
            return false;
        }
    }
}
