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
package org.apache.activemq.store.jdbc.h2;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Collection;

import javax.sql.DataSource;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.Topic;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.region.DurableTopicSubscription;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.SharedDurableTopicSubscription;
import org.apache.activemq.broker.region.TopicRegion;
import org.apache.activemq.store.jdbc.JDBCPersistenceAdapter;
import org.apache.activemq.store.jdbc.Statements;
import org.apache.activemq.store.jdbc.adapter.H2JDBCAdapter;
import org.apache.activemq.util.SubscriptionKey;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * The JDBC store keeps a durable subscription in table columns, so whether a
 * subscription is shared is recorded in a column of its own. That column is
 * optional: a database without it keeps working, and only shared durable
 * subscriptions are refused.
 */
public class H2JDBCSharedSubscriptionTest {

    private static final String BROKER_NAME = "jdbc-shared-subscription";
    private static final String CLIENT_ID = "jdbc-shared-client";
    private static final String TOPIC_NAME = "test.jdbc.shared";
    private static final String SUBSCRIPTION_NAME = "jdbcSub";

    private DataSource dataSource;
    private BrokerService broker;
    private Connection connection;

    @Before
    public void setUp() throws Exception {
        dataSource = H2DB.createDataSource("H2JDBCSharedSubscriptionTest");
    }

    @After
    public void tearDown() throws Exception {
        stopBroker();
    }

    // The JDBC store does not marshal the subscription, so this does not
    // depend on the store OpenWire version, which is left at its default here.
    @Test(timeout = 120000)
    public void testSharedDurableSubscriptionIsStoredAsShared() throws Exception {
        startBroker(true, false, false);
        assertTrue(broker.getStoreOpenWireVersion() < 13);

        var session = connect();
        final var topic = session.createTopic(TOPIC_NAME);
        session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME).close();
        send(session, topic, 3);

        restartBroker(true, false, false);
        assertTrue("restored as a shared subscription",
            onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        session = connect();
        assertEquals(3, receiveAll(session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME)));
    }

    @Test(timeout = 120000)
    public void testUpgradeIsRecordedInTheStore() throws Exception {
        startBroker(true, true, false);

        var session = connect();
        final var topic = session.createTopic(TOPIC_NAME);
        session.createDurableSubscriber(topic, SUBSCRIPTION_NAME).close();
        send(session, topic, 3);
        session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME).close();

        restartBroker(true, false, false);
        assertTrue("restored as a shared subscription",
            onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        session = connect();
        assertEquals(3, receiveAll(session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME)));
    }

    @Test(timeout = 120000)
    public void testDowngradeIsRecordedInTheStore() throws Exception {
        startBroker(true, false, true);

        var session = connect();
        final var topic = session.createTopic(TOPIC_NAME);
        session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME).close();
        send(session, topic, 3);
        session.createDurableSubscriber(topic, SUBSCRIPTION_NAME).close();

        restartBroker(true, false, false);
        assertFalse("restored as an unshared subscription",
            onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        session = connect();
        assertEquals(3, receiveAll(session.createDurableSubscriber(topic, SUBSCRIPTION_NAME)));
    }

    // A database whose tables are managed outside the broker may not have the
    // column. Everything except shared durable subscriptions works as before.
    @Test(timeout = 120000)
    public void testSharedDurableRefusedWithoutTheColumn() throws Exception {
        startBroker(true, false, false);
        stopBroker();
        dropSharedColumn();
        startBroker(false, false, false);

        final var session = connect();
        final var topic = session.createTopic(TOPIC_NAME);
        final var refused = assertThrows(JMSException.class,
            () -> session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME));
        assertTrue(refused.getMessage(), refused.getMessage().contains("cannot record that a subscription is shared"));
        assertEquals("nothing may be left behind", 0, durableSubscriptions().size());

        // nothing is stored for a shared non-durable subscription
        final var nonDurable = session.createSharedConsumer(topic, SUBSCRIPTION_NAME);
        send(session, topic, 1);
        assertNotNull(nonDurable.receive(10000));
        nonDurable.close();

        // an ordinary durable subscription is stored and restored without the column
        session.createDurableSubscriber(topic, SUBSCRIPTION_NAME).close();
        send(session, topic, 2);
        restartBroker(false, false, false);
        assertFalse(onlyDurableSubscription() instanceof SharedDurableTopicSubscription);
        assertEquals(2, receiveAll(connect().createDurableSubscriber(topic, SUBSCRIPTION_NAME)));
    }

    // The conversion an administrator asks for over JMX is recorded as well.
    @Test(timeout = 120000)
    public void testAdministrativeConversionIsRecordedInTheStore() throws Exception {
        startBroker(true, false, false);

        var session = connect();
        final var topic = session.createTopic(TOPIC_NAME);
        session.createDurableSubscriber(topic, SUBSCRIPTION_NAME).close();
        send(session, topic, 3);
        final var key = new SubscriptionKey(CLIENT_ID, SUBSCRIPTION_NAME);

        assertTrue(topicRegion().convertDurableSubscription(key, true));
        restartBroker(true, false, false);
        assertTrue(onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        assertTrue(topicRegion().convertDurableSubscription(key, false));
        restartBroker(true, false, false);
        assertFalse(onlyDurableSubscription() instanceof SharedDurableTopicSubscription);

        session = connect();
        assertEquals(3, receiveAll(session.createDurableSubscriber(topic, SUBSCRIPTION_NAME)));
    }

    // Whether a shared subscription belongs to a client id is recorded too,
    // so one without a client id is still refused after a restart.
    @Test(timeout = 120000)
    public void testSharedSubscriptionWithoutClientIdIsRecordedAsSuch() throws Exception {
        startBroker(true, false, false);

        final var session = connect(null);
        session.createSharedDurableConsumer(session.createTopic(TOPIC_NAME), SUBSCRIPTION_NAME).close();

        restartBroker(true, false, false);
        final var key = topicRegion().getDurableSubscriptions().keySet().iterator().next();
        final var refused = assertThrows(JMSException.class, () -> topicRegion().convertDurableSubscription(key, false));
        assertTrue(refused.getMessage(), refused.getMessage().contains("does not belong to a client identifier"));
        assertTrue(onlyDurableSubscription() instanceof SharedDurableTopicSubscription);
    }

    // Tables created by an earlier version get the column on the next start.
    @Test(timeout = 120000)
    public void testColumnIsAddedToExistingTablesOnStartup() throws Exception {
        startBroker(true, false, false);
        stopBroker();
        dropSharedColumn();
        startBroker(true, false, false);

        var session = connect();
        final var topic = session.createTopic(TOPIC_NAME);
        session.createSharedDurableConsumer(topic, SUBSCRIPTION_NAME).close();

        restartBroker(true, false, false);
        assertTrue(onlyDurableSubscription() instanceof SharedDurableTopicSubscription);
    }

    private boolean firstStart = true;

    private void startBroker(boolean createTables, boolean upgrade, boolean downgrade) throws Exception {
        final var jdbc = new JDBCPersistenceAdapter();
        jdbc.setDataSource(dataSource);
        jdbc.setAdapter(new H2JDBCAdapter());
        jdbc.setCreateTablesOnStartup(createTables);

        broker = new BrokerService();
        broker.setBrokerName(BROKER_NAME);
        broker.setUseJmx(false);
        broker.setPersistenceAdapter(jdbc);
        broker.setDeleteAllMessagesOnStartup(firstStart);
        broker.setTopicSubscriptionUpgradeEnabled(upgrade);
        broker.setTopicSubscriptionDowngradeEnabled(downgrade);
        broker.start();
        broker.waitUntilStarted();
        firstStart = false;
    }

    private void restartBroker(boolean createTables, boolean upgrade, boolean downgrade) throws Exception {
        stopBroker();
        startBroker(createTables, upgrade, downgrade);
    }

    private void stopBroker() throws Exception {
        if (connection != null) {
            try {
                connection.close();
            } catch (JMSException ignored) {
            }
            connection = null;
        }
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
            broker = null;
        }
    }

    private Session connect() throws Exception {
        return connect(CLIENT_ID);
    }

    private Session connect(String clientId) throws Exception {
        if (connection != null) {
            connection.close();
        }
        final var factory = new ActiveMQConnectionFactory("vm://" + BROKER_NAME + "?create=false");
        if (clientId != null) {
            factory.setClientID(clientId);
        }
        connection = factory.createConnection();
        connection.start();
        return connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
    }

    private void dropSharedColumn() throws Exception {
        try (var c = dataSource.getConnection(); var s = c.createStatement()) {
            s.execute("ALTER TABLE ACTIVEMQ_ACKS DROP COLUMN " + Statements.SHARED_SUBSCRIPTION_COLUMN);
        }
    }

    private TopicRegion topicRegion() {
        return (TopicRegion) ((RegionBroker) broker.getRegionBroker()).getTopicRegion();
    }

    private Collection<DurableTopicSubscription> durableSubscriptions() {
        return topicRegion().getDurableSubscriptions().values();
    }

    private DurableTopicSubscription onlyDurableSubscription() {
        assertEquals(1, durableSubscriptions().size());
        return durableSubscriptions().iterator().next();
    }

    private static void send(Session session, Topic topic, int count) throws JMSException {
        final var producer = session.createProducer(topic);
        for (int i = 0; i < count; i++) {
            producer.send(session.createTextMessage("msg-" + i));
        }
        producer.close();
    }

    private static int receiveAll(MessageConsumer consumer) throws JMSException {
        int received = 0;
        while (consumer.receive(2000) != null) {
            received++;
        }
        return received;
    }
}
