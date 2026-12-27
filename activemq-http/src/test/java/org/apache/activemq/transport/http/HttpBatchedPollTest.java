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
package org.apache.activemq.transport.http;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.ActiveMQQueue;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * End-to-end check that a client polling with {@code batchedPoll} receives every message, in order,
 * from a broker that returns several commands per HTTP GET.
 */
public class HttpBatchedPollTest {

    private static final int MESSAGE_COUNT = 500;

    private BrokerService broker;
    private String brokerUri;
    private String smallFrameBrokerUri;

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        TransportConnector connector = broker.addConnector("http://localhost:0");
        TransportConnector smallFrameConnector = broker.addConnector("http://localhost:0?wireFormat.maxFrameSize=8192");
        broker.start();
        broker.waitUntilStarted();
        brokerUri = "http://localhost:" + connector.getConnectUri().getPort();
        smallFrameBrokerUri = "http://localhost:" + smallFrameConnector.getConnectUri().getPort();
    }

    @After
    public void tearDown() throws Exception {
        if (broker != null) {
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    @Test(timeout = 60_000)
    public void batchedClientReceivesAllMessagesInOrder() throws Exception {
        assertConsumesInOrder(brokerUri + "?batchedPoll=true", Session.AUTO_ACKNOWLEDGE, false);
    }

    @Test(timeout = 60_000)
    public void batchedClientReceivesAllMessagesInOrderInTransactedSession() throws Exception {
        assertConsumesInOrder(brokerUri + "?batchedPoll=true", Session.SESSION_TRANSACTED, true);
    }

    @Test(timeout = 60_000)
    public void batchedClientReceivesAllMessagesInOrderWhenMaxFrameSizeSplitsBatches() throws Exception {
        assertConsumesInOrder(smallFrameBrokerUri + "?batchedPoll=true", Session.SESSION_TRANSACTED, true);
    }

    @Test(timeout = 60_000)
    public void legacyClientStillWorksAgainstBatchingBroker() throws Exception {
        assertConsumesInOrder(brokerUri, Session.AUTO_ACKNOWLEDGE, false);
    }

    private void assertConsumesInOrder(String clientUri, int ackMode, boolean transacted) throws Exception {
        ActiveMQQueue queue = new ActiveMQQueue("batched.poll." + ackMode + "." + transacted);
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(clientUri);
        factory.getPrefetchPolicy().setQueuePrefetch(100);

        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session producerSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = producerSession.createProducer(queue);
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                Message message = producerSession.createMessage();
                message.setIntProperty("seq", i);
                producer.send(message);
            }

            Session consumerSession = connection.createSession(transacted, ackMode);
            MessageConsumer consumer = consumerSession.createConsumer(queue);
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                Message message = consumer.receive(10_000);
                assertNotNull("message " + i + " not received", message);
                assertEquals(i, message.getIntProperty("seq"));
                if (transacted) {
                    consumerSession.commit();
                }
            }
        }
    }
}
