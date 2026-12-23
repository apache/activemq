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
package org.apache.activemq.transport.amqp.interop;

import static org.apache.activemq.transport.amqp.message.AmqpMessageSupport.AMQP_DATA;
import static org.apache.activemq.transport.amqp.message.AmqpMessageSupport.JMS_AMQP_ORIGINAL_ENCODING;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;

import org.apache.activemq.broker.region.policy.SharedDeadLetterStrategy;
import org.apache.activemq.transport.amqp.ParallelTest;
import org.apache.activemq.transport.amqp.client.AmqpClientTestSupport;
import org.apache.activemq.transport.amqp.client.AmqpConnection;
import org.apache.activemq.transport.amqp.client.AmqpMessage;
import org.apache.activemq.transport.amqp.client.AmqpReceiver;
import org.apache.activemq.transport.amqp.client.AmqpSender;
import org.apache.qpid.proton.amqp.Binary;
import org.apache.qpid.proton.amqp.messaging.AmqpValue;
import org.apache.qpid.proton.amqp.messaging.Data;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelTest.class)
public class AmqpTextDataTest extends AmqpClientTestSupport {
    private static final String TEXT = "Text\u0000å漢🙏";

    @Override
    protected String getAmqpTransformer() {
        return "jms";
    }

    @Override
    protected boolean isPersistent() {
        return true;
    }

    @Override
    protected boolean isUseOpenWireConnector() {
        return true;
    }

    @Test(timeout = 30000)
    public void testTextDataRoundTrip() throws Exception {
        sendTextData(false);
        receiveTextData();
    }

    @Test(timeout = 30000)
    public void testTextDataRoundTripAfterRestart() throws Exception {
        sendTextData(true);
        restartBroker();
        receiveTextData();
    }

    @Test(timeout = 30000)
    public void testTextDataRoundTripThroughOpenWire() throws Exception {
        sendTextData(true);

        try (Connection openwire = createJMSConnection()) {
            Session session = openwire.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(getTestName());
            openwire.start();
            TextMessage text;
            try (MessageConsumer consumer = session.createConsumer(queue)) {
                Message message = consumer.receive(5000);
                assertTrue("OpenWire should receive a TextMessage", message instanceof TextMessage);
                text = (TextMessage) message;
                assertEquals(TEXT, text.getText());
            }
            session.createProducer(queue).send(text);
        }

        receiveTextData();
    }

    @Test(timeout = 30000)
    public void testMalformedTextDoesNotConsumeLinkCredit() throws Exception {
        try (Connection openwire = createJMSConnection()) {
            Session session = openwire.createSession(false, Session.AUTO_ACKNOWLEDGE);
            MessageProducer producer = session.createProducer(session.createQueue(getTestName()));
            TextMessage malformed = session.createTextMessage("Unpaired surrogate: \uD800");
            malformed.setShortProperty(JMS_AMQP_ORIGINAL_ENCODING, AMQP_DATA);
            producer.send(malformed);
            TextMessage valid = session.createTextMessage(TEXT);
            valid.setStringProperty("textProperty", TEXT);
            producer.send(valid);

            MessageConsumer dlq = session.createConsumer(
                    session.createQueue(SharedDeadLetterStrategy.DEFAULT_DEAD_LETTER_QUEUE_NAME));
            openwire.start();
            AmqpConnection connection = createAmqpConnection();
            try {
                AmqpReceiver receiver = connection.createSession().createReceiver("queue://" + getTestName());
                receiver.flow(1);

                Message deadLetter = dlq.receive(5000);
                assertNotNull("Malformed message should go to the DLQ", deadLetter);
                assertEquals(malformed.getJMSMessageID(), deadLetter.getJMSMessageID());

                AmqpMessage received = receiver.receive(5, TimeUnit.SECONDS);
                assertNotNull("The next message should arrive without granting more credit", received);
                assertTrue(received.getWrappedMessage().getBody() instanceof AmqpValue);
                assertEquals(TEXT, ((AmqpValue) received.getWrappedMessage().getBody()).getValue());
                assertEquals(TEXT, received.getApplicationProperty("textProperty"));
                received.accept();
                assertNull(dlq.receiveNoWait());
            } finally {
                connection.close();
            }
        }
    }

    private void sendTextData(boolean durable) throws Exception {
        AmqpConnection connection = createAmqpConnection();
        try {
            AmqpSender sender = connection.createSession().createSender("queue://" + getTestName());
            AmqpMessage message = new AmqpMessage();
            message.setBytes(TEXT.getBytes(StandardCharsets.UTF_8));
            message.setDurable(durable);
            message.setApplicationProperty("textProperty", TEXT);
            message.getWrappedMessage().setContentType("text/plain; charset=utf-8");
            sender.send(message);
        } finally {
            connection.close();
        }
    }

    private void receiveTextData() throws Exception {
        AmqpConnection connection = createAmqpConnection();
        try {
            AmqpReceiver receiver = connection.createSession().createReceiver("queue://" + getTestName());
            receiver.flow(1);
            AmqpMessage message = receiver.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            assertTrue(message.getWrappedMessage().getBody() instanceof Data);
            Binary body = ((Data) message.getWrappedMessage().getBody()).getValue();
            assertArrayEquals(TEXT.getBytes(StandardCharsets.UTF_8),
                    Arrays.copyOfRange(body.getArray(), body.getArrayOffset(), body.getArrayOffset() + body.getLength()));
            assertEquals(TEXT, message.getApplicationProperty("textProperty"));
            message.accept();
        } finally {
            connection.close();
        }
    }
}
