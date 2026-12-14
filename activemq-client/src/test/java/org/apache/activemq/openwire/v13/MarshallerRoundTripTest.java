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
package org.apache.activemq.openwire.v13;

import static org.junit.Assert.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;

import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.ConsumerId;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.RemoveSubscriptionInfo;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SubscriptionInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.junit.Before;
import org.junit.Test;

public class MarshallerRoundTripTest {

    private OpenWireFormat wireFormat;

    @Before
    public void setUp() {
        wireFormat = new OpenWireFormat();
        wireFormat.setVersion(13);
    }

    @Test
    public void testVersionThirteenLoads() {
        assertEquals(13, wireFormat.getVersion());
    }

    @Test
    public void testSharedConsumerInfoRoundTrip() throws Exception {
        ConsumerInfo original = new ConsumerInfo();
        original.setConsumerId(new ConsumerId(new SessionId(new ConnectionId("conn1"), 1), 1));
        original.setDestination(new ActiveMQTopic("test.topic"));
        original.setSubscriptionName("mySub");
        original.setShared(true);
        original.setDurable(true);
        original.setPrefetchSize(100);

        byte[] bytes = marshal(original);
        Object result = unmarshal(bytes);

        assertTrue("Should unmarshal as ConsumerInfo", result instanceof ConsumerInfo);
        ConsumerInfo restored = (ConsumerInfo) result;
        assertTrue(restored.isShared());
        assertTrue(restored.isDurable());
        assertEquals("mySub", restored.getSubscriptionName());
        assertEquals(100, restored.getPrefetchSize());
        assertEquals(new ActiveMQTopic("test.topic"), restored.getDestination());
    }

    @Test
    public void testNonSharedConsumerInfoRoundTrip() throws Exception {
        ConsumerInfo original = new ConsumerInfo();
        original.setConsumerId(new ConsumerId(new SessionId(new ConnectionId("conn1"), 1), 2));
        original.setDestination(new ActiveMQTopic("test.topic"));
        original.setShared(false);
        original.setDurable(false);

        byte[] bytes = marshal(original);
        Object result = unmarshal(bytes);

        assertTrue(result instanceof ConsumerInfo);
        ConsumerInfo restored = (ConsumerInfo) result;
        assertFalse(restored.isShared());
        assertFalse(restored.isDurable());
    }

    @Test
    public void testSharedSubscriptionInfoRoundTrip() throws Exception {
        SubscriptionInfo original = new SubscriptionInfo();
        original.setClientId("client1");
        original.setSubscriptionName("mySub");
        original.setSelector("color = 'blue'");
        original.setDestination(new ActiveMQTopic("test.topic"));
        original.setNoLocal(false);
        original.setShared(true);
        original.setUserSpecifiedClientId(true);

        byte[] bytes = marshal(original);
        Object result = unmarshal(bytes);

        assertTrue("Should unmarshal as SubscriptionInfo",
                result instanceof SubscriptionInfo);
        SubscriptionInfo restored = (SubscriptionInfo) result;
        assertTrue(restored.isShared());
        assertTrue(restored.isUserSpecifiedClientId());
        assertEquals("client1", restored.getClientId());
        assertEquals("mySub", restored.getSubscriptionName());
        assertEquals("color = 'blue'", restored.getSelector());
    }

    @Test
    public void testSharedSubscriptionInfoNullClientId() throws Exception {
        SubscriptionInfo original = new SubscriptionInfo();
        original.setSubscriptionName("sharedSub");
        original.setDestination(new ActiveMQTopic("test.topic"));
        original.setShared(true);

        byte[] bytes = marshal(original);
        Object result = unmarshal(bytes);

        assertTrue(result instanceof SubscriptionInfo);
        SubscriptionInfo restored = (SubscriptionInfo) result;
        assertNull(restored.getClientId());
        assertTrue(restored.isShared());
    }

    @Test
    public void testPlainDurableConsumerInfoStaysDurable() throws Exception {
        for (boolean tight : new boolean[] {false, true}) {
            wireFormat.setTightEncodingEnabled(tight);

            ConsumerInfo original = new ConsumerInfo();
            original.setConsumerId(new ConsumerId(new SessionId(new ConnectionId("conn1"), 1), 3));
            original.setDestination(new ActiveMQTopic("test.topic"));
            original.setSubscriptionName("durableSub");
            assertTrue(original.isDurable());

            Object result = unmarshal(marshal(original));

            assertTrue(result instanceof ConsumerInfo);
            ConsumerInfo restored = (ConsumerInfo) result;
            assertFalse("tight=" + tight, restored.isShared());
            assertTrue("an ordinary durable subscriber must stay durable, tight=" + tight,
                    restored.isDurable());
            assertFalse("tight=" + tight, restored.isUserSpecifiedClientId());
            assertEquals("durableSub", restored.getSubscriptionName());
        }
    }

    @Test
    public void testPlainNonDurableConsumerInfoStaysNonDurable() throws Exception {
        for (boolean tight : new boolean[] {false, true}) {
            wireFormat.setTightEncodingEnabled(tight);

            ConsumerInfo original = new ConsumerInfo();
            original.setConsumerId(new ConsumerId(new SessionId(new ConnectionId("conn1"), 1), 4));
            original.setDestination(new ActiveMQTopic("test.topic"));

            Object result = unmarshal(marshal(original));

            assertTrue(result instanceof ConsumerInfo);
            ConsumerInfo restored = (ConsumerInfo) result;
            assertFalse("tight=" + tight, restored.isShared());
            assertFalse("tight=" + tight, restored.isDurable());
        }
    }

    @Test
    public void testSharedFieldsRoundTripInBothEncodings() throws Exception {
        for (boolean tight : new boolean[] {false, true}) {
            for (boolean durable : new boolean[] {false, true}) {
                for (boolean userSpecifiedClientId : new boolean[] {false, true}) {
                    wireFormat.setTightEncodingEnabled(tight);
                    String label = "tight=" + tight + ", durable=" + durable
                            + ", userSpecifiedClientId=" + userSpecifiedClientId;

                    ConsumerInfo original = new ConsumerInfo();
                    original.setConsumerId(new ConsumerId(new SessionId(new ConnectionId("conn1"), 1), 5));
                    original.setDestination(new ActiveMQTopic("test.topic"));
                    original.setSubscriptionName("mySub");
                    original.setClientId("client-1");
                    original.setShared(true);
                    original.setDurable(durable);
                    original.setUserSpecifiedClientId(userSpecifiedClientId);
                    original.setPrefetchSize(100);

                    Object result = unmarshal(marshal(original));

                    assertTrue(label, result instanceof ConsumerInfo);
                    ConsumerInfo restored = (ConsumerInfo) result;
                    assertTrue(label, restored.isShared());
                    assertEquals(label, durable, restored.isDurable());
                    assertEquals(label, userSpecifiedClientId, restored.isUserSpecifiedClientId());
                    assertEquals(label, "mySub", restored.getSubscriptionName());
                    assertEquals(label, "client-1", restored.getClientId());
                    assertEquals(label, 100, restored.getPrefetchSize());
                }
            }
        }
    }

    @Test
    public void testMarshallerFactoryReplacesOnlyTwoMarshallers() {
        org.apache.activemq.openwire.DataStreamMarshaller[] map =
                MarshallerFactory.createMarshallerMap(wireFormat);

        assertTrue(map[ConsumerInfo.DATA_STRUCTURE_TYPE & 0xFF]
                instanceof ConsumerInfoMarshaller);
        assertTrue(map[SubscriptionInfo.DATA_STRUCTURE_TYPE & 0xFF]
                instanceof SubscriptionInfoMarshaller);
        assertTrue(map[RemoveSubscriptionInfo.DATA_STRUCTURE_TYPE & 0xFF]
                instanceof RemoveSubscriptionInfoMarshaller);
    }

    @Test
    public void testRemoveSubscriptionInfoRoundTripInBothEncodings() throws Exception {
        for (boolean tight : new boolean[] {false, true}) {
            for (boolean clientIdGenerated : new boolean[] {false, true}) {
                wireFormat.setTightEncodingEnabled(tight);
                String label = "tight=" + tight + ", clientIdGenerated=" + clientIdGenerated;

                RemoveSubscriptionInfo original = new RemoveSubscriptionInfo();
                original.setConnectionId(new ConnectionId("conn1"));
                original.setClientId("client-1");
                original.setSubscriptionName("mySub");
                original.setClientIdGenerated(clientIdGenerated);

                Object result = unmarshal(marshal(original));

                assertTrue(label, result instanceof RemoveSubscriptionInfo);
                RemoveSubscriptionInfo restored = (RemoveSubscriptionInfo) result;
                assertEquals(label, clientIdGenerated, restored.isClientIdGenerated());
                assertEquals(label, "client-1", restored.getClientId());
                assertEquals(label, "mySub", restored.getSubscriptionName());
            }
        }
    }

    @Test
    public void testClientIdGeneratedIsNotWrittenAtV12() throws Exception {
        wireFormat.setVersion(12);

        RemoveSubscriptionInfo original = new RemoveSubscriptionInfo();
        original.setConnectionId(new ConnectionId("conn1"));
        original.setClientId("client-1");
        original.setSubscriptionName("mySub");
        original.setClientIdGenerated(true);

        Object result = unmarshal(marshal(original));

        assertTrue(result instanceof RemoveSubscriptionInfo);
        assertFalse(((RemoveSubscriptionInfo) result).isClientIdGenerated());
        assertEquals("mySub", ((RemoveSubscriptionInfo) result).getSubscriptionName());
    }

    /**
     * A v12 peer must see an ordinary {@link ConsumerInfo} with none of the
     * shared fields, so a broker left at the default store version behaves
     * exactly as it did before v13 existed.
     */
    @Test
    public void testSharedFlagsAreNotWrittenAtV12() throws Exception {
        wireFormat.setVersion(12);

        ConsumerInfo original = new ConsumerInfo();
        original.setConsumerId(new ConsumerId(new SessionId(new ConnectionId("conn1"), 1), 4));
        original.setDestination(new ActiveMQTopic("test.topic"));
        original.setSubscriptionName("mySub");
        original.setShared(true);
        original.setDurable(true);

        Object result = unmarshal(marshal(original));

        assertTrue(result instanceof ConsumerInfo);
        assertFalse("v12 must not carry the shared flag", ((ConsumerInfo) result).isShared());
        assertFalse("v12 must not carry the user specified client id flag",
                ((ConsumerInfo) result).isUserSpecifiedClientId());
        assertEquals("mySub", ((ConsumerInfo) result).getSubscriptionName());
    }

    @Test
    public void testSharedSubscriptionFlagIsNotWrittenAtV12() throws Exception {
        wireFormat.setVersion(12);

        SubscriptionInfo original = new SubscriptionInfo("client1", "mySub");
        original.setDestination(new ActiveMQTopic("test.topic"));
        original.setShared(true);
        original.setUserSpecifiedClientId(true);

        Object result = unmarshal(marshal(original));

        assertTrue(result instanceof SubscriptionInfo);
        assertFalse("v12 must not carry the shared flag", ((SubscriptionInfo) result).isShared());
        assertFalse("v12 must not carry the user specified client id flag",
                ((SubscriptionInfo) result).isUserSpecifiedClientId());
        assertEquals("mySub", ((SubscriptionInfo) result).getSubscriptionName());
    }

    private byte[] marshal(Object obj) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        wireFormat.marshal(obj, out);
        out.flush();
        return baos.toByteArray();
    }

    private Object unmarshal(byte[] bytes) throws Exception {
        ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
        DataInputStream in = new DataInputStream(bais);
        return wireFormat.unmarshal(in);
    }
}
