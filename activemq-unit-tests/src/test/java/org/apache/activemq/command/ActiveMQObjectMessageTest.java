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
package org.apache.activemq.command;


import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.jms.JMSException;
import jakarta.jms.MessageFormatException;
import jakarta.jms.MessageNotReadableException;
import jakarta.jms.MessageNotWriteableException;

import junit.framework.TestCase;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.util.ByteSequence;
import org.apache.activemq.util.ByteSequenceData;
import org.apache.activemq.util.MarshallingSupport.ActiveMQUnmarshalEOFException;
import org.apache.commons.lang.exception.ExceptionUtils;
import org.junit.experimental.categories.Category;

/**
 * 
 */
@Category(ParallelTest.class)
public class ActiveMQObjectMessageTest extends TestCase {

    /**
     * Constructor for ActiveMQObjectMessageTest.
     *
     * @param name
     */
    public ActiveMQObjectMessageTest(String name) {
        super(name);
    }

    public static void main(String[] args) {
        junit.textui.TestRunner.run(ActiveMQObjectMessageTest.class);
    }

    /*
     * @see TestCase#setUp()
     */
    protected void setUp() throws Exception {
        super.setUp();
    }

    /*
     * @see TestCase#tearDown()
     */
    protected void tearDown() throws Exception {
        super.tearDown();
    }

    public void testBytes() throws JMSException, IOException {
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        String str = "testText";
        msg.setObject(str);
        
        msg = (ActiveMQObjectMessage) msg.copy();
        assertEquals(msg.getObject(), str);

    }

    public void testSetObject() throws JMSException {
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        String str = "testText";
        msg.setObject(str);
        assertTrue(msg.getObject() == str);
    }

    public void testClearBody() throws JMSException {
        ActiveMQObjectMessage objectMessage = new ActiveMQObjectMessage();
        try {
            objectMessage.setObject("String");
            objectMessage.clearBody();
            assertFalse(objectMessage.isReadOnlyBody());
            assertNull(objectMessage.getObject());
            objectMessage.setObject("String");
            objectMessage.getObject();
        } catch (MessageNotWriteableException mnwe) {
            fail("should be writeable");
        }
    }

    public void testReadOnlyBody() throws JMSException {
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setObject("test");
        msg.setReadOnlyBody(true);
        try {
            msg.getObject();
        } catch (MessageNotReadableException e) {
            fail("should be readable");
        }
        try {
            msg.setObject("test");
            fail("should throw exception");
        } catch (MessageNotWriteableException e) {
        }
    }

    public void testWriteOnlyBody() throws JMSException { // should always be readable
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setReadOnlyBody(false);
        try {
            msg.setObject("test");
            msg.getObject();
        } catch (MessageNotReadableException e) {
            fail("should be readable");
        }
        msg.setReadOnlyBody(true);
        try {
            msg.getObject();
            msg.setObject("test");
            fail("should throw exception");
        } catch (MessageNotReadableException e) {
            fail("should be readable");
        } catch (MessageNotWriteableException mnwe) {
        }
    }

    public void testUnCompressedUnmarshalException() throws Exception {
        testUnmarshalException(false);
    }

    public void testCompressedUnmarshalException() throws Exception {
        testUnmarshalException(true);
    }

    private void testUnmarshalException(boolean compressed) throws Exception {
        ActiveMQConnection connection = mock(ActiveMQConnection.class);
        when(connection.isUseCompression()).thenReturn(compressed);

        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setConnection(connection);
        msg.setObject("test");

        // store and marshal
        msg.storeContentAndClear();
        assertNull(msg.object);
        assertEquals(compressed, msg.isCompressed());

        // corrupt the buffer
        ByteSequenceData.writeIntBig(msg.content, 1000);

        try {
            // trigger unmarshalling the object
            msg.getObject();
            fail("Should have thrown exception");
        } catch (JMSException e) {
            // uncompressed will have an error from the JDK deserialization
            assertTrue(ExceptionUtils.getRootCause(e) instanceof IOException);

            // our validation causes BufferUnmarshalException for a compressed stream
            if (compressed) {
                // expected
                assertTrue(ExceptionUtils.getRootCause(e) instanceof ActiveMQUnmarshalEOFException);
            }
        }
    }

    public void testGetBodyReturnsSetObjectSnapshot() throws Exception {
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setTrustAllPackages(true);
        StringBuilder original = new StringBuilder("original");
        msg.setObject(original);
        original.append("-changed");

        StringBuilder body = msg.getBody(StringBuilder.class);
        assertEquals("original", body.toString());

        // changing the returned body does not affect the message
        body.append("-changed");
        assertEquals("original", msg.getBody(StringBuilder.class).toString());
    }

    public void testGetBodyWithDeferredSerialization() throws Exception {
        ActiveMQConnection connection = mock(ActiveMQConnection.class);
        when(connection.isObjectMessageSerializationDefered()).thenReturn(true);
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setConnection(connection);
        msg.setTrustAllPackages(true);
        StringBuilder original = new StringBuilder("original");
        msg.setObject(original);

        StringBuilder body = msg.getBody(StringBuilder.class);
        assertEquals("original", body.toString());
        assertNotSame(original, body);
    }

    public void testGetBodyWrongType() throws Exception {
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setObject("value");
        try {
            msg.getBody(Integer.class);
            fail("Should have thrown MessageFormatException");
        } catch (MessageFormatException expected) {
        }
    }

    public void testGetBodyDeserializationFailure() throws Exception {
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setContent(new ByteSequence(new byte[] {1, 2, 3}));
        try {
            msg.getBody(String.class);
            fail("Should have thrown MessageFormatException");
        } catch (MessageFormatException expected) {
            assertNotNull(expected.getCause());
        }
    }

    public void testGetBodyDeserializesOnce() throws Exception {
        ActiveMQObjectMessage msg = new ActiveMQObjectMessage();
        msg.setObject(new CountingSerializable("test"));
        // as on the consumer side: only the serialized content is available
        msg.storeContentAndClear();

        CountingSerializable.READ_COUNT.set(0);
        CountingSerializable body = msg.getBody(CountingSerializable.class);
        assertEquals("test", body.value);
        assertEquals(1, CountingSerializable.READ_COUNT.get());
    }

    static class CountingSerializable implements Serializable {
        private static final long serialVersionUID = 1L;
        static final AtomicInteger READ_COUNT = new AtomicInteger();

        final String value;

        CountingSerializable(String value) {
            this.value = value;
        }

        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            in.defaultReadObject();
            READ_COUNT.incrementAndGet();
        }
    }

}
