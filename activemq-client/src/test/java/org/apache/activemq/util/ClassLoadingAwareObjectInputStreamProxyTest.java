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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamConstants;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.function.Supplier;

import jakarta.jms.JMSException;

import org.apache.activemq.command.ActiveMQObjectMessage;
import org.apache.activemq.wireformat.ObjectStreamWireFormat;
import org.junit.Test;

public class ClassLoadingAwareObjectInputStreamProxyTest {

    private static final String ANCHOR = "org.apache.activemq.command.ActiveMQMessage$PropertySetter";
    private static final String DEFAULT_PACKAGES = ClassLoadingAwareObjectInputStream.DEFAULT_SERIALIZABLE_PACKAGES;
    private static int interfaceInitializations;

    @Test
    public void testRejectsUntrustedProxyInterfaceInEitherOrder() throws Exception {
        for (String[] interfaces : anchoredInterfaces(Supplier.class.getName())) {
            try (ClassLoadingAwareObjectInputStream in = reader(proxyStream(interfaces), DEFAULT_PACKAGES)) {
                try {
                    in.readObject();
                    fail("Should reject the untrusted proxy interface");
                } catch (ClassNotFoundException expected) {
                    assertForbidden(expected, Supplier.class);
                }
            }
        }
    }

    @Test
    public void testRejectsProxyBeforeInitializingUntrustedInterface() throws Exception {
        for (String[] interfaces : anchoredInterfaces(UntrustedInterface.class.getName())) {
            try (ClassLoadingAwareObjectInputStream in = reader(proxyStream(interfaces), "org.apache.activemq.command")) {
                try {
                    in.readObject();
                    fail("Should reject the untrusted proxy interface");
                } catch (ClassNotFoundException expected) {
                    assertForbidden(expected, UntrustedInterface.class);
                }
            }
            assertEquals("Rejected interfaces must not be initialized", 0, interfaceInitializations);
        }
    }

    @Test
    public void testReadsTrustedAnchoredProxy() throws Exception {
        try (ClassLoadingAwareObjectInputStream in = reader(proxyStream(ANCHOR), DEFAULT_PACKAGES)) {
            Object result = in.readObject();
            assertTrue(Proxy.isProxyClass(result.getClass()));
            assertEquals("org.apache.activemq.command", result.getClass().getPackageName());
            assertEquals(ANCHOR, result.getClass().getInterfaces()[0].getName());
            assertNull(Proxy.getInvocationHandler(result));
        }
    }

    @Test
    public void testTrustAllPackagesAllowsProxyInterfaces() throws Exception {
        for (String[] interfaces : anchoredInterfaces(Supplier.class.getName())) {
            for (boolean trustAll : new boolean[] {false, true}) {
                try (ClassLoadingAwareObjectInputStream in = reader(proxyStream(interfaces), trustAll ? "" : "*")) {
                    in.setTrustAllPackages(trustAll);
                    Object result = in.readObject();
                    assertTrue(Proxy.isProxyClass(result.getClass()));
                    assertTrue(result instanceof Supplier);
                    assertEquals("org.apache.activemq.command", result.getClass().getPackageName());
                }
            }
        }
    }

    @Test
    public void testTrustedProxyRetainsHandlerBehavior() throws Exception {
        byte[] serialized = serializedProxy(Supplier.class.getName(), ANCHOR);
        try (ClassLoadingAwareObjectInputStream in = reader(serialized,
                DEFAULT_PACKAGES + ",java.lang.reflect,java.util.function")) {
            Supplier<?> result = (Supplier<?>) in.readObject();
            assertEquals("value", result.get());
        }
    }

    @Test
    public void testRejectsUntrustedProxyHandler() throws Exception {
        try (ClassLoadingAwareObjectInputStream in = reader(serializedProxy(ANCHOR),
                "org.apache.activemq.command,java.lang.reflect")) {
            try {
                in.readObject();
                fail("Should reject the untrusted invocation handler");
            } catch (ClassNotFoundException expected) {
                assertForbidden(expected, TestHandler.class);
            }
        }
    }

    @Test
    public void testStillChecksGeneratedProxyClass() throws Exception {
        try (ClassLoadingAwareObjectInputStream in = reader(proxyStream(Supplier.class.getName()), "java.util.function")) {
            try {
                in.readObject();
                fail("Should reject a proxy generated outside trusted packages");
            } catch (ClassNotFoundException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().startsWith("Forbidden class "));
            }
        }
    }

    @Test
    public void testObjectMessageRejectsUntrustedProxyInterface() throws Exception {
        for (String[] interfaces : anchoredInterfaces(Supplier.class.getName())) {
            ActiveMQObjectMessage message = new ActiveMQObjectMessage();
            message.setTrustedPackages(Arrays.asList(DEFAULT_PACKAGES.split(",")));
            message.setContent(new ByteSequence(proxyStream(interfaces)));
            try {
                message.getObject();
                fail("Should reject the untrusted ObjectMessage proxy interface");
            } catch (JMSException expected) {
                assertTrue(expected.getCause() instanceof ClassNotFoundException);
                assertForbidden((ClassNotFoundException) expected.getCause(), Supplier.class);
            }
        }
    }

    @Test
    public void testObjectStreamWireFormatRejectsUntrustedProxyInterface() throws Exception {
        for (String[] interfaces : anchoredInterfaces(Supplier.class.getName())) {
            try {
                new ObjectStreamWireFormat().unmarshal(new ByteSequence(proxyStream(interfaces)));
                fail("Should reject the untrusted wire-format proxy interface");
            } catch (java.io.IOException expected) {
                assertTrue(expected.getCause() instanceof ClassNotFoundException);
                assertForbidden((ClassNotFoundException) expected.getCause(), Supplier.class);
            }
        }
    }

    private static ClassLoadingAwareObjectInputStream reader(byte[] serialized, String packages) throws Exception {
        ClassLoadingAwareObjectInputStream in = new ClassLoadingAwareObjectInputStream(new ByteArrayInputStream(serialized));
        in.setTrustedPackages(Arrays.asList(packages.split(",")));
        return in;
    }

    private static String[][] anchoredInterfaces(String other) {
        return new String[][] {{ANCHOR, other}, {other, ANCHOR}};
    }

    private static void assertForbidden(ClassNotFoundException failure, Class<?> forbidden) {
        assertTrue(failure.getMessage(), failure.getMessage().startsWith("Forbidden " + forbidden + "!"));
    }

    private static byte[] proxyStream(String... interfaces) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(ObjectStreamConstants.STREAM_MAGIC);
            out.writeShort(ObjectStreamConstants.STREAM_VERSION);
            out.writeByte(ObjectStreamConstants.TC_OBJECT);
            out.writeByte(ObjectStreamConstants.TC_PROXYCLASSDESC);
            out.writeInt(interfaces.length);
            for (String name : interfaces) {
                out.writeUTF(name);
            }
            out.writeByte(ObjectStreamConstants.TC_ENDBLOCKDATA);
            // Omit the Proxy superclass descriptor: serialization defaults its handler to null.
            // Otherwise its package rejection would mask the missing interface checks.
            out.writeByte(ObjectStreamConstants.TC_NULL);
        }
        return bytes.toByteArray();
    }

    private static byte[] serializedProxy(String... interfaces) throws Exception {
        ClassLoader loader = ClassLoadingAwareObjectInputStreamProxyTest.class.getClassLoader();
        Class<?>[] types = new Class<?>[interfaces.length];
        for (int i = 0; i < interfaces.length; i++) {
            types[i] = Class.forName(interfaces[i], false, loader);
        }
        Object proxy = Proxy.newProxyInstance(loader, types, new TestHandler());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(proxy);
        }
        return bytes.toByteArray();
    }

    public static class TestHandler implements InvocationHandler, Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            return "value";
        }
    }

    public interface UntrustedInterface {
        Object INITIALIZED = recordInitialization();

        default void run() {
        }
    }

    private static Object recordInitialization() {
        interfaceInitializations++;
        return new Object();
    }
}
