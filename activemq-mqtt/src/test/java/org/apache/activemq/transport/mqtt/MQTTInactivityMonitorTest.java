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
package org.apache.activemq.transport.mqtt;

import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportListener;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * MQTT-3.1.2-24: if no Control Packet is received within one and a half
 * times the Keep Alive period, the server must disconnect the client.
 */
@Category(ParallelTest.class)
public class MQTTInactivityMonitorTest {

    @Test
    public void testDisconnectsAfterOneAndHalfKeepAlive() throws Exception {
        Transport next = mock(Transport.class);
        // The CONNECT frame has already been counted by the transport
        // before configureInactivityMonitor() starts the read checker.
        when(next.getReceiveCounter()).thenReturn(1);
        when(next.getRemoteAddress()).thenReturn("tcp://127.0.0.1:1883");

        CountDownLatch failed = new CountDownLatch(1);
        MQTTInactivityMonitor monitor = new MQTTInactivityMonitor(next, null);
        monitor.setTransportListener(new TransportListener() {
            @Override
            public void onCommand(Object command) {
            }

            @Override
            public void onException(IOException error) {
                failed.countDown();
            }

            @Override
            public void transportInterupted() {
            }

            @Override
            public void transportResumed() {
            }
        });
        // Keep Alive 400 ms + 200 ms grace = 600 ms deadline. The old
        // checker treated CONNECT as received at its first check (400 ms)
        // and only failed the connection at 1000 ms.
        monitor.setReadKeepAliveTime(400);
        monitor.setReadGraceTime(200);
        monitor.onCommand(new Object());

        long start = System.currentTimeMillis();
        monitor.startReadChecker();
        try {
            assertTrue("connection not failed within 1.5x keep alive",
                    failed.await(850, TimeUnit.MILLISECONDS));
            long elapsed = System.currentTimeMillis() - start;
            assertTrue("failed too early: " + elapsed + " ms", elapsed >= 550);
        } finally {
            monitor.stopReadChecker();
        }
    }
}
