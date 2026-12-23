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
package org.apache.activemq;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.command.MessageDispatch;
import org.junit.Test;

public class FifoMessageDispatchChannelTest {

    @Test
    public void testNullEntriesKeepFifoOrder() throws Exception {
        var channel = new FifoMessageDispatchChannel();
        var first = new MessageDispatch();
        var last = new MessageDispatch();
        channel.start();
        channel.enqueue(first);
        channel.enqueue(null);
        channel.enqueue(last);
        channel.enqueueFirst(null);

        assertNull(channel.peek());
        assertNull(channel.dequeueNoWait());
        assertSame(first, channel.peek());
        assertSame(first, channel.dequeue(0));
        assertNull(channel.dequeue(0));
        assertSame(last, channel.dequeueNoWait());
        assertTrue(channel.isEmpty());
    }

    @Test
    public void testRemoveAllAfterClosePreservesNullEntries() {
        var channel = new FifoMessageDispatchChannel();
        var first = new MessageDispatch();
        var last = new MessageDispatch();
        channel.start();
        channel.enqueue(null);
        channel.enqueue(last);
        channel.enqueueFirst(first);
        channel.close();

        assertNull(channel.peek());
        assertNull(channel.dequeueNoWait());
        assertEquals(Arrays.asList(first, null, last), channel.removeAll());
        assertTrue(channel.isEmpty());
    }

    @Test
    public void testNullEnqueueWakesBlockedReceiver() throws Exception {
        var channel = new FifoMessageDispatchChannel();
        var entered = new CountDownLatch(1);
        var receive = new FutureTask<>(() -> {
            synchronized (channel.getMutex()) {
                entered.countDown();
                return channel.dequeue(-1);
            }
        });
        channel.start();
        new Thread(receive, "FIFO dispatch receiver").start();
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            channel.enqueue(null);
            assertNull(receive.get(5, TimeUnit.SECONDS));
            assertTrue(channel.isEmpty());
        } finally {
            channel.close();
        }
    }
}
