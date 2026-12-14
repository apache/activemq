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

import static org.junit.Assert.*;

import org.junit.Test;

public class ConsumerInfoSharedFlagsTest {

    @Test
    public void testDefaultsToNonSharedNonDurable() {
        ConsumerInfo info = new ConsumerInfo();
        assertFalse(info.isShared());
        assertFalse(info.isDurable());
    }

    @Test
    public void testSharedFlag() {
        ConsumerInfo info = new ConsumerInfo();
        info.setShared(true);
        assertTrue(info.isShared());
    }

    @Test
    public void testDurableFlagAloneDoesNotMakeAnUnsharedConsumerDurable() {
        ConsumerInfo info = new ConsumerInfo();
        info.setDurable(true);
        assertFalse(info.isDurable());
    }

    @Test
    public void testSharedConsumerIsDurableOnlyWhenFlagged() {
        // a shared non-durable subscription has a name too, so for a shared
        // consumer only the flag decides
        ConsumerInfo info = new ConsumerInfo();
        info.setShared(true);
        info.setSubscriptionName("mySub");
        assertFalse(info.isDurable());

        info.setDurable(true);
        assertTrue(info.isDurable());
    }

    @Test
    public void testNonSharedWithSubscriptionNameIsDurable() {
        // an ordinary durable subscriber is durable because it has a name
        ConsumerInfo info = new ConsumerInfo();
        assertFalse(info.isDurable());

        info.setSubscriptionName("mySub");
        assertTrue(info.isDurable());
    }

    @Test
    public void testCopyPreservesSharedFields() {
        ConsumerInfo original = new ConsumerInfo();
        original.setShared(true);
        original.setDurable(true);
        original.setSubscriptionName("mySub");

        ConsumerInfo copy = original.copy();
        assertTrue(copy.isShared());
        assertTrue(copy.isDurable());
        assertEquals("mySub", copy.getSubscriptionName());
    }
}
