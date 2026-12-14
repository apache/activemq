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

public class SubscriptionInfoSharedFlagTest {

    @Test
    public void testDefaultsToNonShared() {
        SubscriptionInfo info = new SubscriptionInfo();
        assertFalse(info.isShared());
    }

    @Test
    public void testSharedFlag() {
        SubscriptionInfo info = new SubscriptionInfo();
        info.setShared(true);
        assertTrue(info.isShared());
    }

    @Test
    public void testEqualsIgnoresSharedFlag() {
        SubscriptionInfo shared = new SubscriptionInfo("client1", "mySub");
        shared.setShared(true);
        SubscriptionInfo plain = new SubscriptionInfo("client1", "mySub");

        assertTrue(plain.equals(shared));
        assertTrue(shared.equals(plain));
    }
}
