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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Set;

import org.apache.activemq.command.ConsumerInfo;
import org.junit.Test;

public class ConsumerInfoOptionsTest {

    @Test
    public void testOptionsAreSetAndRemoved() {
        var info = new ConsumerInfo();
        var options = new HashMap<String, Object>();
        options.put("prefetchSize", "5");
        options.put("exclusive", "true");
        options.put("subscriptionName", "sub");

        assertTrue(ConsumerInfoOptions.setProperties(info, options));

        assertEquals(5, info.getPrefetchSize());
        assertTrue(info.isExclusive());
        assertEquals("sub", info.getSubscriptionName());
        assertTrue("Options that were set leave the map", options.isEmpty());
    }

    @Test
    public void testSharedSubscriptionOptionsAreNotSet() {
        var info = new ConsumerInfo();
        var options = new HashMap<String, Object>();
        options.put("shared", "true");
        options.put("durable", "true");
        options.put("userSpecifiedClientId", "true");
        options.put("subscriptionName", "sub");

        assertTrue(ConsumerInfoOptions.setProperties(info, options));

        assertFalse(info.isShared());
        assertFalse(info.isUserSpecifiedClientId());
        assertEquals("sub", info.getSubscriptionName());
        assertEquals("Left in the map like an unknown option",
                Set.of("shared", "durable", "userSpecifiedClientId"), options.keySet());
    }

    @Test
    public void testSharedSubscriptionOptionsCannotBeCleared() {
        var info = new ConsumerInfo();
        info.setSubscriptionName("sub");
        info.setShared(true);
        info.setDurable(true);
        info.setUserSpecifiedClientId(true);

        var options = new HashMap<String, Object>();
        options.put("shared", "false");
        options.put("durable", "false");
        options.put("userSpecifiedClientId", "false");

        assertFalse(ConsumerInfoOptions.setProperties(info, options));

        assertTrue(info.isShared());
        assertTrue(info.isDurable());
        assertTrue(info.isUserSpecifiedClientId());
        assertEquals(3, options.size());
    }

    @Test
    public void testCapitalizedNameIsNotSetEither() {
        // the setter lookup upper-cases the first letter, so Shared would find setShared
        var info = new ConsumerInfo();
        var options = new HashMap<String, Object>();
        options.put("Shared", "true");

        assertFalse(ConsumerInfoOptions.setProperties(info, options));

        assertFalse(info.isShared());
        assertEquals(Set.of("Shared"), options.keySet());
    }

    @Test
    public void testPrefixedOptions() {
        var info = new ConsumerInfo();
        var headers = new HashMap<String, String>();
        headers.put("activemq.prefetchSize", "7");
        headers.put("activemq.shared", "true");
        headers.put("activemq.noSuchOption", "x");
        headers.put("destination", "/topic/a");

        assertTrue(ConsumerInfoOptions.setProperties(info, headers, "activemq."));

        assertEquals(7, info.getPrefetchSize());
        assertFalse(info.isShared());
        assertEquals(Set.of("activemq.shared", "activemq.noSuchOption", "destination"), headers.keySet());
    }
}
