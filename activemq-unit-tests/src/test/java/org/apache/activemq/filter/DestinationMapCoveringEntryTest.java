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

package org.apache.activemq.filter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.test.annotations.ParallelTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/** An entry covers a pattern when it matches every destination that the pattern matches. */
@Category(ParallelTest.class)
public class DestinationMapCoveringEntryTest {

    private static final String GRANTED = "granted";

    /**
     * Compares the answer with the lookups that the broker uses to route messages, for all
     * combinations of short entries and patterns. The name c is in no entry and no pattern.
     */
    @Test
    public void testAgreesWithLookups() {
        List<String> names = names(List.of("a", "b", "c"), 4);
        List<String> patterns = names(List.of("a", "b", "*", ">"), 3);
        List<Set<String>> matches = new ArrayList<>();
        for (String pattern : patterns) {
            DestinationMap map = mapOf(pattern);
            Set<String> matched = new HashSet<>();
            for (String name : names) {
                if (!map.get(new ActiveMQQueue(name)).isEmpty()) {
                    matched.add(name);
                }
            }
            matches.add(matched);
        }

        for (int entry = 0; entry < patterns.size(); entry++) {
            DestinationMap map = mapOf(patterns.get(entry));
            for (int pattern = 0; pattern < patterns.size(); pattern++) {
                assertEquals(patterns.get(entry) + " covers " + patterns.get(pattern),
                        matches.get(entry).containsAll(matches.get(pattern)),
                        covers(map, new ActiveMQQueue(patterns.get(pattern))));
            }
        }
    }

    @Test
    public void testOneEntryHasToCoverThePattern() {
        // together these two match everything that updates.*.> matches
        DestinationMap map = mapOf("updates.*", "updates.*.*.>");

        assertTrue(covers(map, new ActiveMQQueue("updates.*")));
        assertTrue(covers(map, new ActiveMQQueue("updates.*.*.>")));
        assertFalse(covers(map, new ActiveMQQueue("updates.*.>")));
    }

    @Test
    public void testIgnoresOtherEntries() {
        DestinationMap map = mapOf("a.b");
        map.put(new ActiveMQQueue("a.>"), "other");

        assertFalse("not granted", covers(map, new ActiveMQQueue("a.*")));
        map.put(new ActiveMQQueue(">"), GRANTED);
        assertTrue(covers(map, new ActiveMQQueue("a.*")));
        assertFalse("a topic", covers(map, new ActiveMQTopic("a.*")));
    }

    private static boolean covers(DestinationMap map, ActiveMQDestination pattern) {
        return map.hasCoveringEntry(pattern, GRANTED::equals);
    }

    private static DestinationMap mapOf(String... entries) {
        DestinationMap map = new DestinationMap();
        for (String entry : entries) {
            map.put(new ActiveMQQueue(entry), GRANTED);
        }
        return map;
    }

    /** All names of up to the given number of segments. */
    private static List<String> names(List<String> segments, int maxLength) {
        List<String> all = new ArrayList<>(segments);
        List<String> longest = segments;
        for (int length = 2; length <= maxLength; length++) {
            List<String> next = new ArrayList<>();
            for (String name : longest) {
                for (String segment : segments) {
                    next.add(name + "." + segment);
                }
            }
            all.addAll(next);
            longest = next;
        }
        return all;
    }
}
