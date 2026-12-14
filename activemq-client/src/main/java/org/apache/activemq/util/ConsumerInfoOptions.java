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

import java.util.Iterator;
import java.util.Map;
import java.util.Set;

import org.apache.activemq.command.ConsumerInfo;

/**
 * Applies options supplied by a user to a {@link ConsumerInfo}: the
 * {@code consumer.} options of a destination, and the {@code activemq.}
 * headers of a STOMP SUBSCRIBE.
 *
 * <p>The properties that make a subscription shared cannot be set this way.
 * They are set by the shared consumer methods of the API, which check that
 * the connection supports shared subscriptions. An option with one of those
 * names is treated like an option that does not exist.
 */
public final class ConsumerInfoOptions {

    private static final Set<String> NOT_SETTABLE = Set.of("shared", "durable", "userspecifiedclientid");

    private ConsumerInfoOptions() {
    }

    /**
     * Sets each option on the consumer and removes the ones that were set
     * from the map. What is left in the map could not be set.
     *
     * @return true if at least one option was set
     */
    public static boolean setProperties(ConsumerInfo info, Map<String, ?> options) {
        return setProperties(info, options, "");
    }

    /**
     * Sets the options whose name starts with the prefix on the consumer and
     * removes the ones that were set from the map.
     *
     * @return true if at least one option was set
     */
    public static boolean setProperties(ConsumerInfo info, Map<String, ?> options, String optionPrefix) {
        boolean rc = false;
        for (Iterator<String> iter = options.keySet().iterator(); iter.hasNext();) {
            String key = iter.next();
            if (!key.startsWith(optionPrefix)) {
                continue;
            }
            String name = key.substring(optionPrefix.length());
            if (isSettable(name) && IntrospectionSupport.setProperty(info, name, options.get(key))) {
                iter.remove();
                rc = true;
            }
        }
        return rc;
    }

    private static boolean isSettable(String name) {
        return !name.isEmpty() && !NOT_SETTABLE.contains(name.toLowerCase());
    }
}
