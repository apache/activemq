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
package org.apache.activemq.security;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.StringTokenizer;

import org.apache.activemq.command.ActiveMQDestination;

/**
 * Shared configuration for the {@link WildcardAuthorizationMap} rules. A rule
 * grants a set of roles the ability to use composite or wildcard destinations
 * as producers, consumers and creators, by listing the destination patterns
 * that are permitted for each side.
 *
 * The lists are allow lists: a side with an empty or absent list permits
 * nothing. Composites and wildcards are each governed only when at least one
 * rule of that kind exists, so an operator may restrict composites, or
 * wildcards, without configuring both. Concrete single destinations are never
 * governed by these rules.
 */
public abstract class AbstractWildcardAuthorizationEntry {

    /**
     * Which connections a rule applies to: ordinary client connections,
     * broker-to-broker network bridge connections, or both.
     */
    public enum Mode {
        CLIENT,
        NETWORK,
        ALL
    }

    private Set<Object> roles = new HashSet<Object>();
    private String groupClass = DefaultAuthorizationMap.DEFAULT_GROUP_CLASS;

    private Mode mode = Mode.ALL;
    // null means the rule applies to both queues and topics.
    private Byte destinationType;

    private List<String> consumerPatterns = Collections.emptyList();
    private List<String> producerPatterns = Collections.emptyList();
    private List<String> destinationPatterns = Collections.emptyList();

    /**
     * Sets the roles this rule grants, as a comma separated list. Leaving it
     * unset, or the value '*', grants every authenticated subject.
     */
    public void setRoles(String roles) throws Exception {
        this.roles = parseRoles(roles);
    }

    public String getGroupClass() {
        return groupClass;
    }

    public void setGroupClass(String groupClass) {
        this.groupClass = groupClass;
    }

    /**
     * Which connections this rule applies to: "client" (ordinary client
     * connections), "network" (broker-to-broker network bridge connections), or
     * "all" (the default, both). A rule applies to a request only when its mode
     * matches the connection kind.
     */
    public void setMode(String mode) {
        this.mode = Mode.valueOf(mode.trim().toUpperCase());
    }

    /**
     * The destination type this rule applies to: "queue", "topic", or (when
     * unset, or "any"/"both") both.
     */
    public void setType(String type) {
        var value = type == null ? "" : type.trim();
        if (value.isEmpty() || "any".equalsIgnoreCase(value) || "both".equalsIgnoreCase(value)) {
            this.destinationType = null;
        } else if ("topic".equalsIgnoreCase(value)) {
            this.destinationType = ActiveMQDestination.TOPIC_TYPE;
        } else if ("queue".equalsIgnoreCase(value)) {
            this.destinationType = ActiveMQDestination.QUEUE_TYPE;
        } else {
            throw new IllegalArgumentException("Unknown destination type: " + type);
        }
    }

    /**
     * The destination patterns consumers in these roles may use, as a comma
     * separated list. Empty or absent permits no such consumer.
     */
    public void setConsumerPatterns(String patterns) {
        this.consumerPatterns = parsePatterns(patterns);
    }

    /**
     * The destination patterns producers in these roles may use, as a comma
     * separated list. Empty or absent permits no such producer.
     */
    public void setProducerPatterns(String patterns) {
        this.producerPatterns = parsePatterns(patterns);
    }

    /**
     * The composite/wildcard destination names these roles may create (through a
     * DestinationInfo add or addDestination), as a comma separated list. Empty
     * or absent permits creating no such destination.
     */
    public void setDestinationPatterns(String patterns) {
        this.destinationPatterns = parsePatterns(patterns);
    }

    // Non-bean accessors (not getConsumer...) so XBean treats consumerPatterns,
    // producerPatterns and destinationPatterns as string attributes, not collections.
    List<String> consumerPatterns() {
        return consumerPatterns;
    }

    List<String> producerPatterns() {
        return producerPatterns;
    }

    List<String> destinationPatterns() {
        return destinationPatterns;
    }

    /**
     * @return whether this rule applies to a request on the given connection
     * kind and destination type for the given subject.
     */
    public boolean appliesTo(SecurityContext subject, boolean network, byte destinationType) {
        return modeMatches(network)
                && (this.destinationType == null || this.destinationType == destinationType)
                && (roles.isEmpty() || subject.isInOneOf(roles));
    }

    private boolean modeMatches(boolean network) {
        return mode == Mode.ALL || (network ? mode == Mode.NETWORK : mode == Mode.CLIENT);
    }

    private List<String> parsePatterns(String patterns) {
        var answer = new ArrayList<String>();
        if (patterns != null) {
            var iter = new StringTokenizer(patterns, ",");
            while (iter.hasMoreTokens()) {
                var name = iter.nextToken().trim();
                if (!name.isEmpty()) {
                    answer.add(name);
                }
            }
        }
        return answer;
    }

    protected Set<Object> parseRoles(String roleList) throws Exception {
        var answer = new HashSet<Object>();
        var iter = new StringTokenizer(roleList, ",");
        while (iter.hasMoreTokens()) {
            var name = iter.nextToken().trim();
            answer.add(DefaultAuthorizationMap.createGroupPrincipal(name, groupClass));
        }
        return answer;
    }
}
