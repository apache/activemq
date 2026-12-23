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
import java.util.List;

import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.filter.DestinationFilter;

/**
 * Policy store for {@link WildcardAuthorizationBroker}. It controls
 * whether producers and consumers may use composite and wildcard destinations,
 * through two kinds of rule:
 *
 * <ul>
 * <li>{@link CompositeAuthorizationEntry} - lists the destination patterns
 * within which a composite is permitted; matched against the broker destination
 * names the composite resolves to.</li>
 * <li>{@link WildcardAuthorizationEntry} - lists the wildcard patterns that are
 * permitted; matched against the wildcard string the producer or consumer
 * passes in. A request is permitted when it is contained in one of the listed
 * patterns, so a listed <code>order.&gt;</code> permits <code>order.*</code>;
 * to be strict, list narrow patterns.</li>
 * </ul>
 *
 * The rules are allow lists. Composites and wildcards are each governed only
 * when at least one rule of that kind is present: with no
 * {@link WildcardAuthorizationEntry} wildcards are unrestricted, and with no
 * {@link CompositeAuthorizationEntry} composites are unrestricted, so an
 * operator may restrict composites, or wildcards, without configuring both.
 * Once composites (or wildcards) are governed the plugin fails closed - a
 * composite (or wildcard) request is denied unless a rule permits it. Concrete
 * single destinations are never governed. When composites or wildcards are
 * governed, the composite and wildcard traffic that ActiveMQ and its clients
 * generate by default (temporary destination advisories, network connector
 * advisories, and so on) must be permitted explicitly.
 *
 * @org.apache.xbean.XBean element="wildcardAuthorizationMap"
 */
public class WildcardAuthorizationMap {

    public enum Operation {
        PRODUCE,
        CONSUME,
        CREATE
    }

    // Replaced wholesale by setEntries and read as a snapshot by each request,
    // so a runtime reconfiguration never exposes a partially-populated list.
    private volatile List<CompositeAuthorizationEntry> compositeEntries = Collections.emptyList();
    private volatile List<WildcardAuthorizationEntry> wildcardEntries = Collections.emptyList();

    public WildcardAuthorizationMap() {
    }

    public WildcardAuthorizationMap(List<AbstractWildcardAuthorizationEntry> entries) {
        setEntries(entries);
    }

    public void setEntries(List<AbstractWildcardAuthorizationEntry> entries) {
        var composites = new ArrayList<CompositeAuthorizationEntry>();
        var wildcards = new ArrayList<WildcardAuthorizationEntry>();
        for (var entry : entries) {
            if (entry instanceof CompositeAuthorizationEntry) {
                composites.add((CompositeAuthorizationEntry) entry);
            } else if (entry instanceof WildcardAuthorizationEntry) {
                wildcards.add((WildcardAuthorizationEntry) entry);
            }
        }
        this.compositeEntries = composites;
        this.wildcardEntries = wildcards;
    }

    /**
     * Decides whether the subject may create a producer or consumer on the
     * requested destination from an ordinary client connection.
     */
    public boolean isAuthorized(SecurityContext subject, ActiveMQDestination requested, Operation operation) {
        return isAuthorized(subject, requested, operation, false);
    }

    /**
     * Decides whether the subject may create a producer or consumer on the
     * requested destination. <code>network</code> is true when the request
     * arrives on a broker-to-broker network bridge connection.
     */
    public boolean isAuthorized(SecurityContext subject, ActiveMQDestination requested, Operation operation,
                                boolean network) {
        if (requested.isComposite()) {
            var components = requested.getCompositeDestinations();
            if (!compositePermitted(subject, components, operation, network, requested.getDestinationType())) {
                return false;
            }
            for (var component : components) {
                if (component.isPattern() && !wildcardPermitted(subject, component, operation, network)) {
                    return false;
                }
            }
            return true;
        }
        if (requested.isPattern()) {
            return wildcardPermitted(subject, requested, operation, network);
        }
        // A concrete, single destination is neither composite nor wildcard, so it is out of scope.
        return true;
    }

    protected boolean wildcardPermitted(SecurityContext subject, ActiveMQDestination requestedPattern,
                                        Operation operation, boolean network) {
        // Snapshot the volatile list so the governance check and the scan see
        // the same set of rules even if setEntries runs concurrently.
        var entries = wildcardEntries;
        // Wildcards are only governed when at least one wildcard rule exists.
        if (entries.isEmpty()) {
            return true;
        }
        var type = requestedPattern.getDestinationType();
        for (var entry : entries) {
            if (!entry.appliesTo(subject, network, type)) {
                continue;
            }
            for (var pattern : patternsFor(entry, operation)) {
                if (covers(ActiveMQDestination.createDestination(pattern, type), requestedPattern)) {
                    return true;
                }
            }
        }
        return false;
    }

    protected boolean compositePermitted(SecurityContext subject, ActiveMQDestination[] components,
                                         Operation operation, boolean network, byte destinationType) {
        // Snapshot the volatile list once for this request.
        var entries = compositeEntries;
        // Composites are only governed when at least one composite rule exists.
        if (entries.isEmpty()) {
            return true;
        }
        for (var component : components) {
            if (!componentPermitted(entries, subject, component, operation, network, destinationType)) {
                return false;
            }
        }
        return true;
    }

    private boolean componentPermitted(List<CompositeAuthorizationEntry> entries, SecurityContext subject,
                                       ActiveMQDestination component, Operation operation, boolean network,
                                       byte destinationType) {
        for (var entry : entries) {
            if (!entry.appliesTo(subject, network, destinationType)) {
                continue;
            }
            for (var pattern : patternsFor(entry, operation)) {
                if (covers(ActiveMQDestination.createDestination(pattern, destinationType), component)) {
                    return true;
                }
            }
        }
        return false;
    }

    private List<String> patternsFor(AbstractWildcardAuthorizationEntry entry, Operation operation) {
        switch (operation) {
            case PRODUCE:
                return entry.producerPatterns();
            case CREATE:
                return entry.destinationPatterns();
            case CONSUME:
            default:
                return entry.consumerPatterns();
        }
    }

    /**
     * Whether namespace contains requested; that is, every concrete destination
     * the requested pattern could match is also matched by the namespace
     * pattern.
     */
    protected static boolean covers(ActiveMQDestination namespace, ActiveMQDestination requested) {
        if (namespace.getDestinationType() != requested.getDestinationType()) {
            return false;
        }
        var np = namespace.getDestinationPaths();
        var rp = requested.getDestinationPaths();
        int i = 0;
        while (i < np.length) {
            var ne = np[i];
            if (DestinationFilter.ANY_DESCENDENT.equals(ne)) {
                return true;
            }
            if (i >= rp.length) {
                return false;
            }
            var re = rp[i];
            if (DestinationFilter.ANY_CHILD.equals(ne)) {
                if (DestinationFilter.ANY_DESCENDENT.equals(re)) {
                    return false;
                }
            } else if (!ne.equals(re)) {
                return false;
            }
            i++;
        }
        return i == rp.length;
    }
}
