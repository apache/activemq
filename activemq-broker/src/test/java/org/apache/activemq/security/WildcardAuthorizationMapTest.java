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

import static org.apache.activemq.security.WildcardAuthorizationMap.Operation.CONSUME;
import static org.apache.activemq.security.WildcardAuthorizationMap.Operation.CREATE;
import static org.apache.activemq.security.WildcardAuthorizationMap.Operation.PRODUCE;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.security.Principal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.jaas.GroupPrincipal;
import org.junit.Test;

public class WildcardAuthorizationMapTest {

    private SecurityContext subjectInGroups(final String... groups) {
        return new SecurityContext("tester") {
            @Override
            public Set<Principal> getPrincipals() {
                var principals = new HashSet<Principal>();
                for (var group : groups) {
                    principals.add(new GroupPrincipal(group));
                }
                return principals;
            }
        };
    }

    private WildcardAuthorizationEntry wildcard(String type, String roles, String consumerPatterns,
                                                String producerPatterns) throws Exception {
        var entry = new WildcardAuthorizationEntry();
        entry.setType(type);
        entry.setRoles(roles);
        entry.setConsumerPatterns(consumerPatterns);
        entry.setProducerPatterns(producerPatterns);
        return entry;
    }

    private CompositeAuthorizationEntry composite(String type, String roles, String consumerPatterns,
                                                  String producerPatterns) throws Exception {
        var entry = new CompositeAuthorizationEntry();
        entry.setType(type);
        entry.setRoles(roles);
        entry.setConsumerPatterns(consumerPatterns);
        entry.setProducerPatterns(producerPatterns);
        return entry;
    }

    private WildcardAuthorizationMap map(AbstractWildcardAuthorizationEntry... all) {
        var map = new WildcardAuthorizationMap();
        var entries = new ArrayList<AbstractWildcardAuthorizationEntry>();
        for (var e : all) {
            entries.add(e);
        }
        map.setEntries(entries);
        return map;
    }

    private ActiveMQDestination queue(String name) {
        return new ActiveMQQueue(name);
    }

    @Test
    public void testNoRulesAllowsEverything() {
        var map = map();
        var anyone = subjectInGroups("order");

        assertTrue(map.isAuthorized(anyone, queue("order.*"), CONSUME));
        assertTrue(map.isAuthorized(anyone, queue("order.>"), PRODUCE));
        assertTrue(map.isAuthorized(anyone, queue("order.a,order.b"), CONSUME));
        assertTrue(map.isAuthorized(anyone, queue("order.new"), CONSUME));
    }

    @Test
    public void testWildcardContainment() throws Exception {
        var map = map(
                wildcard("queue", "order,admins", "order.*,order.*.*,order.*.*.dlq", ""));
        var order = subjectInGroups("order");

        // A request is permitted when contained in a listed pattern.
        assertTrue(map.isAuthorized(order, queue("order.*"), CONSUME));
        assertTrue(map.isAuthorized(order, queue("order.a.*"), CONSUME));
        assertTrue(map.isAuthorized(order, queue("order.*.b.dlq"), CONSUME));
        // Broader than every listed pattern.
        assertFalse(map.isAuthorized(order, queue("order.>"), CONSUME));
        // Deeper than any listed pattern can contain.
        assertFalse(map.isAuthorized(order, queue("order.*.*.*"), CONSUME));
        // Producers permit nothing.
        assertFalse(map.isAuthorized(order, queue("order.*"), PRODUCE));
        // A subject outside the listed roles is denied (wildcards are governed).
        assertFalse(map.isAuthorized(subjectInGroups("guests"), queue("order.*"), CONSUME));
    }

    @Test
    public void testWildcardUnrestrictedWhenNoWildcardRule() throws Exception {
        // Only a composite rule exists, so wildcards are not governed.
        var map = map(composite("queue", "order", "order.>", "order.>"));
        var order = subjectInGroups("order");

        assertTrue(map.isAuthorized(order, queue("order.>"), CONSUME));
        assertTrue(map.isAuthorized(order, queue("anything.>"), PRODUCE));
    }

    @Test
    public void testCompositeUnrestrictedWhenNoCompositeRule() throws Exception {
        // Only a wildcard rule exists, so composites are not governed.
        var map = map(wildcard("queue", "order", "order.*", "order.*"));
        var order = subjectInGroups("order");

        assertTrue(map.isAuthorized(order, queue("order.a,other.x"), CONSUME));
    }

    @Test
    public void testTypeScopesTheRule() throws Exception {
        var map = map(wildcard("topic", "order", "events.*", ""));
        var order = subjectInGroups("order");

        assertTrue(map.isAuthorized(order, new ActiveMQTopic("events.*"), CONSUME));
        // Wildcards are governed; a queue request has no matching rule, so it is denied.
        assertFalse(map.isAuthorized(order, new ActiveMQQueue("events.*"), CONSUME));
    }

    @Test
    public void testTypeOmittedAppliesToQueueAndTopic() throws Exception {
        var map = map(wildcard(null, "order", "order.*", ""));
        var order = subjectInGroups("order");

        assertTrue(map.isAuthorized(order, new ActiveMQQueue("order.*"), CONSUME));
        assertTrue(map.isAuthorized(order, new ActiveMQTopic("order.*"), CONSUME));
    }

    @Test
    public void testModeScopesTheRule() throws Exception {
        var clientRule = wildcard("queue", "order", "order.*", "");
        clientRule.setMode("client");
        var map = map(clientRule);
        var order = subjectInGroups("order");

        assertTrue(map.isAuthorized(order, queue("order.*"), CONSUME, false));
        // A network bridge is not granted by a client scoped rule, and wildcards are governed.
        assertFalse(map.isAuthorized(order, queue("order.*"), CONSUME, true));

        var networkRule = wildcard("queue", "order", "order.*", "");
        networkRule.setMode("network");
        var networkMap = map(networkRule);
        assertTrue(networkMap.isAuthorized(order, queue("order.*"), CONSUME, true));
        assertFalse(networkMap.isAuthorized(order, queue("order.*"), CONSUME, false));
    }

    @Test
    public void testModeDefaultsToAll() throws Exception {
        var map = map(wildcard("queue", "order", "order.*", ""));
        var order = subjectInGroups("order");

        assertTrue(map.isAuthorized(order, queue("order.*"), CONSUME, false));
        assertTrue(map.isAuthorized(order, queue("order.*"), CONSUME, true));
    }

    @Test
    public void testCompositeWhitelist() throws Exception {
        var map = map(composite("queue", "order", "order.>,audit.>", "order.>"));
        var order = subjectInGroups("order");

        assertTrue(map.isAuthorized(order, queue("order.a,order.b"), CONSUME));
        assertTrue(map.isAuthorized(order, queue("order.a,audit.z"), CONSUME));
        // A component outside every listed pattern denies the whole composite.
        assertFalse(map.isAuthorized(order, queue("order.a,other.x"), CONSUME));
        // Producers only listed order.>, so audit is not permitted for producers.
        assertTrue(map.isAuthorized(order, queue("order.a,order.b"), PRODUCE));
        assertFalse(map.isAuthorized(order, queue("order.a,audit.z"), PRODUCE));
    }

    @Test
    public void testWildcardRuleGovernsCompositeComponent() throws Exception {
        var order = subjectInGroups("order");

        // Composite allowed, but the wildcard component order.* is not
        // covered by the wildcard rule, so the composite is denied.
        var denied = map(
                composite("queue", "order", "order.>", ""),
                wildcard("queue", "order", "order.*.*", ""));
        assertFalse(denied.isAuthorized(order, queue("order.a,order.*"), CONSUME));

        // With a wildcard rule that covers order.*, the composite is allowed.
        var allowed = map(
                composite("queue", "order", "order.>", ""),
                wildcard("queue", "order", "order.>", ""));
        assertTrue(allowed.isAuthorized(order, queue("order.a,order.*"), CONSUME));
    }

    @Test
    public void testBareEntriesDenyAllOfTheirKind() throws Exception {
        // No roles (everyone), no type (both), no network (both), no patterns (deny).
        var map = map(new WildcardAuthorizationEntry(), new CompositeAuthorizationEntry());
        var anyone = subjectInGroups("anyone");

        assertFalse(map.isAuthorized(anyone, new ActiveMQQueue("order.*"), CONSUME, false));
        assertFalse(map.isAuthorized(anyone, new ActiveMQTopic("order.>"), PRODUCE, true));
        assertFalse(map.isAuthorized(anyone, queue("order.a,order.b"), CONSUME));
        // Concrete destinations are out of scope and still allowed.
        assertTrue(map.isAuthorized(anyone, queue("order.new"), CONSUME));
    }

    @Test
    public void testDestinationPatternsGovernDestinationCreation() throws Exception {
        var entry = wildcard("queue", "order", "order.*", "");
        entry.setDestinationPatterns("order.create.>");
        var map = map(entry);
        var order = subjectInGroups("order");

        // Create is a distinct side: only destinationPatterns permit creation.
        assertTrue(map.isAuthorized(order, queue("order.create.*"), CREATE));
        assertFalse(map.isAuthorized(order, queue("order.other.*"), CREATE));
        // Consumer side is unaffected by destinationPatterns.
        assertTrue(map.isAuthorized(order, queue("order.*"), CONSUME));
        // Creating a concrete destination is out of scope.
        assertTrue(map.isAuthorized(order, queue("order.plain"), CREATE));
    }

    @Test
    public void testSingleCatchAllEntryAllowsEverything() throws Exception {
        // One wildcard rule - any type, any connection, everyone, '>' both sides.
        // Composites are not governed (no composite rule), so this is equivalent
        // to no plugin at all.
        var map = map(wildcard(null, "*", ">", ">"));
        var anyone = subjectInGroups("anyone");

        assertTrue(map.isAuthorized(anyone, new ActiveMQQueue("order.>"), CONSUME, false));
        assertTrue(map.isAuthorized(anyone, new ActiveMQTopic("events.*"), PRODUCE, true));
        assertTrue(map.isAuthorized(anyone, queue("order.a,other.x"), CONSUME));
        assertTrue(map.isAuthorized(anyone, queue("order.new"), CONSUME));
    }

    /**
     * The narrow "allow only the ActiveMQ defaults" configuration: a handful of
     * entries that let the JMS client watchTopicAdvisories consumer and the
     * network connector demand consumer work, while denying every other
     * composite or wildcard - in particular any client advisory wildcard.
     */
    @Test
    public void testStockDefaultsAllowedWithNarrowConfig() throws Exception {
        var clientTemp = composite("topic", "*",
                "ActiveMQ.Advisory.TempQueue,ActiveMQ.Advisory.TempTopic", "");
        clientTemp.setMode("client");

        var bridgeDemand = composite("topic", "*",
                "ActiveMQ.Advisory.Consumer.>,ActiveMQ.Advisory.VirtualDestination.Consumer.>,"
                        + "ActiveMQ.Advisory.TempQueue,ActiveMQ.Advisory.TempTopic", "");
        bridgeDemand.setMode("network");

        var bridgeWildcards = wildcard("topic", "*",
                "ActiveMQ.Advisory.Consumer.>,ActiveMQ.Advisory.VirtualDestination.Consumer.>", "");
        bridgeWildcards.setMode("network");

        var map = map(clientTemp, bridgeDemand, bridgeWildcards);
        var anyone = subjectInGroups("anyone");

        // JMS client watchTopicAdvisories: composite consumer on a client connection.
        assertTrue(map.isAuthorized(anyone,
                new ActiveMQTopic("ActiveMQ.Advisory.TempQueue,ActiveMQ.Advisory.TempTopic"), CONSUME, false));

        // Network connector demand: composite of the advisory wildcards and the temp advisories.
        assertTrue(map.isAuthorized(anyone,
                new ActiveMQTopic("ActiveMQ.Advisory.Consumer.>,ActiveMQ.Advisory.VirtualDestination.Consumer.>,"
                        + "ActiveMQ.Advisory.TempQueue,ActiveMQ.Advisory.TempTopic"), CONSUME, true));

        // A client must not be able to consume arbitrary advisories by wildcard.
        assertFalse(map.isAuthorized(anyone, new ActiveMQTopic("ActiveMQ.Advisory.>"), CONSUME, false));
        assertFalse(map.isAuthorized(anyone, new ActiveMQTopic("ActiveMQ.Advisory.Connection.>"), CONSUME, false));
        // The advisory wildcards are network only, so a client bridge-style request is denied.
        assertFalse(map.isAuthorized(anyone, new ActiveMQTopic("ActiveMQ.Advisory.Consumer.>"), CONSUME, false));

        // Application composites and wildcards are denied, client or bridge.
        assertFalse(map.isAuthorized(anyone, new ActiveMQQueue("order.>"), CONSUME, false));
        assertFalse(map.isAuthorized(anyone, new ActiveMQTopic("app.>"), CONSUME, true));

        // Concrete destinations remain out of scope and pass.
        assertTrue(map.isAuthorized(anyone, new ActiveMQTopic("ActiveMQ.Advisory.TempQueue"), CONSUME, false));
        assertTrue(map.isAuthorized(anyone, new ActiveMQQueue("order.new"), CONSUME, false));
    }
}
