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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.security.Principal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.activemq.broker.BrokerFilter;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.ProducerBrokerExchange;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTempQueue;
import org.apache.activemq.command.ActiveMQTempTopic;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.filter.DestinationMap;
import org.apache.activemq.filter.DestinationMapEntry;
import org.apache.activemq.jaas.GroupPrincipal;
import org.junit.Before;
import org.junit.Test;

/**
 * A user can reach a destination through a composite only if the same user could send to that destination directly.
 * <p>
 * The tests combine the ACLs, callers and destinations below and compare each decision of the broker with
 * {@link Acls#canSend}, which knows only this rule and does not use a {@link DestinationMap}. A composite that follows the
 * rule has to be accepted, unless the combined ACLs of the map refuse it as a whole.
 */
public class CompositeWriteAuthorizationModelTest {

    private static final GroupPrincipal USERS = new GroupPrincipal("users");
    private static final GroupPrincipal OTHERS = new GroupPrincipal("others");
    private static final Object ANYONE;

    static {
        try {
            ANYONE = DefaultAuthorizationMap.createGroupPrincipal("*", DefaultAuthorizationMap.DEFAULT_GROUP_CLASS);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static final List<Set<Object>> ROLES = List.of(Set.of(), Set.of(USERS), Set.of(OTHERS), Set.of(ANYONE));
    /** Null: no entry for temporary destinations. */
    private static final List<Set<Object>> TEMP_ROLES =
            Arrays.asList(null, Set.of(), Set.of(USERS), Set.of(OTHERS), Set.of(ANYONE),
                    new HashSet<>(Arrays.asList(ANYONE, OTHERS)));
    /** Null: no default entry. */
    private static final List<Set<Object>> DEFAULT_ROLES = Arrays.asList(null, Set.of(USERS), Set.of(ANYONE));
    private static final List<Set<Principal>> CALLERS =
            List.of(Set.of(), Set.of(USERS), Set.of(OTHERS), Set.of(USERS, OTHERS));

    private static final List<ActiveMQDestination> CHILDREN = List.of(
            new ActiveMQQueue("A.orders"), new ActiveMQQueue("B.orders"), new ActiveMQTopic("A.orders"),
            new ActiveMQQueue("A.*"), new ActiveMQTempQueue("ID:other-1:1:1"), new ActiveMQTempTopic("ID:other-1:1:2"));

    private final List<ActiveMQDestination> destinations = new ArrayList<>(CHILDREN);
    private final List<ActiveMQDestination> reached = new ArrayList<>();
    private AuthorizationBroker broker;

    /** Who can write to queue A.&gt;, queue B.&gt;, topic A.&gt;, to temporary destinations and by the default entry. */
    private static final class Acls {
        private final Set<Object> queueA;
        private final Set<Object> queueB;
        private final Set<Object> topicA;
        private final Set<Object> temporary;
        private final Set<Object> all;

        private Acls(Set<Object> queueA, Set<Object> queueB, Set<Object> topicA, Set<Object> temporary, Set<Object> all) {
            this.queueA = queueA;
            this.queueB = queueB;
            this.topicA = topicA;
            this.temporary = temporary;
            this.all = all;
        }

        Set<Object> all() {
            return all;
        }

        @Override
        public String toString() {
            return "Acls[queueA=" + queueA + ", queueB=" + queueB + ", topicA=" + topicA
                    + ", temporary=" + temporary + ", all=" + all + "]";
        }

        boolean canSend(ActiveMQDestination destination, Set<Principal> caller) {
            if (destination.isComposite()) {
                return Arrays.stream(destination.getCompositeDestinations()).allMatch(child -> canSend(child, caller));
            }
            if (destination.isTemporary()) {
                return temporary == null || contains(temporary, caller);
            }
            Set<Object> entry = destination.isTopic() ? topicA : destination.getPhysicalName().startsWith("A.") ? queueA : queueB;
            return contains(entry, caller) || (all != null && contains(all, caller));
        }

        private static boolean contains(Set<Object> acl, Set<Principal> caller) {
            return !caller.isEmpty() && acl.stream().anyMatch(role -> role == ANYONE || caller.contains(role));
        }

        List<DestinationMapEntry> entries() {
            return List.of(entry(new ActiveMQQueue("A.>"), queueA), entry(new ActiveMQQueue("B.>"), queueB),
                    entry(new ActiveMQTopic("A.>"), topicA));
        }

        TempDestinationAuthorizationEntry temporaryEntry() {
            if (temporary == null) {
                return null;
            }
            TempDestinationAuthorizationEntry entry = new TempDestinationAuthorizationEntry();
            entry.setWriteACLs(temporary);
            return entry;
        }
    }

    private static AuthorizationEntry entry(ActiveMQDestination destination, Set<Object> writers) {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setDestination(destination);
        entry.setWriteACLs(writers);
        return entry;
    }

    private interface MapFactory {
        AuthorizationMap create(Acls acls);
    }

    @Before
    public void setUp() throws Exception {
        BrokerService brokerService = new BrokerService();
        brokerService.setPersistent(false);
        brokerService.setUseJmx(false);
        brokerService.setAdvisorySupport(false);
        broker = new AuthorizationBroker(new BrokerFilter(brokerService.getBroker()) {
            @Override
            public void addProducer(ConnectionContext context, ProducerInfo info) {
                reached.add(info.getDestination());
            }

            @Override
            public void send(ProducerBrokerExchange producerExchange, Message message) {
                reached.add(message.getDestination());
            }
        }, null);

        // Every type of composite with one or two of the children, in both orders, and some with three.
        for (byte type : new byte[] {ActiveMQDestination.QUEUE_TYPE, ActiveMQDestination.TOPIC_TYPE,
                ActiveMQDestination.TEMP_QUEUE_TYPE, ActiveMQDestination.TEMP_TOPIC_TYPE}) {
            for (ActiveMQDestination first : CHILDREN) {
                destinations.add(composite(type, first));
                for (ActiveMQDestination second : CHILDREN) {
                    destinations.add(composite(type, first, second));
                    if (type == ActiveMQDestination.QUEUE_TYPE || type == ActiveMQDestination.TEMP_QUEUE_TYPE) {
                        for (ActiveMQDestination third : List.of(CHILDREN.get(1), CHILDREN.get(4))) {
                            destinations.add(composite(type, first, second, third));
                        }
                    }
                }
            }
        }
    }

    private static ActiveMQDestination composite(byte type, ActiveMQDestination... children) {
        // The trailing comma makes a composite of a single name.
        String name = Arrays.stream(children).map(child -> child.getQualifiedName() + ",").collect(Collectors.joining());
        ActiveMQDestination composite;
        switch (type) {
            case ActiveMQDestination.QUEUE_TYPE:
                composite = new ActiveMQQueue(name);
                break;
            case ActiveMQDestination.TOPIC_TYPE:
                composite = new ActiveMQTopic(name);
                break;
            case ActiveMQDestination.TEMP_QUEUE_TYPE:
                composite = new ActiveMQTempQueue(name);
                break;
            default:
                composite = new ActiveMQTempTopic(name);
        }
        if (children.length > 1) {
            // Parsing puts the children in the order of a hash set. The combined ACLs can depend on it, so both are tested.
            composite.setCompositeDestinations(children);
        }
        assertTrue(composite.isComposite());
        return composite;
    }

    @Test
    public void defaultAuthorizationMap() throws Exception {
        assertNoCompositeReachesMoreThanADirectSend(CompositeWriteAuthorizationModelTest::defaultMap, DEFAULT_ROLES);
    }

    /** The cached LDAP map returns a copy of the ACLs of temporary destinations, which is combined in a different way. */
    @Test
    public void defaultAuthorizationMapWithCopiedTemporaryAcls() throws Exception {
        assertNoCompositeReachesMoreThanADirectSend(acls -> configure(new DefaultAuthorizationMap(acls.entries()) {
            @Override
            public Set<Object> getTempDestinationWriteACLs() {
                Set<Object> writers = super.getTempDestinationWriteACLs();
                return writers == null ? null : new HashSet<>(writers);
            }
        }, acls), DEFAULT_ROLES);
    }

    @Test
    public void simpleAuthorizationMap() throws Exception {
        assertNoCompositeReachesMoreThanADirectSend(
                acls -> simpleMap(acls, new DestinationMap()), Arrays.asList((Set<Object>) null));
    }

    /** This one combines the ACLs of a composite like {@link DefaultAuthorizationMap} and not like {@link DestinationMap}. */
    @Test
    public void simpleAuthorizationMapWithDefaultAuthorizationMapAsAcls() throws Exception {
        assertNoCompositeReachesMoreThanADirectSend(
                acls -> simpleMap(acls, new DefaultAuthorizationMap()), Arrays.asList((Set<Object>) null));
    }

    @Test
    public void customMapThatDelegatesToDefaultAuthorizationMap() throws Exception {
        assertNoCompositeReachesMoreThanADirectSend(acls -> new DelegatingAuthorizationMap(defaultMap(acls)), DEFAULT_ROLES);
    }

    @Test
    public void customMapThatDelegatesToSimpleAuthorizationMap() throws Exception {
        assertNoCompositeReachesMoreThanADirectSend(
                acls -> new DelegatingAuthorizationMap(simpleMap(acls, new DestinationMap())), Arrays.asList((Set<Object>) null));
    }

    /** The old map allows only the wildcard, the new one only the other child and a part of the wildcard. */
    @Test
    public void wildcardChildIsCheckedWithTheNewMapAfterAReplacement() throws Exception {
        ActiveMQDestination first = CHILDREN.get(1);
        ActiveMQDestination wildcard = CHILDREN.get(3);
        DefaultAuthorizationMap newMap = new DefaultAuthorizationMap(
                List.of(entry(first, Set.of(USERS)), entry(CHILDREN.get(0), Set.of(USERS))));
        DefaultAuthorizationMap oldMap = new DefaultAuthorizationMap(
                List.of(entry(first, Set.of(OTHERS)), entry(new ActiveMQQueue("A.>"), Set.of(USERS)))) {
            @Override
            public Set<Object> getWriteACLs(ActiveMQDestination destination) {
                Set<Object> writers = super.getWriteACLs(destination);
                if (destination.equals(first)) {
                    broker.setAuthorizationMap(newMap);
                }
                return writers;
            }
        };
        TempDestinationAuthorizationEntry anyone = new TempDestinationAuthorizationEntry();
        anyone.setWriteACLs(Set.of(ANYONE));
        oldMap.setTempDestinationAuthorizationEntry(anyone);
        newMap.setTempDestinationAuthorizationEntry(anyone);
        broker.setAuthorizationMap(oldMap);

        ProducerInfo info = new ProducerInfo();
        info.setDestination(composite(ActiveMQDestination.TEMP_QUEUE_TYPE, first, wildcard));
        ConnectionContext context = new ConnectionContext();
        context.setSecurityContext(securityContext(Set.of(USERS)));
        assertThrows(SecurityException.class, () -> broker.addProducer(context, info));
    }

    /** A broker with ACLs of its own: they count for a child of a composite in the same way as for a direct send. */
    @Test
    public void childrenAreCheckedWithTheAclsOfASubclass() throws Exception {
        ActiveMQDestination secret = CHILDREN.get(1);
        AuthorizationBroker subclass = new AuthorizationBroker(broker.getNext(), defaultMap(
                new Acls(Set.of(USERS, OTHERS), Set.of(USERS), Set.of(), Set.of(OTHERS), Set.of(USERS)))) {
            @Override
            protected Set<?> getWriteACLs(ActiveMQDestination destination) {
                return destination.equals(secret) ? Set.of(OTHERS) : super.getWriteACLs(destination);
            }
        };
        for (byte type : new byte[] {ActiveMQDestination.QUEUE_TYPE, ActiveMQDestination.TEMP_QUEUE_TYPE}) {
            for (ActiveMQDestination destination : List.of(secret, composite(type, secret),
                    composite(type, secret, CHILDREN.get(0)), composite(type, CHILDREN.get(0), secret))) {
                ProducerInfo info = new ProducerInfo();
                info.setDestination(destination);
                ConnectionContext users = new ConnectionContext();
                users.setSecurityContext(securityContext(Set.of(USERS)));
                assertThrows(destination.toString(), SecurityException.class, () -> subclass.addProducer(users, info));
                ConnectionContext both = new ConnectionContext();
                both.setSecurityContext(securityContext(Set.of(USERS, OTHERS)));
                subclass.addProducer(both, info);
            }
        }
    }

    /** A map of a user, for example one that loads its ACLs again when a file changes. */
    static final class DelegatingAuthorizationMap implements AuthorizationMap {
        private final AuthorizationMap delegate;

        DelegatingAuthorizationMap(AuthorizationMap delegate) {
            this.delegate = delegate;
        }

        @Override
        public Set<?> getTempDestinationAdminACLs() {
            return delegate.getTempDestinationAdminACLs();
        }

        @Override
        public Set<?> getTempDestinationReadACLs() {
            return delegate.getTempDestinationReadACLs();
        }

        @Override
        public Set<?> getTempDestinationWriteACLs() {
            return delegate.getTempDestinationWriteACLs();
        }

        @Override
        public Set<?> getAdminACLs(ActiveMQDestination destination) {
            return delegate.getAdminACLs(destination);
        }

        @Override
        public Set<?> getReadACLs(ActiveMQDestination destination) {
            return delegate.getReadACLs(destination);
        }

        @Override
        public Set<?> getWriteACLs(ActiveMQDestination destination) {
            return delegate.getWriteACLs(destination);
        }
    }

    private static SecurityContext securityContext(Set<Principal> caller) {
        return new SecurityContext("caller") {
            @Override
            public Set<Principal> getPrincipals() {
                return caller;
            }
        };
    }

    private static AuthorizationMap defaultMap(Acls acls) {
        return configure(new DefaultAuthorizationMap(acls.entries()), acls);
    }

    private static AuthorizationMap configure(DefaultAuthorizationMap map, Acls acls) {
        map.setTempDestinationAuthorizationEntry(acls.temporaryEntry());
        if (acls.all() != null) {
            map.setDefaultEntry(entry(new ActiveMQQueue(">"), acls.all()));
        }
        return map;
    }

    private static AuthorizationMap simpleMap(Acls acls, DestinationMap writers) {
        for (DestinationMapEntry entry : acls.entries()) {
            for (Object role : ((AuthorizationEntry) entry).getWriteACLs()) {
                writers.put(entry.getDestination(), role);
            }
        }
        SimpleAuthorizationMap map = new SimpleAuthorizationMap(writers, writers, writers);
        map.setTempDestinationAuthorizationEntry(acls.temporaryEntry());
        return map;
    }

    private void assertNoCompositeReachesMoreThanADirectSend(MapFactory maps, List<Set<Object>> defaultRoles) throws Exception {
        int accepted = 0;
        for (Set<Object> queueA : ROLES) {
            for (int i = 0; i < ROLES.size(); i++) {
                // The topic always has another ACL than queue B, not every pair of them is needed.
                Set<Object> queueB = ROLES.get(i);
                Set<Object> topicA = ROLES.get((i + 1) % ROLES.size());
                for (Set<Object> temporary : TEMP_ROLES) {
                    for (Set<Object> all : defaultRoles) {
                        Acls acls = new Acls(queueA, queueB, topicA, temporary, all);
                        broker.setAuthorizationMap(maps.create(acls));
                        for (Set<Principal> caller : CALLERS) {
                            accepted += compareWithRule(acls, caller);
                        }
                    }
                }
            }
        }
        assertTrue("no composite was accepted at all", accepted > 0);
    }

    private int compareWithRule(Acls acls, Set<Principal> caller) throws Exception {
        int acceptedComposites = 0;
        SecurityContext securityContext = securityContext(caller);
        ConnectionContext context = new ConnectionContext();
        context.setSecurityContext(securityContext);
        ProducerBrokerExchange exchange = new ProducerBrokerExchange();
        exchange.setConnectionContext(context);

        for (ActiveMQDestination destination : destinations) {
            // a new connection for each, allowed destinations are remembered
            securityContext.getAuthorizedWriteDests().clear();
            boolean producer = addProducer(context, destination);
            securityContext.getAuthorizedWriteDests().clear();
            boolean send = send(exchange, destination);
            boolean sendAgain = send(exchange, destination);

            Set<?> combinedAcls = broker.getWriteACLs(destination);
            boolean expected = acls.canSend(destination, caller)
                    && (combinedAcls == null || securityContext.isInOneOf(combinedAcls));
            if (producer != expected || send != expected || sendAgain != expected) {
                throw new AssertionError(caller + " to " + destination.getDestinationTypeAsString() + " " + destination + " with "
                        + acls + ": producer " + producer + ", send " + send + ", again " + sendAgain + ", expected " + expected);
            }
            if (!destination.isComposite()) {
                assertEquals(destination + " for " + caller + " with " + acls, acls.canSend(destination, caller), send);
            }
            if (send && destination.isComposite()) {
                acceptedComposites++;
            }
        }
        return acceptedComposites;
    }

    private boolean addProducer(ConnectionContext context, ActiveMQDestination destination) throws Exception {
        ProducerInfo info = new ProducerInfo();
        info.setDestination(destination);
        return accepted(destination, () -> broker.addProducer(context, info));
    }

    private boolean send(ProducerBrokerExchange exchange, ActiveMQDestination destination) throws Exception {
        ActiveMQMessage message = new ActiveMQMessage();
        message.setDestination(destination);
        return accepted(destination, () -> broker.send(exchange, message));
    }

    private interface Operation {
        void run() throws Exception;
    }

    private boolean accepted(ActiveMQDestination destination, Operation operation) throws Exception {
        reached.clear();
        try {
            operation.run();
        } catch (SecurityException refused) {
            assertEquals(List.of(), reached);
            return false;
        }
        assertEquals(List.of(destination), reached);
        return true;
    }
}
