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

import static org.junit.Assert.assertNull;

import java.security.Principal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.EmptyBroker;
import org.apache.activemq.broker.ProducerBrokerExchange;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.DestinationInfo;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.jaas.GroupPrincipal;
import org.junit.Before;
import org.junit.Test;

public class WildcardAuthorizationBrokerTest {

    private WildcardAuthorizationBroker broker;

    @Before
    public void setUp() throws Exception {
        var wildcard = new WildcardAuthorizationEntry();
        wildcard.setType("queue");
        wildcard.setRoles("apps");
        wildcard.setMode("client"); // client connections only
        wildcard.setConsumerPatterns("order.*");
        wildcard.setProducerPatterns(""); // no wildcard producers
        wildcard.setDestinationPatterns("order.create.*"); // may create only these wildcard dests

        var composite = new CompositeAuthorizationEntry();
        composite.setType("queue");
        composite.setRoles("apps");
        composite.setMode("client"); // client connections only
        composite.setConsumerPatterns("order.>");
        composite.setProducerPatterns("order.>");
        composite.setDestinationPatterns("order.>");

        var map = new WildcardAuthorizationMap();
        var entries = new ArrayList<AbstractWildcardAuthorizationEntry>();
        entries.add(wildcard);
        entries.add(composite);
        map.setEntries(entries);

        broker = new WildcardAuthorizationBroker(new EmptyBroker(), map);
    }

    private ConnectionContext context(boolean network) {
        var context = new ConnectionContext();
        context.setNetworkConnection(network);
        context.setSecurityContext(new SecurityContext("user") {
            @Override
            public Set<Principal> getPrincipals() {
                var principals = new HashSet<Principal>();
                principals.add(new GroupPrincipal("apps"));
                return principals;
            }
        });
        return context;
    }

    private ConsumerInfo consumer(String destination) {
        var info = new ConsumerInfo();
        info.setDestination(new ActiveMQQueue(destination));
        return info;
    }

    private ProducerInfo producer(String destination) {
        var info = new ProducerInfo();
        if (destination != null) {
            info.setDestination(new ActiveMQQueue(destination));
        }
        return info;
    }

    private ProducerBrokerExchange producerExchange(ConnectionContext context) {
        var exchange = new ProducerBrokerExchange();
        exchange.setConnectionContext(context);
        return exchange;
    }

    private Message message(String destination) {
        var message = new ActiveMQMessage();
        message.setDestination(new ActiveMQQueue(destination));
        return message;
    }

    @Test
    public void testPermittedWildcardConsumerAllowed() throws Exception {
        assertNull(broker.addConsumer(context(false), consumer("order.*")));
    }

    @Test(expected = SecurityException.class)
    public void testUnlistedWildcardConsumerDenied() throws Exception {
        broker.addConsumer(context(false), consumer("order.>"));
    }

    @Test(expected = SecurityException.class)
    public void testWildcardProducerDenied() throws Exception {
        broker.addProducer(context(false), producer("order.*"));
    }

    @Test
    public void testPermittedCompositeConsumerAllowed() throws Exception {
        assertNull(broker.addConsumer(context(false), consumer("order.a,order.b")));
    }

    @Test
    public void testPermittedCompositeProducerAllowed() throws Exception {
        broker.addProducer(context(false), producer("order.a,order.b"));
    }

    @Test(expected = SecurityException.class)
    public void testCompositeWithUnlistedComponentDenied() throws Exception {
        broker.addConsumer(context(false), consumer("order.a,other.x"));
    }

    @Test
    public void testConcreteConsumerAllowed() throws Exception {
        assertNull(broker.addConsumer(context(false), consumer("order.new")));
    }

    @Test
    public void testAnonymousProducerAllowed() throws Exception {
        broker.addProducer(context(false), producer(null));
    }

    @Test(expected = SecurityException.class)
    public void testNetworkWildcardConsumerFailsClosed() throws Exception {
        // The rules are client scoped, so a network bridge has no grant and is denied.
        broker.addConsumer(context(true), consumer("order.*"));
    }

    @Test(expected = SecurityException.class)
    public void testUnauthenticatedDenied() throws Exception {
        broker.addConsumer(new ConnectionContext(), consumer("order.*"));
    }

    // An anonymous producer (null destination at addProducer) names the
    // destination per message, so the composite/wildcard destination must be re-checked on send.

    @Test(expected = SecurityException.class)
    public void testAnonymousProducerUnlistedCompositeSendDenied() throws Exception {
        broker.send(producerExchange(context(false)), message("order.a,other.x"));
    }

    @Test(expected = SecurityException.class)
    public void testAnonymousProducerWildcardSendDenied() throws Exception {
        broker.send(producerExchange(context(false)), message("order.*"));
    }

    @Test
    public void testAnonymousProducerPermittedCompositeSendAllowed() throws Exception {
        broker.send(producerExchange(context(false)), message("order.a,order.b"));
    }

    @Test
    public void testConcreteSendAllowed() throws Exception {
        broker.send(producerExchange(context(false)), message("order.x"));
    }

    @Test
    public void testBrokerContextBypasses() throws Exception {
        var context = new ConnectionContext();
        context.setSecurityContext(SecurityContext.BROKER_SECURITY_CONTEXT);
        assertNull(broker.addConsumer(context, consumer("order.>")));
    }

    // Creating composite/wildcard destinations is gated by destinationPatterns.

    private DestinationInfo destinationInfo(String destination) {
        var info = new DestinationInfo();
        info.setDestination(new ActiveMQQueue(destination));
        return info;
    }

    @Test
    public void testPermittedWildcardDestinationCreateAllowed() throws Exception {
        broker.addDestination(context(false), new ActiveMQQueue("order.create.*"), true);
    }

    @Test(expected = SecurityException.class)
    public void testUnlistedWildcardDestinationCreateDenied() throws Exception {
        broker.addDestination(context(false), new ActiveMQQueue("order.other.*"), true);
    }

    @Test
    public void testPermittedCompositeDestinationInfoAllowed() throws Exception {
        broker.addDestinationInfo(context(false), destinationInfo("order.a,order.b"));
    }

    @Test(expected = SecurityException.class)
    public void testUnlistedCompositeDestinationInfoDenied() throws Exception {
        broker.addDestinationInfo(context(false), destinationInfo("order.a,other.x"));
    }

    @Test
    public void testConcreteDestinationCreateAllowed() throws Exception {
        broker.addDestination(context(false), new ActiveMQQueue("order.create.new"), true);
    }

    @Test
    public void testBrokerContextDestinationCreateBypasses() throws Exception {
        var context = new ConnectionContext();
        context.setSecurityContext(SecurityContext.BROKER_SECURITY_CONTEXT);
        broker.addDestination(context, new ActiveMQQueue("order.other.*"), true);
    }
}
