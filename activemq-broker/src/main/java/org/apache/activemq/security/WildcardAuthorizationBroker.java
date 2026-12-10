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

import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerFilter;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.ProducerBrokerExchange;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.Subscription;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.DestinationInfo;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.security.WildcardAuthorizationMap.Operation;

/**
 * A broker filter that controls whether a producer or consumer may use a
 * composite or wildcard destination, according to a
 * {@link WildcardAuthorizationMap}. It complements the standard
 * read/write authorization, which governs which concrete destinations a subject
 * may use.
 */
public class WildcardAuthorizationBroker extends BrokerFilter {

    private final WildcardAuthorizationMap authorizationMap;

    public WildcardAuthorizationBroker(Broker next, WildcardAuthorizationMap authorizationMap) {
        super(next);
        this.authorizationMap = authorizationMap;
    }

    @Override
    public void addProducer(ConnectionContext context, ProducerInfo info) throws Exception {
        // A producer may be created without a destination (an anonymous
        // producer that names the destination per message); there is no composite or
        // wildcard destination to authorize in that case.
        if (info.getDestination() != null) {
            authorize(context, info.getDestination(), Operation.PRODUCE, context.isNetworkConnection());
        }
        super.addProducer(context, info);
    }

    @Override
    public Subscription addConsumer(ConnectionContext context, ConsumerInfo info) throws Exception {
        var network = context.isNetworkConnection() || info.isNetworkSubscription();
        authorize(context, info.getDestination(), Operation.CONSUME, network);
        return super.addConsumer(context, info);
    }

    @Override
    public void send(ProducerBrokerExchange producerExchange, Message messageSend) throws Exception {
        // An anonymous producer (one created without a destination) sets the
        // destination per message, so its composite or wildcard destination is only
        // known here, not at addProducer. Authorize it so that path cannot be
        // used to bypass the plugin. Concrete destinations are out of scope.
        var destination = messageSend.getDestination();
        if (destination != null && (destination.isComposite() || destination.isPattern())) {
            var context = producerExchange.getConnectionContext();
            authorize(context, destination, Operation.PRODUCE, context.isNetworkConnection());
        }
        super.send(producerExchange, messageSend);
    }

    @Override
    public Destination addDestination(ConnectionContext context, ActiveMQDestination destination,
                                      boolean createIfTemporary) throws Exception {
        authorizeCreate(context, destination);
        return super.addDestination(context, destination, createIfTemporary);
    }

    @Override
    public void addDestinationInfo(ConnectionContext context, DestinationInfo info) throws Exception {
        authorizeCreate(context, info.getDestination());
        super.addDestinationInfo(context, info);
    }

    private void authorizeCreate(ConnectionContext context, ActiveMQDestination destination) throws SecurityException {
        // Only composite and wildcard destinations are gated here; creating a concrete
        // destination is out of scope and governed by the normal admin ACLs.
        if (destination != null && (destination.isComposite() || destination.isPattern())) {
            authorize(context, destination, Operation.CREATE, context.isNetworkConnection());
        }
    }

    private void authorize(ConnectionContext context, ActiveMQDestination destination, Operation operation,
                           boolean network) throws SecurityException {
        var securityContext = context.getSecurityContext();
        if (securityContext == null) {
            throw new SecurityException("User is not authenticated.");
        }
        if (securityContext.isBrokerContext()) {
            return;
        }
        if (destination == null) {
            return;
        }
        if (!authorizationMap.isAuthorized(securityContext, destination, operation, network)) {
            throw new SecurityException("User " + securityContext.getUserName() + " is not authorized to "
                    + action(operation) + " a composite or wildcard destination: " + destination);
        }
    }

    private static String action(Operation operation) {
        switch (operation) {
            case PRODUCE:
                return "produce to";
            case CREATE:
                return "create";
            case CONSUME:
            default:
                return "consume from";
        }
    }
}
