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
package org.apache.activemq.broker.region;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerFilter;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.ProducerBrokerExchange;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTempQueue;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.ActiveMQTopic;
import org.apache.activemq.command.MessageId;
import org.apache.activemq.command.ProducerId;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.SessionId;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.security.AbstractAuthenticationBroker;
import org.apache.activemq.security.AuthenticationUser;
import org.apache.activemq.security.AuthorizationBroker;
import org.apache.activemq.security.AuthorizationEntry;
import org.apache.activemq.security.AuthorizationPlugin;
import org.apache.activemq.security.DefaultAuthorizationMap;
import org.apache.activemq.security.SimpleAuthenticationPlugin;
import org.apache.activemq.state.ProducerState;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * A message goes to the destination that it names, also when its producer was registered for another one. The JMS client
 * does not send such messages, so the tests send the commands themselves.
 */
public class ProducerMessageDestinationTest {

    private static final ActiveMQDestination FIRST = new ActiveMQQueue("first");
    private static final ActiveMQDestination SECOND = new ActiveMQQueue("second");
    private static final ActiveMQDestination TOPIC = new ActiveMQTopic("first");

    private final AtomicInteger registrations = new AtomicInteger();
    private BrokerService broker;
    private ActiveMQConnection connection;
    private ProducerId producer;
    private final AtomicLong sequence = new AtomicLong();

    @Before
    public void setUp() throws Exception {
        broker = new BrokerService();
        broker.setBrokerName("producer-message-destination");
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        broker.setDestinations(new ActiveMQDestination[] {FIRST, SECOND, TOPIC});
        broker.setPlugins(new BrokerPlugin[] {CountRegistrations::new, new AuthorizationPlugin(writers("users", "users")),
                new SimpleAuthenticationPlugin(List.of(new AuthenticationUser("user", "password", "users")))});
        broker.start();
        broker.waitUntilStarted();

        connection = (ActiveMQConnection) new ActiveMQConnectionFactory(
                "vm://producer-message-destination?create=false&marshal=true").createConnection("user", "password");
        connection.setWatchTopicAdvisories(false);
        connection.start();
        SessionId session = new SessionId(connection.getConnectionInfo().getConnectionId(), 100);
        connection.syncSendPacket(new SessionInfo(session));
        producer = new ProducerId(session, 1);
        ProducerInfo info = new ProducerInfo(producer);
        info.setDestination(FIRST);
        connection.syncSendPacket(info);
    }

    /** Counts how often the broker registers the destination of a message. It does not need this for each message. */
    private class CountRegistrations extends BrokerFilter {
        CountRegistrations(Broker next) {
            super(next);
        }

        @Override
        public Destination addDestination(ConnectionContext context, ActiveMQDestination destination, boolean createIfTemporary)
                throws Exception {
            registrations.incrementAndGet();
            return super.addDestination(context, destination, createIfTemporary);
        }
    }

    @After
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
        broker.stop();
        broker.waitUntilStopped();
    }

    private static DefaultAuthorizationMap writers(String first, String second) throws Exception {
        return new DefaultAuthorizationMap(List.of(entry(FIRST, first), entry(SECOND, second), entry(TOPIC, "users")));
    }

    private static AuthorizationEntry entry(ActiveMQDestination destination, String roles) throws Exception {
        AuthorizationEntry entry = new AuthorizationEntry();
        entry.setDestination(destination);
        entry.setRead(roles);
        entry.setWrite(roles);
        entry.setAdmin(roles);
        return entry;
    }

    @Test
    public void messageGoesToTheDestinationThatItNames() throws Exception {
        for (ActiveMQDestination destination : List.of(FIRST, SECOND, TOPIC, SECOND, FIRST, TOPIC, FIRST)) {
            long before = enqueued(destination);
            long all = enqueued(FIRST) + enqueued(SECOND) + enqueued(TOPIC);
            send(destination);
            assertEquals(destination.getQualifiedName(), before + 1, enqueued(destination));
            assertEquals(all + 1, enqueued(FIRST) + enqueued(SECOND) + enqueued(TOPIC));
        }
    }

    @Test
    public void compositeInMessageGoesToEachOfItsDestinations() throws Exception {
        send(FIRST);
        send(new ActiveMQQueue("first,second,topic://first"));
        assertEquals(2, enqueued(FIRST));
        assertEquals(1, enqueued(SECOND));
        assertEquals(1, enqueued(TOPIC));
    }

    /** The producer stays open when the authorization map changes. */
    @Test
    public void messageGoesToItsDestinationAfterTheAuthorizationMapChanged() throws Exception {
        send(FIRST);
        authorization().setAuthorizationMap(writers("others", "users"));
        ((AbstractAuthenticationBroker) broker.getBroker().getAdaptor(AbstractAuthenticationBroker.class)).refresh();

        Exception refused = assertThrows(Exception.class, () -> send(FIRST));
        assertTrue(refused.getMessage(), refused.getMessage().contains("not authorized to write to: queue://first"));
        send(SECOND);
        assertEquals(1, enqueued(FIRST));
        assertEquals(1, enqueued(SECOND));
    }

    @Test
    public void destinationIsNotRegisteredAgainForTheNextMessage() throws Exception {
        for (ActiveMQDestination destination : List.of(FIRST, SECOND, TOPIC)) {
            send(destination);
            int before = registrations.get();
            for (int i = 0; i < 10; i++) {
                send(destination);
            }
            assertEquals(destination.getQualifiedName(), before, registrations.get());
        }
    }

    /** The region would put its own destination into the exchange if it looked it up. */
    @Test
    public void regionDestinationIsNotLookedUpForTheNextMessage() throws Exception {
        Destination kept = new DestinationFilter(broker.getDestination(FIRST));
        ProducerBrokerExchange exchange = fixedExchange();
        exchange.setRegionDestination(kept);
        broker.getRegionBroker().send(exchange, message(FIRST));
        assertSame(kept, exchange.getRegionDestination());
        assertEquals(1, enqueued(FIRST));
    }

    @Test
    public void messageGoesToTheNewQueueAfterItsQueueWasRemoved() throws Exception {
        send(FIRST);
        broker.removeDestination(FIRST);
        send(FIRST);
        assertEquals(1, enqueued(FIRST));
    }

    /** Another message can put the removed queue back into the exchange after the broker has checked it. */
    @Test
    public void regionDoesNotUseARemovedQueue() throws Exception {
        Destination removed = broker.getDestination(FIRST);
        broker.removeDestination(FIRST);
        broker.getDestination(FIRST);
        ProducerBrokerExchange exchange = fixedExchange();
        exchange.setRegionDestination(removed);
        ((RegionBroker) broker.getRegionBroker()).getQueueRegion().send(exchange, message(FIRST));
        assertEquals(1, enqueued(FIRST));
    }

    /** The broker creates it like for a producer without a destination if this is allowed, also after it was removed. */
    @Test
    public void temporaryQueueInMessageIsCreatedOnSend() throws Exception {
        ((RegionBroker) broker.getRegionBroker()).setAllowTempAutoCreationOnSend(true);
        ActiveMQDestination temporary = temporaryQueue(1);
        send(FIRST);
        send(temporary);
        assertEquals(1, enqueued(FIRST));
        assertEquals(1, enqueued(temporary));

        broker.removeDestination(temporary);
        send(temporary);
        assertEquals(1, enqueued(temporary));
    }

    /**
     * A transport can process messages of one connection at the same time, for example HTTP. The temporary queues are new, so
     * that the broker has to change the exchange for each of them.
     */
    @Test
    public void parallelMessagesOfOneProducerGoToTheirOwnDestinations() throws Exception {
        assertParallelMessagesGoToTheirOwnDestinations(fixedExchange(), 1_000);
    }

    /** For a producer without a destination the broker clears the exchange after each message. */
    @Test
    public void parallelMessagesOfAProducerWithoutDestinationGoToTheirOwnDestinations() throws Exception {
        ProducerBrokerExchange exchange = fixedExchange();
        exchange.setMutable(true);
        assertParallelMessagesGoToTheirOwnDestinations(exchange, 0);
    }

    /** The same as above, but always at the moment when another message has just cleared the region in the exchange. */
    @Test
    public void messageArrivesWhenAnotherMessageClearsTheExchange() throws Exception {
        ProducerBrokerExchange exchange = new ProducerBrokerExchange() {
            @Override
            public Region getRegion() {
                return null;
            }
        };
        exchange.setConnectionContext(broker.getAdminConnectionContext());
        exchange.setProducerState(new ProducerState(new ProducerInfo(producer)));
        broker.getRegionBroker().send(exchange, message(FIRST));
        assertEquals(1, enqueued(FIRST));
    }

    private void assertParallelMessagesGoToTheirOwnDestinations(ProducerBrokerExchange exchange, int temporaryQueues)
            throws Exception {
        ((RegionBroker) broker.getRegionBroker()).setAllowTempAutoCreationOnSend(true);
        ActiveMQDestination otherTopic = new ActiveMQTopic("second");
        int messages = 50_000;
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            List<Future<Void>> senders = List.of(
                    executor.submit(() -> sendAll(exchange, messages, i -> TOPIC)),
                    executor.submit(() -> sendAll(exchange, messages, i -> otherTopic)),
                    executor.submit(() -> sendAll(exchange, temporaryQueues, this::temporaryQueue)));
            for (Future<Void> sender : senders) {
                sender.get(60, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(messages, enqueued(TOPIC));
        assertEquals(messages, enqueued(otherTopic));
        for (int i = 0; i < temporaryQueues; i++) {
            assertEquals(1, enqueued(temporaryQueue(i)));
        }
    }

    private Void sendAll(ProducerBrokerExchange exchange, int count, IntFunction<ActiveMQDestination> destinations) throws Exception {
        for (int i = 0; i < count; i++) {
            broker.getRegionBroker().send(exchange, message(destinations.apply(i)));
        }
        return null;
    }

    private ActiveMQDestination temporaryQueue(int number) {
        return new ActiveMQTempQueue(connection.getConnectionInfo().getConnectionId(), number);
    }

    /** The exchange of a producer that was registered for a queue. */
    private ProducerBrokerExchange fixedExchange() throws Exception {
        ProducerBrokerExchange exchange = new ProducerBrokerExchange();
        exchange.setConnectionContext(broker.getAdminConnectionContext());
        exchange.setProducerState(new ProducerState(new ProducerInfo(producer)));
        exchange.setRegion(((RegionBroker) broker.getRegionBroker()).getQueueRegion());
        exchange.setMutable(false);
        return exchange;
    }

    private AuthorizationBroker authorization() throws Exception {
        return (AuthorizationBroker) broker.getBroker().getAdaptor(AuthorizationBroker.class);
    }

    private void send(ActiveMQDestination destination) throws Exception {
        connection.syncSendPacket(message(destination));
    }

    private ActiveMQTextMessage message(ActiveMQDestination destination) throws Exception {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setText("text");
        message.setDestination(destination);
        message.setProducerId(producer);
        message.setMessageId(new MessageId(producer, sequence.incrementAndGet()));
        return message;
    }

    private long enqueued(ActiveMQDestination destination) throws Exception {
        return broker.getDestination(destination).getDestinationStatistics().getEnqueues().getCount();
    }
}
