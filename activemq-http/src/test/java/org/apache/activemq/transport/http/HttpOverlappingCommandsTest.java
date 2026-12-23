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
package org.apache.activemq.transport.http;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerRestartTestSupport;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.ConnectionContext;
import org.apache.activemq.broker.ProducerBrokerExchange;
import org.apache.activemq.broker.StubConnection;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.DestinationFilter;
import org.apache.activemq.broker.region.DestinationInterceptor;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.KeepAliveInfo;
import org.apache.activemq.command.LocalTransactionId;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.command.ShutdownInfo;
import org.apache.activemq.transport.ResponseCorrelator;
import org.apache.activemq.transport.xstream.XStreamWireFormat;
import org.apache.activemq.usage.MemoryUsage;
import org.apache.activemq.util.Wait;

/**
 * A client can send a request before it has the response to the one before. The commands of one
 * connection share its context in the broker, so they run one after the other, as on the other
 * transports. The transport of the ActiveMQ client waits for each response, so the tests use it
 * without its lock.
 */
public class HttpOverlappingCommandsTest extends BrokerRestartTestSupport {

    private static final ActiveMQQueue QUEUE = new ActiveMQQueue("QUEUE");
    private static final ActiveMQQueue OTHER = new ActiveMQQueue("OTHER");

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final Map<ActiveMQDestination, Hold> holds = new ConcurrentHashMap<>();
    private TransportConnector connector;

    /** Stops a send before it gets to the queue. */
    private static final class Hold {
        private final CountDownLatch inProgress = new CountDownLatch(1);
        private final CountDownLatch goOn = new CountDownLatch(1);
    }

    /** A connection with a producer. */
    private final class Client {
        private final HttpClientTransport transport;
        private final StubConnection connection;
        private final ConnectionInfo connectionInfo = createConnectionInfo();
        private final SessionInfo sessionInfo = createSessionInfo(connectionInfo);
        private final ProducerInfo producerInfo = createProducerInfo(sessionInfo);

        private Client() throws Exception {
            transport = new HttpClientTransport(new XStreamWireFormat(), new URI(connector.getConnectUri().toString()));
            connection = new StubConnection(new ResponseCorrelator(transport));
            connection.request(connectionInfo);
            connection.request(sessionInfo);
            connection.request(producerInfo);
        }

        private Message createMessage(ActiveMQQueue queue, LocalTransactionId txid) {
            var message = HttpOverlappingCommandsTest.this.createMessage(producerInfo, queue);
            message.setPersistent(true);
            message.setTransactionId(txid);
            return message;
        }
    }

    @Override
    protected void configureBroker(BrokerService broker) throws Exception {
        super.configureBroker(broker);
        broker.setPersistent(true);
        broker.setUseJmx(false);
        connector = broker.addConnector("http://localhost:0");
        broker.setDestinationInterceptors(new DestinationInterceptor[] {new SendHook()});
    }

    @Override
    protected void tearDown() throws Exception {
        holds.values().forEach(hold -> hold.goOn.countDown());
        super.tearDown();
        executor.shutdownNow();
    }

    /** The first send ends while the second is in progress, and must not take its transaction away. */
    public void testTransactedSendDuringAnotherSend() throws Exception {
        var client = new Client();
        var txid = createLocalTransaction(client.sessionInfo);
        client.connection.request(createBeginTransaction(client.connectionInfo, txid));
        var first = hold(QUEUE);
        var second = hold(OTHER);

        var send = executor.submit(() -> client.connection.request(client.createMessage(QUEUE, null)));
        assertTrue(first.inProgress.await(10, TimeUnit.SECONDS));
        var transactedSend = executor.submit(() -> client.connection.request(client.createMessage(OTHER, txid)));
        boolean overlap = second.inProgress.await(2, TimeUnit.SECONDS);
        first.goOn.countDown();
        send.get(10, TimeUnit.SECONDS);
        second.goOn.countDown();
        transactedSend.get(10, TimeUnit.SECONDS);
        client.connection.request(createCommitTransaction1Phase(client.connectionInfo, txid));

        assertEquals("committed", 1, messages(OTHER));
        assertFalse("the second send waits for the first", overlap);
        client.connection.stop();
        restartBroker();
        assertEquals(1, messages(QUEUE));
        assertEquals(1, messages(OTHER));
    }

    public void testOtherConnectionDoesNotWait() throws Exception {
        var client = new Client();
        var other = new Client();
        var hold = hold(QUEUE);
        var send = executor.submit(() -> client.connection.request(client.createMessage(QUEUE, null)));
        assertTrue(hold.inProgress.await(10, TimeUnit.SECONDS));

        executor.submit(() -> other.connection.request(other.createMessage(OTHER, null))).get(10, TimeUnit.SECONDS);
        assertEquals(1, messages(OTHER));
        assertFalse(send.isDone());

        hold.goOn.countDown();
        send.get(10, TimeUnit.SECONDS);
        client.connection.stop();
        other.connection.stop();
    }

    /** A send that waits for space can take long, and the client has to show that it is still there. */
    public void testKeepAliveDuringASend() throws Exception {
        var client = new Client();
        var hold = hold(QUEUE);
        var send = executor.submit(() -> client.connection.request(client.createMessage(QUEUE, null)));
        assertTrue(hold.inProgress.await(10, TimeUnit.SECONDS));

        var keepAlive = new KeepAliveInfo();
        keepAlive.setResponseRequired(true);
        executor.submit(() -> {
            // Not through the ResponseCorrelator, its oneway asks for no response.
            client.transport.oneway(keepAlive);
            return null;
        }).get(10, TimeUnit.SECONDS);
        var received = client.connection.getDispatchQueue();
        assertTrue("answered", Wait.waitFor(() -> received.stream().anyMatch(KeepAliveInfo.class::isInstance), 10000, 50));
        assertFalse(send.isDone());

        hold.goOn.countDown();
        send.get(10, TimeUnit.SECONDS);
        client.connection.stop();
    }

    /** The client can end the connection while a send waits for space, with more commands behind it. */
    public void testShutdownDuringASend() throws Exception {
        var client = new Client();
        client.connection.request(client.createMessage(QUEUE, null));
        MemoryUsage memory = broker.getDestination(QUEUE).getMemoryUsage();
        memory.setLimit(1);
        try {
            var statistics = broker.getDestination(QUEUE).getDestinationStatistics();
            for (int i = 0; i < 3; i++) {
                var message = client.createMessage(QUEUE, null);
                executor.submit(() -> {
                    client.connection.send(message);
                    return null;
                });
            }
            assertTrue("waits for space", Wait.waitFor(() -> statistics.getBlockedSends().getCount() > 0, 10000, 50));
            assertEquals(1, connector.getConnections().size());

            client.transport.oneway(new ShutdownInfo());
            assertTrue("the connection ends", Wait.waitFor(() -> connector.getConnections().isEmpty(), 10000, 50));
        } finally {
            memory.setLimit(1024 * 1024);
        }
        assertEquals("nothing more was stored", 1, messages(QUEUE));
    }

    private Hold hold(ActiveMQQueue queue) {
        var hold = new Hold();
        holds.put(queue, hold);
        return hold;
    }

    private long messages(ActiveMQQueue queue) throws Exception {
        return broker.getDestination(queue).getDestinationStatistics().getMessages().getCount();
    }

    private final class SendHook implements DestinationInterceptor {
        @Override
        public Destination intercept(Destination destination) {
            return new DestinationFilter(destination) {
                @Override
                public void send(ProducerBrokerExchange context, Message message) throws Exception {
                    var hold = holds.remove(getActiveMQDestination());
                    if (hold != null) {
                        hold.inProgress.countDown();
                        hold.goOn.await(30, TimeUnit.SECONDS);
                    }
                    super.send(context, message);
                }
            };
        }

        @Override
        public void remove(Destination destination) {
        }

        @Override
        public void create(Broker broker, ConnectionContext context, ActiveMQDestination destination) {
        }
    }
}
