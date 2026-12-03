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
package org.apache.activemq.ra;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.jms.MessageListener;
import jakarta.jms.Queue;
import jakarta.resource.spi.BootstrapContext;
import jakarta.resource.spi.endpoint.MessageEndpoint;
import jakarta.resource.spi.endpoint.MessageEndpointFactory;
import jakarta.resource.spi.work.Work;
import jakarta.resource.spi.work.WorkManager;

import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.command.ActiveMQMessage;
import org.apache.activemq.command.MessageDispatch;
import org.apache.activemq.util.Wait;
import org.junit.Test;

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

public class ServerSessionHandoffTest {
    @Test(timeout = 10000)
    public void dispatchDuringEmptyCheckIsDeliveredWithoutAnotherDispatch() throws Exception {
        BlockingQueue<Work> work = new LinkedBlockingQueue<>();
        WorkManager workManager = mock(WorkManager.class);
        doAnswer(call -> work.add(call.getArgument(0))).when(workManager)
                .scheduleWork(any(), anyLong(), isNull(), any());
        BootstrapContext bootstrap = mock(BootstrapContext.class);
        when(bootstrap.getWorkManager()).thenReturn(workManager);
        MessageResourceAdapter adapter = mock(MessageResourceAdapter.class);
        when(adapter.getBootstrapContext()).thenReturn(bootstrap);

        CountDownLatch delivered = new CountDownLatch(1);
        MessageEndpoint endpoint = mock(MessageEndpoint.class, withSettings().extraInterfaces(MessageListener.class));
        ActiveMQMessage message = new ActiveMQMessage();
        doAnswer(call -> {
            delivered.countDown();
            return null;
        }).when((MessageListener) endpoint).onMessage(message);
        MessageEndpointFactory endpointFactory = mock(MessageEndpointFactory.class);
        when(endpointFactory.createEndpoint(any())).thenReturn(endpoint);
        ActiveMQActivationSpec spec = new ActiveMQActivationSpec();
        spec.setDestinationType(Queue.class.getName());
        spec.setDestination("HANDOFF");
        ActiveMQEndpointWorker endpointWorker = new ActiveMQEndpointWorker(adapter,
                new ActiveMQEndpointActivationKey(endpointFactory, spec));

        ActiveMQSession session = mock(ActiveMQSession.class);
        when(session.isRunning()).thenReturn(true);
        ActiveMQConnection connection = mock(ActiveMQConnection.class);
        when(connection.createSession(anyBoolean(), anyInt())).thenReturn(session);
        endpointWorker.setConnection(connection);
        ServerSessionPoolImpl pool = new ServerSessionPoolImpl(endpointWorker, 1);
        // Returning an already idle session must not insert a second pool entry.
        ServerSessionImpl returned = (ServerSessionImpl) pool.getServerSession();
        pool.returnToPool(returned);
        pool.returnToPool(returned);
        assertSame(returned, pool.getServerSession());
        ServerSessionImpl serverSession = returned;

        MessageDispatch dispatch = new MessageDispatch();
        dispatch.setMessage(message);
        BlockingQueue<MessageDispatch> pending = new LinkedBlockingQueue<>();
        doAnswer(call -> pending.add(call.getArgument(0))).when(session).dispatch(any());
        doAnswer(call -> {
            MessageDispatch next = pending.poll();
            if (next != null) {
                ((MessageListener) endpoint).onMessage((ActiveMQMessage) next.getMessage());
            }
            return null;
        }).when(session).run();

        AtomicBoolean firstCheck = new AtomicBoolean(true);
        CountDownLatch readEmpty = new CountDownLatch(1);
        CountDownLatch finishCheck = new CountDownLatch(1);
        when(session.hasUncomsumedMessages()).thenAnswer(call -> {
            boolean hasMessages = !pending.isEmpty();
            if (firstCheck.getAndSet(false)) {
                readEmpty.countDown();
                assertTrue("empty check not released", finishCheck.await(3, TimeUnit.SECONDS));
            }
            return hasMessages;
        });

        // The dispatcher has already borrowed this active session when the worker checks its queue.
        serverSession.start();
        // A caller cannot return a session that still has a worker reserved.
        pool.returnToPool(serverSession);
        ServerSessionImpl borrowed = (ServerSessionImpl) pool.getServerSession();
        assertSame(serverSession, borrowed);
        FutureTask<Void> worker = new FutureTask<>(work.remove(), null);
        Thread workerThread = new Thread(worker, "session-worker");
        workerThread.start();
        FutureTask<Void> dispatcher = new FutureTask<>(() -> {
            session.dispatch(dispatch);
            borrowed.start();
            return null;
        });
        Thread dispatchThread = new Thread(dispatcher, "session-dispatcher");
        try {
            assertTrue("worker did not check its queue", readEmpty.await(3, TimeUnit.SECONDS));
            dispatchThread.start();
            assertTrue("dispatcher did not reach start", Wait.waitFor(() ->
                    dispatcher.isDone() || dispatchThread.getState() == Thread.State.WAITING, 3000, 1));
        } finally {
            finishCheck.countDown();
        }
        worker.get(3, TimeUnit.SECONDS);
        dispatcher.get(3, TimeUnit.SECONDS);
        Work next;
        while ((next = work.poll()) != null) {
            next.run();
        }
        assertTrue("message was stranded at the handoff", delivered.await(0, TimeUnit.SECONDS));
        pool.close();
    }
}
