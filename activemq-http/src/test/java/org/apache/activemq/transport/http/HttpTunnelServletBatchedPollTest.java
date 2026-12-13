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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;

import jakarta.servlet.ServletConfig;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.apache.activemq.command.Response;
import org.apache.activemq.command.ShutdownInfo;
import org.apache.activemq.transport.TransportAcceptListener;
import org.apache.activemq.transport.xstream.XStreamWireFormat;
import org.junit.Before;
import org.junit.Test;

public class HttpTunnelServletBatchedPollTest {

    private final XStreamWireFormat wireFormat = new XStreamWireFormat();
    private BlockingQueueTransport transport;
    private HttpServletResponse response;
    private ByteArrayOutputStream body;

    @Before
    public void setUp() throws Exception {
        transport = new BlockingQueueTransport(new LinkedBlockingDeque<>());
        body = new ByteArrayOutputStream();
        response = mock(HttpServletResponse.class);
        when(response.getOutputStream()).thenReturn(new CapturingOutputStream(body));
    }

    @Test
    public void legacyPollWithoutHeaderReturnsOneCommand() throws Exception {
        enqueueResponses(1, 2, 3);

        servlet(null).doGet(request(null), response);

        assertEquals(List.of(1), correlationIds(readCommands(1)));
        assertEquals(2, transport.getQueue().size());
        verify(response, never()).setIntHeader(eq(HttpTransportSupport.COMMAND_COUNT_HEADER), anyInt());
    }

    @Test
    public void batchedPollReturnsEveryQueuedCommandInOrder() throws Exception {
        enqueueResponses(1, 2, 3, 4, 5);

        servlet(null).doGet(request("true"), response);

        assertEquals(List.of(1, 2, 3, 4, 5), correlationIds(readCommands(5)));
        assertTrue(transport.getQueue().isEmpty());
        verify(response).setIntHeader(HttpTransportSupport.COMMAND_COUNT_HEADER, 5);
    }

    @Test
    public void batchedPollStopsBeforeExceedingMaxFrameSize() throws Exception {
        enqueueResponses(1, 2, 3, 4, 5);

        servlet(2L * frameLength(1)).doGet(request("true"), response);

        assertEquals(List.of(1, 2), correlationIds(readCommands(2)));
        assertEquals(3, transport.getQueue().size());
        assertEquals(3, ((Response) transport.getQueue().peek()).getCorrelationId());
        verify(response).setIntHeader(HttpTransportSupport.COMMAND_COUNT_HEADER, 2);
    }

    @Test
    public void firstCommandIsSentEvenWhenLargerThanMaxFrameSize() throws Exception {
        enqueueResponses(1, 2);

        servlet(1L).doGet(request("true"), response);

        assertEquals(List.of(1), correlationIds(readCommands(1)));
        assertEquals(2, ((Response) transport.getQueue().peek()).getCorrelationId());
        verify(response).setIntHeader(HttpTransportSupport.COMMAND_COUNT_HEADER, 1);
    }

    @Test
    public void batchedPollStopsBeforeShutdownInfoAndLeavesItFirst() throws Exception {
        enqueueResponses(1, 2);
        transport.getQueue().add(new ShutdownInfo());
        enqueueResponses(3);

        servlet(null).doGet(request("true"), response);

        assertEquals(List.of(1, 2), correlationIds(readCommands(2)));
        assertTrue(transport.getQueue().peek() instanceof ShutdownInfo);
        verify(response).setIntHeader(HttpTransportSupport.COMMAND_COUNT_HEADER, 2);
    }

    @Test
    public void headerOtherThanTrueFallsBackToLegacySingleCommand() throws Exception {
        enqueueResponses(1, 2);

        servlet(null).doGet(request("false"), response);

        assertEquals(List.of(1), correlationIds(readCommands(1)));
        verify(response, never()).setIntHeader(eq(HttpTransportSupport.COMMAND_COUNT_HEADER), anyInt());
    }

    @Test
    public void queueWithoutDequeSupportSendsOneCommand() throws Exception {
        transport = new BlockingQueueTransport(new LinkedBlockingQueue<>());
        enqueueResponses(1, 2);

        servlet(null).doGet(request("true"), response);

        assertEquals(List.of(1), correlationIds(readCommands(1)));
        verify(response).setIntHeader(HttpTransportSupport.COMMAND_COUNT_HEADER, 1);
    }

    private int frameLength(int correlationId) throws Exception {
        Response command = new Response();
        command.setCorrelationId(correlationId);
        return wireFormat.marshal(command).getLength();
    }

    private void enqueueResponses(int... correlationIds) {
        for (int id : correlationIds) {
            Response command = new Response();
            command.setCorrelationId(id);
            transport.getQueue().add(command);
        }
    }

    private HttpTunnelServlet servlet(Long maxFrameSize) throws Exception {
        Map<String, Object> wireFormatOptions = new HashMap<>();
        if (maxFrameSize != null) {
            wireFormatOptions.put("maxFrameSize", maxFrameSize.toString());
        }
        ServletContext context = mock(ServletContext.class);
        when(context.getAttribute("acceptListener")).thenReturn(mock(TransportAcceptListener.class));
        when(context.getAttribute("transportFactory")).thenReturn(new HttpTransportFactory());
        when(context.getAttribute("transportOptions")).thenReturn(new HashMap<String, Object>());
        when(context.getAttribute("wireFormatOptions")).thenReturn(wireFormatOptions);
        when(context.getAttribute("wireFormat")).thenReturn(wireFormat);
        ServletConfig config = mock(ServletConfig.class);
        when(config.getServletContext()).thenReturn(context);

        HttpTunnelServlet servlet = new HttpTunnelServlet() {
            @Override
            protected BlockingQueueTransport getTransportChannel(HttpServletRequest request, HttpServletResponse response) {
                return transport;
            }
        };
        servlet.init(config);
        return servlet;
    }

    private HttpServletRequest request(String batchedPollHeader) {
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getHeader(HttpTransportSupport.BATCHED_POLL_HEADER)).thenReturn(batchedPollHeader);
        return request;
    }

    private List<Object> readCommands(int expected) throws Exception {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(body.toByteArray()));
        List<Object> commands = new ArrayList<>();
        for (int i = 0; i < expected; i++) {
            commands.add(wireFormat.unmarshal(in));
        }
        assertEquals("unexpected trailing bytes in response body", 0, in.available());
        return commands;
    }

    private static List<Integer> correlationIds(List<Object> commands) {
        List<Integer> ids = new ArrayList<>();
        for (Object command : commands) {
            ids.add(((Response) command).getCorrelationId());
        }
        return ids;
    }

    private static final class CapturingOutputStream extends ServletOutputStream {
        private final ByteArrayOutputStream target;

        CapturingOutputStream(ByteArrayOutputStream target) {
            this.target = target;
        }

        @Override
        public void write(int b) {
            target.write(b);
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setWriteListener(WriteListener writeListener) {
        }
    }
}
