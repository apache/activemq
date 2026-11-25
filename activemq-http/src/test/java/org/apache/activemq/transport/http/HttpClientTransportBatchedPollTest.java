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
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;

import org.apache.activemq.command.Response;
import org.apache.activemq.transport.TransportListener;
import org.apache.activemq.transport.xstream.XStreamWireFormat;
import org.apache.http.HttpResponse;
import org.apache.http.HttpVersion;
import org.apache.http.client.HttpClient;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.message.BasicHttpResponse;
import org.junit.Before;
import org.junit.Test;

public class HttpClientTransportBatchedPollTest {

    private final XStreamWireFormat wireFormat = new XStreamWireFormat();
    private final List<Object> received = new ArrayList<>();
    private final List<HttpUriRequest> requests = new ArrayList<>();
    private HttpClient httpClient;
    private HttpClientTransport transport;

    @Before
    public void setUp() {
        httpClient = mock(HttpClient.class);
        transport = new HttpClientTransport(wireFormat, URI.create("http://localhost:61618"));
        transport.setReceiveHttpClient(httpClient);
        transport.setTransportListener(new TransportListener() {
            @Override
            public void onCommand(Object command) {
                received.add(command);
            }

            @Override
            public void onException(IOException error) {
            }

            @Override
            public void transportInterupted() {
            }

            @Override
            public void transportResumed() {
            }
        });
    }

    @Test
    public void consumesEveryCommandOfABatchedResponseInOrder() throws Exception {
        transport.setMaxCommandsPerPoll(50);
        respondOnceWith(ok(3, 1, 2, 3));

        transport.run();

        assertEquals(List.of(1, 2, 3), correlationIds());
        assertEquals("50", requests.get(0).getFirstHeader(HttpTransportSupport.MAX_COMMANDS_HEADER).getValue());
        assertEquals(3, transport.getReceiveCounter());
    }

    @Test
    public void responseWithoutCountHeaderIsASingleCommandForOlderBrokers() throws Exception {
        transport.setMaxCommandsPerPoll(50);
        respondOnceWith(ok(null, 1));

        transport.run();

        assertEquals(List.of(1), correlationIds());
    }

    @Test
    public void defaultClientDoesNotRequestBatching() throws Exception {
        respondOnceWith(ok(null, 1));

        transport.run();

        assertNull(requests.get(0).getFirstHeader(HttpTransportSupport.MAX_COMMANDS_HEADER));
        assertEquals(List.of(1), correlationIds());
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsNonPositiveMaxCommandsPerPoll() {
        transport.setMaxCommandsPerPoll(0);
    }

    private void respondOnceWith(HttpResponse response) throws IOException {
        when(httpClient.execute(any(HttpUriRequest.class))).thenAnswer(invocation -> {
            requests.add(invocation.getArgument(0));
            if (requests.size() == 1) {
                return response;
            }
            // ends the receive loop after the first poll
            throw new IOException("done");
        });
    }

    private HttpResponse ok(Integer countHeader, int... correlationIds) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        for (int id : correlationIds) {
            Response command = new Response();
            command.setCorrelationId(id);
            wireFormat.marshal(command, out);
        }
        BasicHttpResponse response = new BasicHttpResponse(HttpVersion.HTTP_1_1, 200, "OK");
        if (countHeader != null) {
            response.setHeader(HttpTransportSupport.COMMAND_COUNT_HEADER, countHeader.toString());
        }
        response.setEntity(new ByteArrayEntity(bytes.toByteArray()));
        return response;
    }

    private List<Integer> correlationIds() {
        List<Integer> ids = new ArrayList<>();
        for (Object command : received) {
            ids.add(((Response) command).getCorrelationId());
        }
        return ids;
    }
}
