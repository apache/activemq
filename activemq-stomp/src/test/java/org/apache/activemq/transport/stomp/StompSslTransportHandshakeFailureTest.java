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
package org.apache.activemq.transport.stomp;

import static org.junit.Assert.assertEquals;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;

import org.apache.activemq.transport.tcp.SslTransportHandshakeFailureTestSupport;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Applies the shared TLS startup and protocol handoff checks to STOMP transports.
 */
@RunWith(Parameterized.class)
public class StompSslTransportHandshakeFailureTest extends SslTransportHandshakeFailureTestSupport {

    @Parameterized.Parameters(name = "{0}/{1}")
    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[][] {
            {"stomp", "ssl"},
            {"stomp", "nio+ssl"},
            {"stomp", "auto+ssl"},
            {"stomp", "auto+nio+ssl"}
        });
    }

    public StompSslTransportHandshakeFailureTest(String protocol, String mode) {
        super(protocol, mode);
    }

    @Override
    protected byte[] protocolBytes() {
        return ("CONNECT\naccept-version:1.2\nhost:localhost\nlogin:" + CLIENT_ID + "\n\n\0")
                .getBytes(StandardCharsets.UTF_8);
    }

    @Override
    protected void assertProtocolCommand(Object command) {
        StompFrame frame = (StompFrame) command;
        assertEquals("CONNECT", frame.getAction());
        assertEquals(CLIENT_ID, frame.getHeaders().get("login"));
    }
}
