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
package org.apache.activemq.transport.tcp;

import static org.junit.Assert.assertEquals;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.Collection;

import org.apache.activemq.command.ConnectionId;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.util.ByteSequence;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Applies the shared TLS startup and protocol handoff checks to OpenWire transports.
 */
@RunWith(Parameterized.class)
public class SslTransportHandshakeFailureTest extends SslTransportHandshakeFailureTestSupport {

    @Parameterized.Parameters(name = "{0}/{1}")
    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[][] {
            {"default", "ssl"},
            {"default", "nio+ssl"},
            {"default", "auto+ssl"},
            {"default", "auto+nio+ssl"}
        });
    }

    public SslTransportHandshakeFailureTest(String protocol, String mode) {
        super(protocol, mode);
    }

    @Override
    protected byte[] protocolBytes() throws Exception {
        OpenWireFormat format = new OpenWireFormat();
        WireFormatInfo info = new WireFormatInfo();
        info.setVersion(format.getVersion());
        ConnectionInfo connection = new ConnectionInfo();
        connection.setConnectionId(new ConnectionId(CLIENT_ID));
        connection.setClientId(CLIENT_ID);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (Object command : new Object[] {info, connection}) {
            ByteSequence marshalled = format.marshal(command);
            bytes.write(marshalled.getData(), marshalled.getOffset(), marshalled.getLength());
        }
        return bytes.toByteArray();
    }

    @Override
    protected void assertProtocolCommand(Object command) {
        assertEquals(CLIENT_ID, ((ConnectionInfo) command).getClientId());
    }
}
