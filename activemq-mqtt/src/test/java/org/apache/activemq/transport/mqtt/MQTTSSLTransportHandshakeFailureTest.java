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
package org.apache.activemq.transport.mqtt;

import static org.junit.Assert.assertEquals;

import java.util.Arrays;
import java.util.Collection;

import org.apache.activemq.transport.tcp.SslTransportHandshakeFailureTestSupport;
import org.fusesource.hawtbuf.UTF8Buffer;
import org.fusesource.mqtt.codec.CONNECT;
import org.fusesource.mqtt.codec.MQTTFrame;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Applies the shared TLS startup and protocol handoff checks to MQTT transports.
 */
@RunWith(Parameterized.class)
public class MQTTSSLTransportHandshakeFailureTest extends SslTransportHandshakeFailureTestSupport {

    @Parameterized.Parameters(name = "{0}/{1}")
    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[][] {
            {"mqtt", "ssl"},
            {"mqtt", "nio+ssl"},
            {"mqtt", "auto+ssl"},
            {"mqtt", "auto+nio+ssl"}
        });
    }

    public MQTTSSLTransportHandshakeFailureTest(String protocol, String mode) {
        super(protocol, mode);
    }

    @Override
    protected byte[] protocolBytes() throws Exception {
        CONNECT connect = new CONNECT();
        connect.cleanSession(true);
        connect.clientId(new UTF8Buffer(CLIENT_ID));
        return new MQTTWireFormat().marshal(connect.encode()).toArray();
    }

    @Override
    protected void assertProtocolCommand(Object command) throws Exception {
        assertEquals(CLIENT_ID, new CONNECT().decode((MQTTFrame) command).clientId().toString());
    }
}
