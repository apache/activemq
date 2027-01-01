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

import static org.junit.Assert.fail;

import java.io.InputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.test.annotations.ParallelTest;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * A transport closes its socket on a task runner of its own. When the system
 * property turns on virtual threads and that task runner cannot start, the
 * broker keeps the socket of every client that disconnects.
 */
@Category(ParallelTest.class)
@RunWith(Parameterized.class)
public class VirtualThreadSocketCloseTest {

    private static final String PROPERTY = TaskRunnerFactory.USE_VIRTUAL_THREAD_TASK_RUNNER_PROPERTY;

    @Parameterized.Parameters(name = "{0}")
    public static Object[] schemes() {
        return new Object[] {"tcp", "nio"};
    }

    @Parameterized.Parameter
    public String scheme;

    private String previousProperty;
    private BrokerService broker;
    private URI uri;

    @Before
    public void startBroker() throws Exception {
        previousProperty = System.getProperty(PROPERTY);
        System.setProperty(PROPERTY, "true");
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        final TransportConnector connector = broker.addConnector(scheme + "://127.0.0.1:0");
        broker.start();
        broker.waitUntilStarted();
        uri = connector.getConnectUri();
    }

    @After
    public void stopBroker() throws Exception {
        try {
            if (broker != null) {
                broker.stop();
                broker.waitUntilStopped();
            }
        } finally {
            if (previousProperty == null) {
                System.clearProperty(PROPERTY);
            } else {
                System.setProperty(PROPERTY, previousProperty);
            }
        }
    }

    @Test(timeout = 60_000)
    public void brokerClosesTheSocketWhenTheClientDisconnects() throws Exception {
        try (Socket client = new Socket(uri.getHost(), uri.getPort())) {
            client.setSoTimeout((int) TimeUnit.SECONDS.toMillis(10));
            final InputStream in = client.getInputStream();
            // the broker speaks first, so the connection is set up after this
            in.read();

            // Closes only the sending side. The broker sees a disconnect, and
            // this side can still see if the broker closes its own socket.
            client.shutdownOutput();
            try {
                while (in.read() != -1) {
                    // skip the rest of the broker's wire format info
                }
            } catch (SocketTimeoutException e) {
                fail("The broker did not close its socket after the client disconnected");
            }
        }
    }
}
