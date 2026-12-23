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
package org.apache.activemq.transport.amqp.interop;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import jakarta.jms.ResourceAllocationException;

import org.apache.activemq.transport.amqp.ParallelTest;
import org.apache.activemq.transport.amqp.client.AmqpClient;
import org.apache.activemq.transport.amqp.client.AmqpClientTestSupport;
import org.apache.activemq.transport.amqp.client.AmqpConnection;
import org.apache.activemq.transport.amqp.client.AmqpSession;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * Verifies that the open transaction limit is honoured on the AMQP transaction
 * coordinator link. A Declare that the broker refuses is rejected back to the
 * client and leaves no transaction registered, rather than being settled as
 * though it had succeeded.
 */
@Category(ParallelTest.class)
public class AmqpTransactionLimitTest extends AmqpClientTestSupport {

    @Test(timeout = 60000)
    public void testCoordinatorRejectsDeclareBeyondPerConnectionLimit() throws Exception {
        brokerService.setMaxOpenLocalTransactionsPerConnection(2);

        AmqpClient client = createAmqpClient();
        AmqpConnection connection = trackConnection(client.connect());

        AmqpSession first = connection.createSession();
        first.begin();
        AmqpSession second = connection.createSession();
        second.begin();
        assertEquals(2, brokerService.getCurrentOpenTransactionCount());

        // The third Declare is over the limit and must be rejected rather than
        // optimistically settled.
        AmqpSession third = connection.createSession();
        try {
            third.begin();
            fail("Expected the coordinator to reject a Declare beyond the limit");
        } catch (Exception expected) {
            // amqp:resource-limit-exceeded maps to ResourceAllocationException on the client
            assertTrue("Declare should be rejected with amqp:resource-limit-exceeded",
                    hasCause(expected, ResourceAllocationException.class));
        }
        assertFalse(third.isInTransaction());
        assertEquals(1, brokerService.getOpenTransactionLimitExceededCount());

        // A rejected Declare must leave nothing registered or counted, so
        // finishing one transaction makes room for exactly one more.
        assertEquals(2, brokerService.getCurrentOpenTransactionCount());
        first.commit();
        assertEquals(1, brokerService.getCurrentOpenTransactionCount());

        AmqpSession fourth = connection.createSession();
        fourth.begin();
        assertEquals(2, brokerService.getCurrentOpenTransactionCount());

        connection.close();
    }

    private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return true;
            }
        }
        return false;
    }
}
