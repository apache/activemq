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
package org.apache.activemq.transport.xstream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import jakarta.jms.ResourceAllocationException;
import jakarta.jms.TransactionRolledBackException;
import javax.transaction.xa.XAException;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.ConnectionError;
import org.apache.activemq.command.ExceptionResponse;
import org.junit.Test;

import com.thoughtworks.xstream.XStreamException;
import com.thoughtworks.xstream.security.ForbiddenClassException;

/**
 * The HTTP tunnel sends the broker's errors to the client as XML, so the
 * exceptions in an ExceptionResponse or a ConnectionError must survive the
 * round trip. Other types stay outside the XStream allowlist.
 */
public class XStreamWireFormatExceptionTest {

    private final XStreamWireFormat wireFormat = new XStreamWireFormat();

    @Test
    public void testExceptionResponseCarriesJmsException() throws Exception {
        ExceptionResponse response = new ExceptionResponse(new ResourceAllocationException(
                "The connection has reached the maximum number of open transactions (5).",
                BrokerService.OPEN_TRANSACTION_LIMIT_ERROR_CODE));
        response.setCorrelationId(7);

        ExceptionResponse received = (ExceptionResponse) wireFormat.unmarshalText(wireFormat.marshalText(response));

        assertEquals(7, received.getCorrelationId());
        assertTrue(received.getException() instanceof ResourceAllocationException);
        assertTrue(BrokerService.isOpenTransactionLimitExceeded(received.getException()));
        assertEquals("The connection has reached the maximum number of open transactions (5).",
                received.getException().getMessage());
    }

    @Test
    public void testConnectionErrorCarriesXaException() throws Exception {
        XAException error = new XAException("COMMIT FAILED: Transaction marked rollback only");
        error.errorCode = XAException.XA_RBROLLBACK;
        error.initCause(new TransactionRolledBackException("rollback only"));
        ConnectionError connectionError = new ConnectionError();
        connectionError.setException(error);

        ConnectionError received = (ConnectionError) wireFormat.unmarshalText(wireFormat.marshalText(connectionError));

        XAException receivedError = (XAException) received.getException();
        assertEquals(XAException.XA_RBROLLBACK, receivedError.errorCode);
        assertEquals("COMMIT FAILED: Transaction marked rollback only", receivedError.getMessage());
        assertTrue(receivedError.getCause() instanceof TransactionRolledBackException);
        assertEquals("rollback only", receivedError.getCause().getMessage());
    }

    @Test
    public void testExceptionResponseCarriesXaExceptionWithoutCause() throws Exception {
        XAException error = new XAException("Transaction 'XID:1' has not been started.");
        error.errorCode = XAException.XAER_NOTA;

        ExceptionResponse received = (ExceptionResponse) wireFormat.unmarshalText(
                wireFormat.marshalText(new ExceptionResponse(error)));

        XAException receivedError = (XAException) received.getException();
        assertEquals(XAException.XAER_NOTA, receivedError.errorCode);
        assertEquals("Transaction 'XID:1' has not been started.", receivedError.getMessage());
        assertNull(receivedError.getCause());
    }

    @Test
    public void testOtherTypesAreStillRejected() {
        assertThrows(ForbiddenClassException.class,
                () -> wireFormat.unmarshalText("<java.io.File><path>/tmp</path></java.io.File>"));
    }

    @Test
    public void testXaExceptionCauseIsStillChecked() throws Exception {
        XAException error = new XAException("rolled back");
        error.initCause(new TransactionRolledBackException("rollback only"));
        ConnectionError connectionError = new ConnectionError();
        connectionError.setException(error);
        String xml = wireFormat.marshalText(connectionError)
                .replace("class=\"jakarta.jms.TransactionRolledBackException\"", "class=\"java.io.File\"");

        // XStream wraps errors raised inside a converter.
        XStreamException rejected = assertThrows(XStreamException.class, () -> wireFormat.unmarshalText(xml));
        Throwable cause = rejected;
        while (cause != null && !(cause instanceof ForbiddenClassException)) {
            cause = cause.getCause();
        }
        assertTrue("expected the cause class to be refused: " + rejected, cause instanceof ForbiddenClassException);
    }
}
