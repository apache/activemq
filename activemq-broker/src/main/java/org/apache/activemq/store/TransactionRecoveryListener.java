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
package org.apache.activemq.store;

import org.apache.activemq.command.Message;
import org.apache.activemq.command.MessageAck;
import org.apache.activemq.command.XATransactionId;

public interface TransactionRecoveryListener {
    // The default method comes first: the QDox parser that the xbean plugin uses
    // to read these sources rejects an interface that ends with a default method.

    /**
     * Recover that also carries the owner that was recorded when the transaction was prepared,
     * or null. Listeners that do not track the owner fall back to the three argument form.
     */
    default void recover(XATransactionId xid, Message[] addedMessages, MessageAck aks[], String owner) {
        recover(xid, addedMessages, aks);
    }

    void recover(XATransactionId xid, Message[] addedMessages, MessageAck aks[]);
}
