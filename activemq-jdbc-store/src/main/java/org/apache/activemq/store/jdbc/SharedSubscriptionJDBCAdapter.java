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
package org.apache.activemq.store.jdbc;

import java.io.IOException;
import java.sql.SQLException;

import org.apache.activemq.command.ActiveMQDestination;

/**
 * Implemented by a JDBC adapter that can record whether a durable
 * subscription is a shared subscription. It is separate from
 * {@link JDBCAdapter} so adapters written against that interface keep
 * working. With such an adapter shared durable subscriptions are refused.
 */
public interface SharedSubscriptionJDBCAdapter {

    /**
     * @return true when the durable subscription table has the optional
     *         column that marks a shared subscription
     */
    boolean doCheckSharedSubscriptionColumn(TransactionContext c) throws SQLException, IOException;

    /**
     * Marks an existing durable subscription as shared or not shared. Only
     * called when {@link #doCheckSharedSubscriptionColumn(TransactionContext)}
     * returned true.
     *
     * @param userSpecifiedClientId for a shared subscription, whether it
     *        belongs to the given client id or is known by its name alone
     */
    void doSetSubscriptionShared(TransactionContext c, ActiveMQDestination destination, String clientId,
            String subscriptionName, boolean shared, boolean userSpecifiedClientId) throws SQLException, IOException;
}
