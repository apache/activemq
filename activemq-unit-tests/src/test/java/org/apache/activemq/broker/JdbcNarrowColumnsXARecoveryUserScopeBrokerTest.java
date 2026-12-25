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
package org.apache.activemq.broker;

import org.apache.activemq.store.jdbc.Statements;
import org.apache.activemq.store.jdbc.adapter.InformixJDBCAdapter;
import org.junit.experimental.categories.Category;
import org.apache.activemq.test.annotations.ParallelTest;

/**
 * The user scoping tests with the string columns of the Informix dialect, the narrowest ones.
 * The other Informix column types do not exist in Derby.
 */
@Category(ParallelTest.class)
public class JdbcNarrowColumnsXARecoveryUserScopeBrokerTest extends JdbcXARecoveryUserScopeBrokerTest {

    @Override
    protected void configureStatements(Statements statements) {
        Statements informix = new Statements();
        new InformixJDBCAdapter().setStatements(informix);
        statements.setContainerNameDataType(informix.getContainerNameDataType());
        statements.setStringIdDataType(informix.getStringIdDataType());
        statements.setXidOwnerDataType(informix.getXidOwnerDataType());
    }

    @Override
    protected int xidColumnSize() {
        return 150;
    }

    @Override
    protected String databaseName() {
        return "derbyDbXaUserScopeNarrow";
    }
}
