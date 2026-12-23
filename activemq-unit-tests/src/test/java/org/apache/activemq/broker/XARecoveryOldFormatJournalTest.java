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

import java.io.File;

import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.DataArrayResponse;
import org.apache.activemq.command.TransactionInfo;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.store.kahadb.KahaDBPersistenceAdapter;
import org.apache.activemq.util.IOHelper;
import org.junit.experimental.categories.Category;
import org.apache.activemq.test.annotations.ParallelTest;

/**
 * Recovers from a KahaDB store captured before the prepare record carried a user id. The
 * prepare record has no user id field, so it must read back with a null owner and remain
 * recoverable. With scopeXaTransactionsByUser enabled a branch with no recorded owner is
 * not scoped, so a named user, as a transaction manager on a broker with authentication
 * would be, can recover and complete it.
 */
@Category(ParallelTest.class)
public class XARecoveryOldFormatJournalTest extends BrokerTestSupport {

    @Override
    protected BrokerService createBroker() throws Exception {
        var store = new File("target/xa-oldformat-" + System.nanoTime());
        IOHelper.mkdirs(store);
        var fixture = new File(getClass().getResource("xa-oldformat").toURI());
        for (var file : fixture.listFiles()) {
            IOHelper.copyFile(file, new File(store, file.getName()));
        }

        var broker = new BrokerService();
        broker.setUseJmx(false);
        broker.setPersistent(true);
        broker.setScopeXaTransactionsByUser(true);
        broker.setPlugins(new BrokerPlugin[] {new XARecoveryUserScopeBrokerTest.AuthenticateAnyUserPlugin()});
        var kaha = new KahaDBPersistenceAdapter();
        kaha.setDirectory(store);
        kaha.setJournalMaxFileLength(16 * 1024);
        broker.setPersistenceAdapter(kaha);
        return broker;
    }

    public void testOldFormatPreparedTransactionRecovers() throws Exception {
        var owner = createConnection();
        var ownerInfo = connect(owner, null);
        var xids = recover(owner, ownerInfo);
        assertEquals("the pre-upgrade prepared transaction is recovered", 1, xids.length);

        // a branch with no recorded owner is not scoped, so a named user sees it
        var other = createConnection();
        var otherInfo = connect(other, "someone");
        var otherXids = recover(other, otherInfo);
        assertEquals("a named user sees the transaction with no recorded owner", 1, otherXids.length);

        // and can complete it
        other.request(createCommitTransaction2Phase(otherInfo, otherXids[0]));
        assertEquals(0, recover(owner, ownerInfo).length);
    }

    private ConnectionInfo connect(StubConnection connection, String user) throws Exception {
        var connectionInfo = createConnectionInfo();
        connectionInfo.setUserName(user);
        connection.send(connectionInfo);
        return connectionInfo;
    }

    private XATransactionId[] recover(StubConnection connection, ConnectionInfo connectionInfo) throws Exception {
        var response = (DataArrayResponse) connection.request(
                new TransactionInfo(connectionInfo.getConnectionId(), null, TransactionInfo.RECOVER));
        var xids = new XATransactionId[response.getData().length];
        for (int i = 0; i < xids.length; i++) {
            xids[i] = (XATransactionId) response.getData()[i];
        }
        return xids;
    }
}
