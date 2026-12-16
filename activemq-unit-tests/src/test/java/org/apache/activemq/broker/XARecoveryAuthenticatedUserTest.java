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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import java.util.Map;

import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.AppConfigurationEntry.LoginModuleControlFlag;
import javax.security.auth.login.Configuration;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

import org.apache.activemq.ActiveMQXAConnection;
import org.apache.activemq.ActiveMQXAConnectionFactory;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.jaas.GuestLoginModule;
import org.apache.activemq.jaas.PropertiesLoginModule;
import org.apache.activemq.security.JaasAuthenticationPlugin;
import org.apache.activemq.test.annotations.ParallelTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * A prepared XA transaction belongs to the user that the login modules authenticated, not to the
 * user name that the client sent. Everybody who is logged in as guest is the same user, whatever
 * name they sent, and shares the transactions of guest. They do not get those of the user that
 * they named. OAuth2XARecoveryTest covers users that are taken from a token.
 */
@Category(ParallelTest.class)
public class XARecoveryAuthenticatedUserTest {

    private static final String BROKER = "XARecoveryAuthenticatedUserTest";

    private volatile AppConfigurationEntry[] loginModules;
    private BrokerService broker;

    @Before
    public void setUp() throws Exception {
        // guest when the user name and password are not valid
        loginModules = new AppConfigurationEntry[] {
                properties(LoginModuleControlFlag.SUFFICIENT), guest(LoginModuleControlFlag.SUFFICIENT)};
        Configuration.setConfiguration(new Configuration() {
            @Override
            public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
                return loginModules;
            }
        });

        broker = new BrokerService();
        broker.setBrokerName(BROKER);
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setPlugins(new BrokerPlugin[] {new JaasAuthenticationPlugin()});
        broker.start();
        broker.waitUntilStarted();
    }

    @After
    public void tearDown() throws Exception {
        try {
            broker.stop();
            broker.waitUntilStopped();
        } finally {
            // read again from the login configuration file when it is next used
            Configuration.setConfiguration(null);
        }
    }

    private static AppConfigurationEntry properties(LoginModuleControlFlag flag) {
        return new AppConfigurationEntry(PropertiesLoginModule.class.getName(), flag,
                Map.of("baseDir", "src/test/resources/org/apache/activemq/security",
                        "org.apache.activemq.jaas.properties.user", "users.properties",
                        "org.apache.activemq.jaas.properties.group", "groups.properties"));
    }

    private static AppConfigurationEntry guest(LoginModuleControlFlag flag) {
        return new AppConfigurationEntry(GuestLoginModule.class.getName(), flag, Map.of());
    }

    @Test(timeout = 30_000)
    public void testGuestsShareTheirTransactions() throws Exception {
        Xid xid = prepare("app1", "none");

        try (ActiveMQXAConnection connection = connect("app2", "none")) {
            XAResource guest = connection.createXASession().getXAResource();
            assertEquals(1, guest.recover(XAResource.TMSTARTRSCAN).length);
            guest.commit(xid, false);
            assertEquals(0, guest.recover(XAResource.TMSTARTRSCAN).length);
        }
    }

    /** Every login is also a guest here, and the users still have their own transactions. */
    @Test(timeout = 30_000)
    public void testUsersThatAreAlsoGuestDoNotShare() throws Exception {
        loginModules = new AppConfigurationEntry[] {
                guest(LoginModuleControlFlag.OPTIONAL), properties(LoginModuleControlFlag.REQUIRED)};
        Xid xid = prepare("user", "password");

        try (ActiveMQXAConnection connection = connect("system", "manager")) {
            assertEquals(0, connection.createXASession().getXAResource().recover(XAResource.TMSTARTRSCAN).length);
        }
        try (ActiveMQXAConnection connection = connect("user", "password")) {
            XAResource user = connection.createXASession().getXAResource();
            assertEquals(1, user.recover(XAResource.TMSTARTRSCAN).length);
            user.commit(xid, false);
        }
    }

    @Test(timeout = 30_000)
    public void testGuestDoesNotGetTransactionOfTheUserItNames() throws Exception {
        Xid xid = prepare("user", "password");

        try (ActiveMQXAConnection connection = connect("user", "not the password")) {
            XAResource guest = connection.createXASession().getXAResource();
            assertEquals("guest recovers the user's transaction", 0, guest.recover(XAResource.TMSTARTRSCAN).length);
            try {
                guest.commit(xid, false);
                fail("guest commits the user's transaction");
            } catch (XAException e) {
                assertEquals(XAException.XAER_NOTA, e.errorCode);
            }
        }

        try (ActiveMQXAConnection connection = connect("user", "password")) {
            XAResource user = connection.createXASession().getXAResource();
            assertEquals(1, user.recover(XAResource.TMSTARTRSCAN).length);
            user.commit(xid, false);
            assertEquals(0, user.recover(XAResource.TMSTARTRSCAN).length);
        }
    }

    /** The reverse: a transaction of guest does not become one of the user that guest named. */
    @Test(timeout = 30_000)
    public void testTransactionOfGuestBelongsToGuest() throws Exception {
        Xid xid = prepare("user", "not the password");

        try (ActiveMQXAConnection connection = connect("user", "password")) {
            assertEquals(0, connection.createXASession().getXAResource().recover(XAResource.TMSTARTRSCAN).length);
        }
        try (ActiveMQXAConnection connection = connect(null, null)) {
            XAResource guest = connection.createXASession().getXAResource();
            assertEquals(1, guest.recover(XAResource.TMSTARTRSCAN).length);
            guest.rollback(xid);
        }
    }

    private static ActiveMQXAConnection connect(String user, String password) throws Exception {
        ActiveMQXAConnectionFactory factory = new ActiveMQXAConnectionFactory("vm://" + BROKER + "?create=false");
        ActiveMQXAConnection connection = (ActiveMQXAConnection) factory.createXAConnection(user, password);
        connection.start();
        return connection;
    }

    private static Xid prepare(String user, String password) throws Exception {
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(55);
        xid.setGlobalTransactionId(new byte[] {4, 5, 6});
        xid.setBranchQualifier(new byte[] {1, 2, 3});
        try (ActiveMQXAConnection connection = connect(user, password)) {
            var session = connection.createXASession();
            XAResource resource = session.getXAResource();
            resource.start(xid, XAResource.TMNOFLAGS);
            session.createProducer(session.createQueue("TEST")).send(session.createTextMessage("test"));
            resource.end(xid, XAResource.TMSUCCESS);
            assertEquals(XAResource.XA_OK, resource.prepare(xid));
        }
        return xid;
    }
}
