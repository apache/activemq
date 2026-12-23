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
package org.apache.activemq.oauth2;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.util.Date;
import java.util.Map;
import java.util.Set;

import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.AppConfigurationEntry.LoginModuleControlFlag;
import javax.security.auth.login.Configuration;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jose.jwk.source.ImmutableJWKSet;
import com.nimbusds.jose.proc.JWSVerificationKeySelector;
import com.nimbusds.jose.proc.SecurityContext;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.nimbusds.jwt.proc.DefaultJWTClaimsVerifier;
import com.nimbusds.jwt.proc.DefaultJWTProcessor;

import org.apache.activemq.ActiveMQXAConnection;
import org.apache.activemq.ActiveMQXAConnectionFactory;
import org.apache.activemq.broker.BrokerPlugin;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.security.JaasAuthenticationPlugin;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * The user is the one in the token, whatever user name the client sends with it. A prepared XA
 * transaction belongs to the user in the token.
 */
public class OAuth2XARecoveryTest {

    private static final String BROKER = "OAuth2XARecoveryTest";
    private static final String ISSUER = "https://idp.example.com";

    private static RSAKey key;

    private BrokerService broker;

    /** Has the key of the test instead of one read from the identity provider. */
    public static class LocalKeyLoginModule extends OAuth2LoginModule {
        public LocalKeyLoginModule() {
            var processor = new DefaultJWTProcessor<SecurityContext>();
            processor.setJWSKeySelector(new JWSVerificationKeySelector<>(JWSAlgorithm.RS256,
                    new ImmutableJWKSet<>(new JWKSet(key.toPublicJWK()))));
            processor.setJWTClaimsSetVerifier(new DefaultJWTClaimsVerifier<>(
                    new JWTClaimsSet.Builder().issuer(ISSUER).build(), Set.of("sub", "iss", "exp")));
            setJwtProcessor(processor);
        }
    }

    @Before
    public void setUp() throws Exception {
        key = new RSAKeyGenerator(2048).keyID("test").generate();
        Configuration.setConfiguration(new Configuration() {
            @Override
            public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
                return new AppConfigurationEntry[] {new AppConfigurationEntry(LocalKeyLoginModule.class.getName(),
                        LoginModuleControlFlag.REQUIRED, Map.of(OAuth2LoginModule.ISSUER_OPTION, ISSUER,
                                OAuth2LoginModule.JWKS_URL_OPTION, ISSUER + "/jwks.json"))};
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

    @Test(timeout = 30_000)
    public void testNoUserNameSent() throws Exception {
        Xid xid = prepare(null, "orders");

        assertNotAvailable(xid, null, "billing");
        assertCommits(xid, null, "orders");
    }

    @Test(timeout = 30_000)
    public void testNameOfAnotherUserSent() throws Exception {
        Xid xid = prepare("orders", "orders");

        assertNotAvailable(xid, "orders", "billing");
        assertCommits(xid, "orders", "orders");
    }

    @Test(timeout = 30_000)
    public void testSameUserSendsDifferentNames() throws Exception {
        Xid xid = prepare("app1", "orders");

        assertCommits(xid, "app2", "orders");
    }

    private static void assertNotAvailable(Xid xid, String nameSent, String userInToken) throws Exception {
        try (ActiveMQXAConnection connection = connect(nameSent, userInToken)) {
            XAResource resource = connection.createXASession().getXAResource();
            assertEquals(0, resource.recover(XAResource.TMSTARTRSCAN).length);
            assertEquals(XAException.XAER_NOTA, assertThrows(XAException.class, () -> resource.commit(xid, false)).errorCode);
            assertEquals(XAException.XAER_NOTA, assertThrows(XAException.class, () -> resource.rollback(xid)).errorCode);
        }
    }

    private static void assertCommits(Xid xid, String nameSent, String userInToken) throws Exception {
        try (ActiveMQXAConnection connection = connect(nameSent, userInToken)) {
            XAResource resource = connection.createXASession().getXAResource();
            assertEquals(1, resource.recover(XAResource.TMSTARTRSCAN).length);
            resource.commit(xid, false);
            assertEquals(0, resource.recover(XAResource.TMSTARTRSCAN).length);
        }
    }

    private static ActiveMQXAConnection connect(String nameSent, String userInToken) throws Exception {
        var token = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test").build(),
                new JWTClaimsSet.Builder().subject(userInToken).issuer(ISSUER)
                        .expirationTime(new Date(System.currentTimeMillis() + 300_000)).build());
        token.sign(new RSASSASigner(key));

        var factory = new ActiveMQXAConnectionFactory("vm://" + BROKER + "?create=false");
        var connection = (ActiveMQXAConnection) factory.createXAConnection(nameSent, token.serialize());
        connection.start();
        return connection;
    }

    private static Xid prepare(String nameSent, String userInToken) throws Exception {
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(55);
        xid.setGlobalTransactionId(new byte[] {4, 5, 6});
        xid.setBranchQualifier(new byte[] {1, 2, 3});
        try (ActiveMQXAConnection connection = connect(nameSent, userInToken)) {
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
