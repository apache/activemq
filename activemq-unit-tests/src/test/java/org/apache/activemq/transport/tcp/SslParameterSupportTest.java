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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.util.URISupport;
import org.junit.Test;

/**
 * What SslParameterSupport does depends on the running JDK, so the
 * expectations come from asking the JDK here too, not from its version.
 */
public class SslParameterSupportTest {

    static final boolean NAMED_GROUPS = Arrays.stream(SSLParameters.class.getMethods()).anyMatch(method -> method.getName().equals("setNamedGroups"));
    static final boolean HYBRID_GROUP = NAMED_GROUPS && Arrays.asList(groups(engine())).contains("X25519MLKEM768");

    private static final String[] TLS13 = {"TLSv1.3"};

    @Test
    public void java25Update5HasTheHybridGroup() {
        assumeTrue(Runtime.version().compareToIgnoreOptional(Runtime.Version.parse("25.0.5")) >= 0);
        assumeTrue(System.getProperty("jdk.tls.namedGroups") == null);
        assertTrue(HYBRID_GROUP);
    }

    @Test
    public void nothingRequestedDoesNotTouchTheEngine() {
        SSLEngine engine = mock(SSLEngine.class);
        SslParameterSupport.apply(engine, null, false);
        SslParameterSupport.apply(engine, Map.of("needClientAuth", "true"));
        SslParameterSupport.apply(engine, null);
        verifyNoInteractions(engine);
    }

    /** another provider may take the groups without enforcing them */
    @Test
    public void onlyTheTlsImplementationOfJavaIsAccepted() {
        SSLEngine other = mock(SSLEngine.class, delegatesTo(engine()));
        for (Map<String, String> options : List.of(Map.of("requirePostQuantumKeyExchange", "true"), Map.of("namedGroups", "x25519"))) {
            var thrown = assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.apply(other, options));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("TLS implementation of Java only"));
        }
    }

    @Test
    public void onlyPostQuantumGroupsNeedACipherSuiteOfTls13() {
        assumeTrue(HYBRID_GROUP);
        String tls12 = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256";
        SSLEngine engine = engine();
        engine.setEnabledCipherSuites(new String[] {tls12, "TLS_EMPTY_RENEGOTIATION_INFO_SCSV"});
        var thrown = assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.apply(engine, null, true));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains("needs a cipher suite of TLSv1.3"));
        SslParameterSupport.apply(engine, new String[] {"X25519MLKEM768", "x25519"}, false);
        engine.setEnabledCipherSuites(new String[] {tls12, "TLS_AES_256_GCM_SHA384"});
        SslParameterSupport.apply(engine, null, true);
    }

    @Test
    public void requirePostQuantumKeyExchangeLeavesOnlyTls13AndHybridGroups() {
        assumeTrue(HYBRID_GROUP);
        SSLEngine engine = apply(null, true, "TLSv1.2", "TLSv1.3");
        assertArrayEquals(new String[] {"X25519MLKEM768", "SecP256r1MLKEM768", "SecP384r1MLKEM1024"}, groups(engine));
        assertArrayEquals(TLS13, engine.getEnabledProtocols());
        assertTrue("client authentication is kept", engine.getNeedClientAuth());
    }

    @Test
    public void onlyPostQuantumGroupsLeaveOnlyTls13() {
        assumeTrue(HYBRID_GROUP);
        assertArrayEquals(TLS13, apply(new String[] {"x25519mlkem768"}, false, "TLSv1.2", "TLSv1.3").getEnabledProtocols());
        assertRefused("namedGroups [X25519MLKEM768] needs TLSv1.3, the enabled protocols are [TLSv1.2]", new String[] {"X25519MLKEM768"}, false, "TLSv1.2");
        assertRefused("requirePostQuantumKeyExchange needs TLSv1.3, the enabled protocols are [TLSv1.2]", null, true, "TLSv1.2");
    }

    @Test
    public void aClassicalGroupLeavesTheProtocolsAlone() {
        assumeTrue(NAMED_GROUPS);
        SSLEngine engine = apply(new String[] {"X25519MLKEM768", "x25519"}, false, "TLSv1.2", "TLSv1.3");
        assertArrayEquals(new String[] {"X25519MLKEM768", "x25519"}, groups(engine));
        assertEquals(2, engine.getEnabledProtocols().length);
    }

    @Test
    public void groupsTheProviderDoesNotSupportAreRefused() throws Exception {
        assumeTrue(NAMED_GROUPS);
        SslParameterSupport.checkSupported(new String[] {"x25519", "secp256r1"}, false);
        SslParameterSupport.checkSupported(null, false);
        assertUnsupported("[X25519MLKEM786]", "X25519MLKEM786");
        assertUnsupported("[x25591]", "x25519", "x25591");
        if (HYBRID_GROUP) {
            SslParameterSupport.checkSupported(new String[] {"x25519mlkem768"}, false);
            SslParameterSupport.checkSupported(null, true);
        } else {
            assertUnsupported("[X25519MLKEM768]", "X25519MLKEM768");
            assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.checkSupported(null, true));
        }
        // one list for several Java versions
        SslParameterSupport.checkSupported(new String[] {"X25519MLKEM768", "x25519"}, false);
    }

    private static void assertUnsupported(String unsupported, String... namedGroups) {
        var thrown = assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.checkSupported(namedGroups, false));
        assertTrue(thrown.getMessage(), thrown.getMessage().endsWith("does not support " + unsupported));
    }

    @Test
    public void anOptionNeedsAValue() {
        for (String missing : new String[] {null, "", " "}) {
            assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.parseRequired(missing));
            assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.parseNamedGroups(missing));
        }
        assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.parseNamedGroups("x25519,"));
        assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.parseRequired("yes"));
        assertTrue(SslParameterSupport.parseRequired("TRUE"));
        assertArrayEquals(new String[] {"X25519MLKEM768", "x25519"}, SslParameterSupport.parseNamedGroups("X25519MLKEM768, x25519"));
    }

    @Test
    public void aJdkWithoutTheSetterIsNamed() {
        assumeFalse(NAMED_GROUPS);
        assertRefused("SSLParameters.setNamedGroups", new String[] {"x25519"}, false, "TLSv1.3");
    }

    @Test
    public void requireAndNamedGroupsTogetherAreRefusedOnEveryJdk() {
        assertRefused("cannot both be set", new String[] {"x25519"}, true, "TLSv1.3");
    }

    private static void assertRefused(String expectedText, String[] namedGroups, boolean require, String... protocols) {
        var thrown = assertThrows(IllegalArgumentException.class, () -> apply(namedGroups, require, protocols));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains(expectedText));
    }

    private static SSLEngine apply(String[] namedGroups, boolean require, String... protocols) {
        SSLEngine engine = engine();
        engine.setNeedClientAuth(true);
        engine.setEnabledProtocols(protocols);
        SslParameterSupport.apply(engine, namedGroups, require);
        return engine;
    }

    private static SSLEngine engine() {
        try {
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, new TrustManager[0], null);
            SSLEngine engine = context.createSSLEngine();
            engine.setUseClientMode(false);
            return engine;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static String[] groups(SSLEngine engine) {
        try {
            return (String[]) SSLParameters.class.getMethod("getNamedGroups").invoke(engine.getSSLParameters());
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    public void anOptionIsWrittenWhereItHasAnEffect() throws Exception {
        for (String location : new String[] {"ssl://host:1", "ssl://host:1?password=a%25b", "ssl://host:1?requirePostQuantumKeyExchange=true",
                "ssl://host:1?a=b&namedGroups=x25519%2Csecp256r1", "static:(ssl://host:1?requirePostQuantumKeyExchange=true)?password=100%25",
                "static:(ssl://host:1?transport.namedGroups=x)", "static://(ssl://host:1?transport.namedGroups=x)?a=b", "static:ssl://host:1?transport.namedGroups=x"}) {
            SslParameterSupport.checkOptionNames(new URI(location), "");
        }
        // the text in the value of another option is none of them
        for (String value : new String[] {"updateURIsURL=file:/etc/namedGroups.txt", "updateURIsURL=file:/etc/namedGroups", "password=requirePostQuantumKeyExchange",
                "updateURIsURL=http%3A%2F%2Fhost%2Flist%3FnamedGroups%3Dx25519%26transport.namedGroups%3Dx25519", "name=a.namedGroups", "transport.namedGroupsFile=x"}) {
            SslParameterSupport.checkOptionNames(new URI("failover:(ssl://host:1)?" + value), "nested.");
            SslParameterSupport.checkOptionNames(new URI("failover:(ssl://host:1?namedGroups=x25519)?a=b&" + value + "&nested.namedGroups=x25519"), "nested.");
        }
        SslParameterSupport.checkOptionNames(null, "");
        SslParameterSupport.checkOptionNames(new URI("static:(ssl://host:1)?discovered.namedGroups=x25519"), "nested.", "discovered.");

        for (String location : new String[] {"ssl://host:1?transport.namedGroups=x25519", "ssl://host:1?a=b&NamedGroups=x25519", "ssl://host:1?requirePostQuantumKeyExchange%20=true",
                "ssl://host:1?requirePostQuantumKeyExchange=true&requirePostQuantumKeyExchange=false", "ssl://host:1?requirePostQuantumKeyExchange=true?a=b",
                "ssl://host:1?a=b;requirePostQuantumKeyExchange=true", "ssl://host:1?a=b%26requirePostQuantumKeyExchange=true&transport.requirePostQuantumKeyExchange=true",
                "static:(ssl://host:1)?password=a)b&nested.namedGroups=x25519", "static://(ssl://host:1?a=b)?password=a)b&x.requirePostQuantumKeyExchange=true"}) {
            var thrown = assertThrows(location, IllegalArgumentException.class, () -> SslParameterSupport.checkOptionNames(new URI(location), ""));
            assertFalse(thrown.getMessage(), thrown.getMessage().contains("a)b"));
        }
    }

    /** The connection factory writes its URL again without the jms. options, which must not lose one of the others. */
    @Test
    public void theConnectionFactoryRefusesAnOptionItWouldLose() throws Exception {
        for (String twice : new String[] {"requirePostQuantumKeyExchange=true&requirePostQuantumKeyExchange=false", "namedGroups=X25519MLKEM768&namedGroups=x25519"}) {
            String nested = "nested." + twice.replace("&", "&nested.");
            for (String url : new String[] {"ssl://host:1?" + twice, "failover:(ssl://host:1)?" + nested, "failover://(ssl://host:1)?" + nested}) {
                assertRefusedUrl(url + "&jms.useAsyncSend=true");
                assertRefusedUrl(url.replace("?", "?jms.useAsyncSend=true&"));
            }
        }
        // the options before a second question mark are not read, and a semicolon is part of a value
        assertRefusedUrl("ssl://host:1?requirePostQuantumKeyExchange=true?jms.useAsyncSend=true");
        assertRefusedUrl("failover:(ssl://host:1)?nested.requirePostQuantumKeyExchange=true?jms.useAsyncSend=true");
        assertRefusedUrl("ssl://host:1?jms.userName=a;requirePostQuantumKeyExchange=true");
        assertRefusedUrl("ssl://host:1?requirePostQuantumKeyExchange&jms.useAsyncSend=true");
    }

    private static void assertRefusedUrl(String url) {
        var thrown = assertThrows(url, IllegalArgumentException.class, () -> new ActiveMQConnectionFactory(url));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains("requirePostQuantumKeyExchange") || thrown.getMessage().contains("namedGroups"));
    }

    @Test
    public void theConnectionFactoryKeepsTheOptions() throws Exception {
        for (String url : new String[] {"ssl://host:1?requirePostQuantumKeyExchange=true", "ssl://host:1?namedGroups=X25519MLKEM768%2Cx25519",
                "failover:(ssl://host:1?requirePostQuantumKeyExchange=true)?nested.namedGroups=x25519"}) {
            var factory = new ActiveMQConnectionFactory(url + "&jms.useAsyncSend=true");
            assertTrue(factory.isUseAsyncSend());
            assertEquals(URISupport.parseParameters(new URI(url)), URISupport.parseParameters(new URI(factory.getBrokerURL())));
        }
        // a text in a value, and a URL that only the transport can refuse
        assertTrue(new ActiveMQConnectionFactory("failover:(ssl://host:1)?updateURIsURL=file:/namedGroups&jms.useAsyncSend=true").isUseAsyncSend());
        new ActiveMQConnectionFactory("failover:(ssl://host:1");
    }
}
