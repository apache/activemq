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
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerFactory;
import org.apache.activemq.network.DiscoveryNetworkConnector;
import org.apache.activemq.transport.TransportFactory;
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
                "ssl://host:1?a=b&namedGroups=x25519%2Csecp256r1", "static:(ssl://host:1?requirePostQuantumKeyExchange=true)?password=100%25"}) {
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
                "static:(ssl://host:1)?password=a)b&nested.namedGroups=x25519", "static://(ssl://host:1?a=b)?password=a)b&x.requirePostQuantumKeyExchange=true",
                "static:(ssl://host:1?transport.namedGroups=x)", "static://(ssl://host:1?transport.namedGroups=x)?a=b", "static:ssl://host:1?transport.namedGroups=x",
                "ssl://host:1?requirePostQuantumKeyExchange", "ssl://host:1?requirePostQuantumKeyExchange=yes", "ssl://host:1?namedGroups=", "ssl://host:1?namedGroups=x25519,,secp256r1"}) {
            var thrown = assertThrows(location, IllegalArgumentException.class, () -> SslParameterSupport.checkOptionNames(new URI(location), ""));
            assertFalse(thrown.getMessage(), thrown.getMessage().contains("a)b"));
        }
    }

    /** An escaped separator belongs to the value of another option, as long as URISupport reads it that way too. */
    @Test
    public void anEscapedSeparatorIsPartOfAValue() throws Exception {
        for (String value : new String[] {"a%3BnamedGroups=b", "a%3BnamedGroups%3Db", "a%2526namedGroups=b", "a%3BrequirePostQuantumKeyExchange=false", "a%253FnamedGroups=b"}) {
            String expected = URLDecoder.decode(URLDecoder.decode(value, StandardCharsets.UTF_8), StandardCharsets.UTF_8);
            for (String url : new String[] {"ssl://host:1?", "ssl://host:1?requirePostQuantumKeyExchange=true&", "tcp://host:1?"}) {
                var factory = new ActiveMQConnectionFactory(url + "jms.clientIDPrefix=" + value);
                assertEquals(expected, factory.getClientIDPrefix());
                SslParameterSupport.checkOptionNames(new URI(factory.getBrokerURL()), "");
                SslParameterSupport.checkOptionNames(new URI(url + "other=" + value), "");
            }
        }
        // behind brackets they are decoded after they are separated
        var factory = new ActiveMQConnectionFactory("failover:(ssl://host:1)?nested.requirePostQuantumKeyExchange=true&jms.clientIDPrefix=a%26nested.requirePostQuantumKeyExchange=false");
        assertEquals("a&nested.requirePostQuantumKeyExchange=false", factory.getClientIDPrefix());
        assertEquals(Map.of("nested.requirePostQuantumKeyExchange", "true"), URISupport.parseParameters(new URI(factory.getBrokerURL())));
    }

    /** Without brackets URISupport decodes the options before it separates them, and the last one of a name counts. */
    @Test
    public void anEscapedSeparatorThatIsReadAsOneIsRefused() throws Exception {
        for (String options : new String[] {"requirePostQuantumKeyExchange=true&x=a%26requirePostQuantumKeyExchange=false", "x=a%26requirePostQuantumKeyExchange=true",
                "requirePostQuantumKeyExchange=true&x=a%3Fb", "x=a%26namedGroups=x25519"}) {
            String url = "ssl://host:1?" + options;
            assertThrows(url, IllegalArgumentException.class, () -> SslParameterSupport.checkOptionNames(new URI(url), ""));
            assertThrows(url, IllegalArgumentException.class, () -> {
                var factory = new ActiveMQConnectionFactory(url.replace("x=", "jms.clientIDPrefix="));
                SslParameterSupport.checkOptionNames(new URI(factory.getBrokerURL()), "");
            });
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

    /**
     * The factory reads the options of failover://(ssl://host)?option from the query of the URI, where an escaped
     * separator is one. Those that stay in the URL are the ones that the transport reads.
     */
    @Test
    public void theConnectionFactoryKeepsTheOptionsBehindBracketsAsTheyAreWritten() throws Exception {
        String require = "nested.requirePostQuantumKeyExchange=";
        var factory = new ActiveMQConnectionFactory("failover://(ssl://host:1)?" + require + "true&jms.clientIDPrefix=a%26" + require + "false");
        assertEquals("failover://(ssl://host:1)?" + require + "true", factory.getBrokerURL());

        for (String scheme : new String[] {"failover:", "failover://"}) {
            for (String address : new String[] {"(ssl://host:1?namedGroups=X25519MLKEM768%252Cx25519)", "(ssl://host:1)?nested.namedGroups=X25519MLKEM768%2Cx25519", "(ssl://host:1)?x=a%2526b&nested.y=c%3Dd"}) {
                URI uri = new URI(scheme + address);
                factory = new ActiveMQConnectionFactory(uri + (address.contains(")?") ? "&" : "?") + "jms.useAsyncSend=true");
                assertTrue(factory.isUseAsyncSend());
                var expected = URISupport.parseComposite(uri);
                var actual = URISupport.parseComposite(new URI(factory.getBrokerURL()));
                assertEquals(expected.getParameters(), actual.getParameters());
                assertArrayEquals(expected.getComponents(), actual.getComponents());
            }
        }
        // an ampersand in a value is escaped twice there, as before
        assertEquals("a&b", new ActiveMQConnectionFactory("failover://(tcp://host:1)?jms.password=a%2526b").getPassword());
        assertEquals("a&b", new ActiveMQConnectionFactory("tcp://host:1?jms.password=a%2526b").getPassword());
        assertEquals("a&b", new ActiveMQConnectionFactory("failover:(tcp://host:1)?jms.password=a%26b").getPassword());
        var thrown = assertThrows(IllegalArgumentException.class, () -> new ActiveMQConnectionFactory("failover://(tcp://host:1)?jms.password=secret%26b"));
        assertFalse(thrown.getMessage(), thrown.getMessage().contains("secret"));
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

    @Test
    public void aListWithoutBracketsNeedsTheSameOptionsInEveryAddress() throws Exception {
        String require = "requirePostQuantumKeyExchange=true";
        for (String location : new String[] {"failover:ssl://a:1,ssl://b:1?$", "failover:ssl://a:1?$,ssl://b:1", "failover://ssl://a:1,ssl://b:1?$", "failover://ssl://a:1?$,ssl://b:1",
                "failover:ssl://a:1?$,ssl://b:1?requirePostQuantumKeyExchange=false", "failover:ssl://a:1?$,ssl://b:1,ssl://c:1?$", "failover:ssl://a:1,failover:(ssl://b:1)?nested.$",
                // the end of the list inside is not clear
                "failover:(failover:ssl://a:1,ssl://b:1?$)", "static:(ssl://a:1?$,failover:ssl://b:1,ssl://c:1?$)", "static:failover:(ssl://a:1),ssl://b:1?$",
                "broker:ssl://a:1,ssl://b:1?transport.$", "failover:ssl://a:1,ssl://b:1?namedGroups=X25519MLKEM768", "failover:ssl://a:1?namedGroups=X25519MLKEM768,SecP256r1MLKEM768"}) {
            for (String option : new String[] {require, "requirepostquantumkeyexchange=true", "nested." + require}) {
                URI uri = new URI(location.replace("$", option));
                var refused = assertThrows(uri.toString(), IllegalArgumentException.class, () -> SslParameterSupport.checkOptionNames(uri, "nested."));
                assertTrue(refused.getMessage(), refused.getMessage().contains("brackets"));
            }
        }
        for (String location : new String[] {"failover:ssl://a:1?$", "failover://ssl://a:1?$", "failover:ssl://a:1?$,ssl://b:1?$", "failover://ssl://a:1?$,ssl://b:1?$", "failover:ssl://a:1?$,failover:(ssl://b:1)?nested.$",
                // in brackets each address has its own
                "failover:(ssl://a:1,ssl://b:1?$)", "failover:(ssl://a:1?$,ssl://b:1)", "failover:(ssl://a:1,failover:ssl://b:1?$)",
                // nothing to check
                "failover:tcp://a:1,tcp://b:1?soTimeout=1", "failover:tcp://a:1,:b?x=1", "failover:(tcp://a:1,failover:tcp://b:1,:c)"}) {
            SslParameterSupport.checkOptionNames(new URI(location.replace("$", require)), "nested.");
        }
        SslParameterSupport.checkAddresses(new URI("broker:(tcp://a:1,network:static:(ssl://b:1)?discovered." + require + ",network:static:ssl://b:1?" + require + ")"));
        assertThrows(IllegalArgumentException.class, () -> BrokerFactory.createBroker(new URI("broker:ssl://localhost:0,ssl://localhost:0?transport." + require)));
    }

    /** It would be refused when it is used, and until then the client would connect to the others. */
    @Test
    public void aMistakeInOneAddressIsRefusedAtOnce() throws Exception {
        for (String address : new String[] {"ssl://b:1?nested.$", "ssl://b:1?transport.$", "ssl://b:1?REQUIRE=true", "ssl://b:1?$&REQUIRE=false", "ssl://b:1?x=1;$", "ssl://b:1/$", "ssl://b:1?",
                "failover:(ssl://b:1)?$", "failover:(ssl://b:1?nested.$)", "failover:ssl://b:1?nested.$", "discovery:(static:(ssl://b:1))?$", "discovery:(static:(ssl://b:1)?discovered.$)", "fanout:(static:(ssl://b:1))?nested.$"}) {
            String mistake = address.endsWith("?") ? address + "requirePostQuantumKeyExchange" : address.replace("$", "requirePostQuantumKeyExchange=true").replace("REQUIRE", "requirepostquantumkeyexchange");
            for (String form : new String[] {"failover:(ssl://a:1,%s)", "failover:(%s,ssl://a:1)?timeout=1", "failover:(failover:(ssl://a:1,%s))", "discovery:(static:(ssl://a:1,%s))", "fanout:(static:(ssl://a:1,%s))"}) {
                String location = String.format(form, mistake);
                assertThrows(location, IllegalArgumentException.class, () -> TransportFactory.compositeConnect(new URI(location)));
            }
            assertThrows(mistake, IllegalArgumentException.class, () -> new DiscoveryNetworkConnector(new URI("static:(ssl://a:1," + mistake + ")")));
        }
    }

    /** A discovery agent has no TLS options, and only the first one is used. */
    @Test
    public void aDiscoveryAgentRefusesTheOptions() throws Exception {
        for (String option : new String[] {"requirePostQuantumKeyExchange=true", "namedGroups=X25519MLKEM768", "discovered.requirePostQuantumKeyExchange=true", "nested.namedGroups=x25519"}) {
            for (String agent : new String[] {"static:(ssl://a:1)?$", "static://(ssl://a:1)?x=1&$", "masterslave:(ssl://a:1,ssl://b:1)?$", "http://registry/x?$", "multicast://default?$",
                    "static:(failover:ssl://a:1,ssl://b:1?$)", "static:(ssl://a:1),ssl://b:1?$", "static:ssl://a:1,ssl://b:1?$"}) {
                for (String form : new String[] {"discovery:(%s)", "discovery:(%s)?timeout=1", "fanout:(%s)"}) {
                    String location = String.format(form, agent.replace("$", option));
                    assertThrows(location, IllegalArgumentException.class, () -> TransportFactory.compositeConnect(new URI(location)));
                }
            }
        }
    }

    /** The options follow a question mark. Without it they are in the path, or behind the fragment sign. */
    @Test
    public void anOptionThatDoesNotFollowAQuestionMarkIsRefused() throws Exception {
        for (String option : new String[] {"requirePostQuantumKeyExchange=true", "nested.namedGroups=x25519", "transport.requirePostQuantumKeyExchange=true"}) {
            for (String location : new String[] {"ssl://a:1/$", "ssl://a:1/&$", "ssl://a:1/;$", "ssl://a:1&$", "ssl://a:1#$", "ssl://a:1?x=1#$", "ssl://a:1/x/$?y=1", "failover:(ssl://a:1)$", "failover:(ssl://a:1)&$",
                    "failover:(ssl://a:1);$", "failover:(ssl://a:1)/$", "failover:(ssl://a:1)/x&$?y=1", "failover://(ssl://a:1)#$", "failover:(ssl://a:1)?x=1#$",
                    "failover:ssl://a:1#$", "failover://ssl://a:1,ssl://b:1#$", "failover:(failover:ssl://a:1/$)"}) {
                URI uri = new URI(location.replace("$", option));
                assertThrows(uri.toString(), IllegalArgumentException.class, () -> SslParameterSupport.checkOptionNames(uri, "", "nested.", "transport."));
            }
        }
        for (String location : new String[] {"ssl://namedgroups:1", "ssl://namedGroups", "http://a:1/namedGroups/requirePostQuantumKeyExchange", "failover:(ssl://a:1)/namedGroups?x=1", "ssl://a:1#namedGroups"}) {
            SslParameterSupport.checkOptionNames(new URI(location), "");
        }
    }

    @Test
    public void theOptionsThatAllAddressesShare() throws Exception {
        String require = "requirePostQuantumKeyExchange=true";
        Map<String, String> required = Map.of("requirePostQuantumKeyExchange", "true");
        for (String location : new String[] {"ssl://a:1?x=1&" + require, "failover:(ssl://a:1?" + require + ",ssl://b:1?" + require + ")?timeout=1", "failover:ssl://a:1?" + require,
                "failover:(ssl://a:1,ssl://b:1)?nested." + require, "static:(failover:(ssl://a:1)?nested." + require + ")", "discovery:(http://registry/x)?discovered." + require}) {
            assertEquals(location, required, SslParameterSupport.sharedOptions(new URI(location)));
            assertEquals(location, required, SslParameterSupport.sharedOptions(new URI(location), new URI("ssl://c:1?" + require)));
            assertEquals(location, Map.of(), SslParameterSupport.sharedOptions(new URI(location), new URI("ssl://c:1")));
            // it has them, so it stays as it is
            assertEquals(location, SslParameterSupport.withSharedOptions(new URI(location), required).toString());
        }
        assertEquals(Map.of(), SslParameterSupport.sharedOptions());
        assertEquals(Map.of(), SslParameterSupport.sharedOptions(new URI("failover:(ssl://a:1?" + require + ",ssl://b:1)")));
        assertEquals("ssl://a:1?x=1&" + require, SslParameterSupport.withSharedOptions(new URI("ssl://a:1?x=1"), required).toString());
        assertEquals("failover:(ssl://a:1)?nested." + require, SslParameterSupport.withSharedOptions(new URI("failover:(ssl://a:1)"), required).toString());
        assertEquals("failover:ssl://a:1?" + require, SslParameterSupport.withSharedOptions(new URI("failover:ssl://a:1"), required).toString());
        // refused when it is used
        URI other = SslParameterSupport.withSharedOptions(new URI("ssl://a:1?requirePostQuantumKeyExchange=false"), required);
        assertThrows(IllegalArgumentException.class, () -> SslParameterSupport.checkOptionNames(other, ""));
    }
}
