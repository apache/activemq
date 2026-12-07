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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Arrays;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLProtocolException;

import org.junit.Test;

/**
 * What SslParameterSupport does depends on the running JDK, so the
 * expectations come from asking the JDK here too, not from its version.
 */
public class SslParameterSupportTest {

    static final boolean NAMED_GROUPS = hasMethod("setNamedGroups");
    static final boolean SIGNATURE_SCHEMES = hasMethod("setSignatureSchemes");
    static final boolean HYBRID_GROUP = offersHybridGroup();

    @Test
    public void availabilityFollowsTheRunningJdk() {
        assertEquals(NAMED_GROUPS, SslParameterSupport.isNamedGroupsAvailable());
        assertEquals(SIGNATURE_SCHEMES, SslParameterSupport.isSignatureSchemesAvailable());
        assertEquals(HYBRID_GROUP, SslParameterSupport.isPostQuantumKeyExchangeAvailable());
    }

    @Test
    public void java25Update5HasTheHybridGroup() {
        if (Runtime.version().compareToIgnoreOptional(Runtime.Version.parse("25.0.5")) >= 0
                && System.getProperty("jdk.tls.namedGroups") == null) {
            assertTrue(SslParameterSupport.isPostQuantumKeyExchangeAvailable());
        }
    }

    @Test
    public void hybridGroupIsFoundInWhatTheJdkOffers() {
        String[] known = SslParameterSupport.getPostQuantumNamedGroups();
        assertFalse(SslParameterSupport.offersAny(null, known));
        assertFalse(SslParameterSupport.offersAny(new String[0], known));
        assertFalse(SslParameterSupport.offersAny(new String[] {"x25519", "secp256r1"}, known));
        assertTrue(SslParameterSupport.offersAny(new String[] {"x25519", "X25519MLKEM768"}, known));
        assertTrue(SslParameterSupport.offersAny(new String[] {"x25519", "secp384r1mlkem1024"}, known));
        assertTrue(SslParameterSupport.offersAny(new String[] {"x25519", "NewGroup"}, new String[] {"NewGroup"}));
        assertFalse(SslParameterSupport.offersAny(new String[] {"X25519MLKEM768"}, new String[0]));
    }

    @Test
    public void knownPostQuantumGroupsCanBeReplaced() {
        String[] defaults = {"X25519MLKEM768", "SecP256r1MLKEM768", "SecP384r1MLKEM1024"};
        assertArrayEquals(defaults, SslParameterSupport.postQuantumNamedGroups(null));
        assertArrayEquals(new String[] {"NewGroup", "X25519MLKEM768"}, SslParameterSupport.postQuantumNamedGroups("NewGroup, X25519MLKEM768"));
        assertEquals(0, SslParameterSupport.postQuantumNamedGroups("").length);
        assertEquals(0, SslParameterSupport.postQuantumNamedGroups(" , ").length);
        assertEquals("org.apache.activemq.ssl.PostQuantumNamedGroups", SslParameterSupport.POST_QUANTUM_NAMED_GROUPS_PROPERTY);
        assertArrayEquals(defaults, SslParameterSupport.getPostQuantumNamedGroups());
    }

    @Test
    public void postQuantumGroupsTheJdkLacksAreReported() {
        assertEquals(0, SslParameterSupport.unavailablePostQuantumGroups(null).length);
        assertEquals(0, SslParameterSupport.unavailablePostQuantumGroups(new String[] {"x25519", "secp256r1"}).length);
        String[] mixed = {"x25519mlkem768", "x25519", " SecP256r1MLKEM768"};
        if (HYBRID_GROUP) {
            assertEquals(0, SslParameterSupport.unavailablePostQuantumGroups(mixed).length);
        } else {
            assertArrayEquals(new String[] {"x25519mlkem768", "SecP256r1MLKEM768"}, SslParameterSupport.unavailablePostQuantumGroups(mixed));
        }
    }

    @Test
    public void namedGroupsOfOnlyPostQuantumGroupsNeedTheJdkToOfferThem() throws Exception {
        String[] postQuantumOnly = {"X25519MLKEM768", "SecP256r1MLKEM768"};
        String[] mixed = {"X25519MLKEM768", "x25519"};
        if (HYBRID_GROUP) {
            var parameters = new SSLParameters();
            assertTrue(SslParameterSupport.apply(parameters, postQuantumOnly, null, false));
            assertArrayEquals(new String[] {"TLSv1.3"}, parameters.getProtocols());
        } else {
            var thrown = assertThrows(IllegalStateException.class,
                    () -> SslParameterSupport.apply(new SSLParameters(), postQuantumOnly, null, false));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("are all post-quantum groups"));
        }
        if (NAMED_GROUPS) {
            var parameters = new SSLParameters();
            assertTrue(SslParameterSupport.apply(parameters, mixed, null, false));
            assertArrayEquals(mixed, read(parameters, "getNamedGroups"));
            assertNull(parameters.getProtocols());
        }
    }

    @Test
    public void nothingRequestedChangesNothing() {
        var parameters = new SSLParameters();
        assertFalse(SslParameterSupport.apply(parameters, null, null, false));
        assertFalse(SslParameterSupport.apply(parameters, new String[0], new String[0], false));
    }

    @Test
    public void requireAndNamedGroupsTogetherAreRejectedOnEveryJdk() {
        var thrown = assertThrows(IllegalArgumentException.class,
                () -> SslParameterSupport.apply(new SSLParameters(), new String[] {"x25519"}, null, true));
        assertTrue(thrown.getMessage(), thrown.getMessage().contains("cannot both be set"));
    }

    @Test
    public void namedGroups() throws Exception {
        var parameters = new SSLParameters();
        String[] groups = {"x25519", "secp384r1"};
        if (NAMED_GROUPS) {
            assertTrue(SslParameterSupport.apply(parameters, groups, null, false));
            assertArrayEquals(groups, read(parameters, "getNamedGroups"));
        } else {
            var thrown = assertThrows(IllegalStateException.class, () -> SslParameterSupport.apply(parameters, groups, null, false));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("SSLParameters.setNamedGroups"));
        }
    }

    @Test
    public void entriesAreTrimmedAndBlankOnesDropped() throws Exception {
        assertArrayEquals(new String[] {"x25519", "secp384r1"}, SslParameterSupport.trim(new String[] {" x25519", "", "secp384r1 ", null}));
        assertNull(SslParameterSupport.trim(null));
        assertNull(SslParameterSupport.trim(new String[] {" ", ""}));

        var parameters = new SSLParameters();
        assertFalse(SslParameterSupport.apply(parameters, new String[] {" "}, new String[] {""}, false));
        if (NAMED_GROUPS && SIGNATURE_SCHEMES) {
            assertTrue(SslParameterSupport.apply(parameters, new String[] {" x25519", "secp384r1 "}, new String[] {" ed25519"}, false));
            assertArrayEquals(new String[] {"x25519", "secp384r1"}, read(parameters, "getNamedGroups"));
            assertArrayEquals(new String[] {"ed25519"}, read(parameters, "getSignatureSchemes"));
        }
    }

    @Test
    public void signatureSchemes() throws Exception {
        var parameters = new SSLParameters();
        String[] schemes = {"ed25519", "rsa_pss_rsae_sha256"};
        if (SIGNATURE_SCHEMES) {
            assertTrue(SslParameterSupport.apply(parameters, null, schemes, false));
            assertArrayEquals(schemes, read(parameters, "getSignatureSchemes"));
        } else {
            var thrown = assertThrows(IllegalStateException.class, () -> SslParameterSupport.apply(parameters, null, schemes, false));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("SSLParameters.setSignatureSchemes"));
        }
    }

    @Test
    public void requirePostQuantumKeyExchange() throws Exception {
        var parameters = new SSLParameters();
        if (HYBRID_GROUP) {
            assertTrue(SslParameterSupport.apply(parameters, null, null, true));
            assertArrayEquals(SslParameterSupport.getPostQuantumNamedGroups(), read(parameters, "getNamedGroups"));
            assertArrayEquals(new String[] {"TLSv1.3"}, parameters.getProtocols());

            var tls12Only = new SSLParameters(null, new String[] {"TLSv1.2"});
            var refused = assertThrows(IllegalStateException.class, () -> SslParameterSupport.apply(tls12Only, null, null, true));
            assertTrue(refused.getMessage(), refused.getMessage().contains("needs TLSv1.3"));
        } else {
            var thrown = assertThrows(IllegalStateException.class, () -> SslParameterSupport.apply(parameters, null, null, true));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("X25519MLKEM768"));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("Java " + Runtime.version()));
        }
    }

    @Test
    public void onlyPostQuantumGroupsLeaveOnlyTls13() {
        String[] tls13 = {"TLSv1.3"};
        String[] both = {"TLSv1.2", "TLSv1.3"};
        String[] postQuantumOnly = {"X25519MLKEM768", " secp256r1mlkem768"};
        assertArrayEquals(tls13, SslParameterSupport.protocols(null, null, true));
        assertArrayEquals(tls13, SslParameterSupport.protocols(both, null, true));
        assertArrayEquals(tls13, SslParameterSupport.protocols(null, postQuantumOnly, false));
        assertArrayEquals(tls13, SslParameterSupport.protocols(both, postQuantumOnly, false));

        var required = assertThrows(IllegalStateException.class,
                () -> SslParameterSupport.protocols(new String[] {"TLSv1.2"}, null, true));
        assertTrue(required.getMessage(), required.getMessage().contains("requirePostQuantumKeyExchange needs TLSv1.3"));
        assertTrue(required.getMessage(), required.getMessage().contains("[TLSv1.2]"));
        var listed = assertThrows(IllegalStateException.class,
                () -> SslParameterSupport.protocols(new String[] {"TLSv1.2"}, postQuantumOnly, false));
        assertTrue(listed.getMessage(), listed.getMessage().contains("are all post-quantum groups and need TLSv1.3"));
    }

    @Test
    public void aClassicalGroupLeavesTheProtocolsAlone() {
        String[] both = {"TLSv1.2", "TLSv1.3"};
        assertNull(SslParameterSupport.protocols(null, null, false));
        assertSame(both, SslParameterSupport.protocols(both, null, false));
        assertSame(both, SslParameterSupport.protocols(both, new String[] {"X25519MLKEM768", "x25519"}, false));
        assertNull(SslParameterSupport.protocols(null, new String[] {"x25519"}, false));
    }

    @Test
    public void handshakeFailureNamesTheGroupsOfTheConnection() {
        var alert = new SSLHandshakeException("Received fatal alert: handshake_failure");

        var limited = SslParameterSupport.handshakeFailure(alert, "ssl://broker:61617", new String[] {"x25519"}, false);
        assertSame(alert, limited.getCause());
        assertEquals("TLS handshake with ssl://broker:61617 failed: Received fatal alert: handshake_failure. "
            + "The peer may not support the TLS named groups [x25519] of this connection", limited.getMessage());

        var version = new SSLHandshakeException("(protocol_version) Received fatal alert: protocol_version");
        var required = SslParameterSupport.handshakeFailure(version, "ssl://broker:61617", null, true);
        assertTrue(required.getMessage(), required.getMessage().contains("may not support TLSv1.3 or the TLS named groups [X25519MLKEM768, "));
        assertTrue(required.getMessage(), required.getMessage().endsWith("of this connection (requirePostQuantumKeyExchange)"));
    }

    @Test
    public void handshakeFailureWithoutSettingsNamesAJdkWithoutPostQuantumGroups() {
        var alert = new SSLProtocolException("(unexpected_message) Received fatal alert: unexpected_message");
        var described = SslParameterSupport.handshakeFailure(alert, "ssl://broker:61617", null, false);
        if (HYBRID_GROUP) {
            assertSame(alert, described);
        } else {
            assertSame(alert, described.getCause());
            assertTrue(described.getMessage(), described.getMessage().startsWith(
                "TLS handshake with ssl://broker:61617 failed: (unexpected_message) Received fatal alert: unexpected_message. "
                + "The peer may require post-quantum key exchange, which Java " + Runtime.version() + " does not offer"));
        }

        // other alerts have too many causes to point at the key exchange
        var version = new SSLHandshakeException("(protocol_version) Received fatal alert: protocol_version");
        assertSame(version, SslParameterSupport.handshakeFailure(version, "ssl://broker:61617", null, false));
        var suites = new SSLHandshakeException("Received fatal alert: handshake_failure");
        assertSame(suites, SslParameterSupport.handshakeFailure(suites, "ssl://broker:61617", null, false));
    }

    @Test
    public void handshakeFailureWithAnotherCauseIsLeftAlone() {
        String[] groups = {"x25519"};
        IOException[] unrelated = {
            new SSLHandshakeException("PKIX path building failed: unable to find valid certification path to requested target"),
            new SSLHandshakeException("(certificate_unknown) Received fatal alert: certificate_unknown"),
            new SSLHandshakeException("(bad_certificate) Received fatal alert: bad_certificate"),
            new SSLHandshakeException("Remote host terminated the handshake"),
            new SocketException("Connection reset"),
            new SocketTimeoutException("Read timed out"),
            new EOFException("closed")};
        for (IOException failure : unrelated) {
            assertSame(failure.getMessage(), failure, SslParameterSupport.handshakeFailure(failure, "ssl://broker:61617", groups, false));
            assertSame(failure.getMessage(), failure, SslParameterSupport.handshakeFailure(failure, "ssl://broker:61617", null, true));
            assertSame(failure.getMessage(), failure, SslParameterSupport.handshakeFailure(failure, "ssl://broker:61617", null, false));
        }
    }

    @Test
    public void namedGroupMismatchIsFoundInTheCauses() {
        var local = new SSLProtocolException("(unexpected_message) No common named group");
        assertTrue(SslParameterSupport.isNamedGroupMismatch(new IllegalStateException("Could not start", local)));
        assertFalse(SslParameterSupport.isNamedGroupMismatch(new SSLHandshakeException("Received fatal alert: handshake_failure")));
        assertFalse(SslParameterSupport.isNamedGroupMismatch(null));
    }

    @Test
    public void effectiveNamedGroupsDescribeWhatWillBeRequested() {
        assertNull(SslParameterSupport.effectiveNamedGroups(null, false));
        assertArrayEquals(new String[] {"x25519"}, SslParameterSupport.effectiveNamedGroups(new String[] {"x25519"}, false));
        assertArrayEquals(SslParameterSupport.getPostQuantumNamedGroups(), SslParameterSupport.effectiveNamedGroups(null, true));
        assertEquals("X25519MLKEM768", SslParameterSupport.getPostQuantumNamedGroups()[0]);
    }

    private static boolean hasMethod(String name) {
        return Arrays.stream(SSLParameters.class.getMethods()).anyMatch(method -> method.getName().equals(name));
    }

    private static boolean offersHybridGroup() {
        if (!NAMED_GROUPS) {
            return false;
        }
        try {
            var context = SSLContext.getInstance("TLS");
            context.init(null, null, null);
            return Arrays.asList(read(context.getSupportedSSLParameters(), "getNamedGroups")).contains("X25519MLKEM768");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static String[] read(SSLParameters parameters, String getter) throws Exception {
        return (String[]) SSLParameters.class.getMethod(getter).invoke(parameters);
    }
}
