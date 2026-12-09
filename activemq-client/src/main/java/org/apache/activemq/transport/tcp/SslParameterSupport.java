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

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies the TLS key exchange and signature settings of the ssl transports
 * ({@code namedGroups}, {@code signatureSchemes},
 * {@code requirePostQuantumKeyExchange}) to an {@link SSLParameters}.
 *
 * <p>What the running JDK can do is found by asking it, not by its version,
 * so a JDK update that adds the hybrid groups of JEP 527 is picked up as is.
 * A request the JDK cannot honour fails fast rather than failing every
 * handshake later with an unhelpful alert.
 *
 * <p>The group names treated as post-quantum can be replaced with the system
 * property {@value #POST_QUANTUM_NAMED_GROUPS_PROPERTY}, a comma separated list
 * in preference order, for a JDK that names them differently or adds new ones.
 * An empty value leaves none, which turns the check of namedGroups off.
 */
public final class SslParameterSupport {

    private static final Logger LOG = LoggerFactory.getLogger(SslParameterSupport.class);

    public static final String POST_QUANTUM_NAMED_GROUPS_PROPERTY = "org.apache.activemq.ssl.PostQuantumNamedGroups";

    /** the hybrid key exchange groups of JEP 527, in preference order */
    private static final String[] DEFAULT_POST_QUANTUM_NAMED_GROUPS = {"X25519MLKEM768", "SecP256r1MLKEM768", "SecP384r1MLKEM1024"};

    private static final String[] POST_QUANTUM_NAMED_GROUPS =
        postQuantumNamedGroups(System.getProperty(POST_QUANTUM_NAMED_GROUPS_PROPERTY));

    private static final String TLS_1_3 = "TLSv1.3";

    // what the JDK says on the side that finds no shared group
    private static final String NO_COMMON_NAMED_GROUP = "no common named group";

    // the alert of a JDK peer that finds no shared group
    private static final String NAMED_GROUP_ALERT = "unexpected_message";

    private static final List<String> NEGOTIATION_ALERTS =
        List.of("handshake_failure", NAMED_GROUP_ALERT, "protocol_version", "insufficient_security");

    // not in Java 17, which this module compiles for
    private static final MethodHandle SET_NAMED_GROUPS = find("setNamedGroups", MethodType.methodType(void.class, String[].class));
    private static final MethodHandle GET_NAMED_GROUPS = find("getNamedGroups", MethodType.methodType(String[].class));
    private static final MethodHandle SET_SIGNATURE_SCHEMES = find("setSignatureSchemes", MethodType.methodType(void.class, String[].class));

    /**
     * Checked on first use only, and never through SSLContext.getDefault():
     * initialising the JVM default context here would freeze the javax.net.ssl
     * system properties before an application has set them.
     */
    private static final class HybridGroups {
        static final boolean SUPPORTED = detect();

        private static boolean detect() {
            if (SET_NAMED_GROUPS == null || GET_NAMED_GROUPS == null) {
                return false;
            }
            try {
                SSLContext probe = SSLContext.getInstance("TLS");
                // no trust managers, so the default trust store is not read for this
                probe.init(null, new TrustManager[0], null);
                return offersAny((String[]) GET_NAMED_GROUPS.invokeExact(probe.getSupportedSSLParameters()), POST_QUANTUM_NAMED_GROUPS);
            } catch (Throwable e) {
                LOG.debug("Could not read the TLS named groups of {}, post-quantum key exchange is taken as not available", runtime(), e);
                return false;
            }
        }
    }

    private SslParameterSupport() {
    }

    /** whether this JDK can restrict key exchange to the post-quantum hybrid groups */
    public static boolean isPostQuantumKeyExchangeAvailable() {
        return HybridGroups.SUPPORTED;
    }

    /** the group names treated as post-quantum, in preference order */
    public static String[] getPostQuantumNamedGroups() {
        return POST_QUANTUM_NAMED_GROUPS.clone();
    }

    /**
     * The entries of a namedGroups setting that are post-quantum groups this JDK
     * does not offer. The JDK ignores them, so the other entries are what is left.
     *
     * @return the entries, empty when there are none
     */
    public static String[] unavailablePostQuantumGroups(String[] namedGroups) {
        String[] groups = trim(namedGroups);
        if (groups == null) {
            return new String[0];
        }
        String[] postQuantum = Arrays.stream(groups).filter(SslParameterSupport::isPostQuantumGroup).toArray(String[]::new);
        return postQuantum.length == 0 || HybridGroups.SUPPORTED ? new String[0] : postQuantum;
    }

    /** whether this JDK can apply named groups */
    public static boolean isNamedGroupsAvailable() {
        return SET_NAMED_GROUPS != null;
    }

    /** whether this JDK can apply signature schemes */
    public static boolean isSignatureSchemesAvailable() {
        return SET_SIGNATURE_SCHEMES != null;
    }

    /** whether any of the three settings asks for a change, so a caller can skip reading the parameters */
    public static boolean isRequested(String[] namedGroups, String[] signatureSchemes, boolean requirePostQuantumKeyExchange) {
        return requirePostQuantumKeyExchange || isSet(namedGroups) || isSet(signatureSchemes);
    }

    /**
     * Validates the combination and sets the requested groups and schemes on the parameters.
     *
     * @return true when the parameters were changed
     * @throws IllegalArgumentException when requirePostQuantumKeyExchange and namedGroups are both set
     * @throws IllegalStateException when this JDK cannot honour a request, namedGroups lists only
     *         post-quantum groups this JDK does not offer, or only post-quantum groups are left and
     *         the parameters do not allow TLSv1.3
     */
    public static boolean apply(SSLParameters parameters, String[] namedGroups, String[] signatureSchemes, boolean requirePostQuantumKeyExchange) {
        checkCombination(namedGroups, requirePostQuantumKeyExchange);
        if (requirePostQuantumKeyExchange && !HybridGroups.SUPPORTED) {
            throw new IllegalStateException(POST_QUANTUM_NAMED_GROUPS.length == 0
                ? "requirePostQuantumKeyExchange needs post-quantum groups, " + POST_QUANTUM_NAMED_GROUPS_PROPERTY + " is empty"
                : "requirePostQuantumKeyExchange needs a JDK whose TLS offers one of "
                    + Arrays.toString(POST_QUANTUM_NAMED_GROUPS) + ", " + runtime() + " does not" + namedGroupsProperty());
        }
        boolean changed = false;
        String[] groups = effectiveNamedGroups(namedGroups, requirePostQuantumKeyExchange);
        if (groups != null) {
            if (!requirePostQuantumKeyExchange && unavailablePostQuantumGroups(groups).length == groups.length) {
                throw new IllegalStateException("namedGroups " + Arrays.toString(groups) + " are all post-quantum groups, "
                    + runtime() + " does not offer them" + namedGroupsProperty());
            }
            parameters.setProtocols(protocols(parameters.getProtocols(), namedGroups, requirePostQuantumKeyExchange));
            set(SET_NAMED_GROUPS, "namedGroups", parameters, groups);
            changed = true;
        }
        String[] schemes = trim(signatureSchemes);
        if (schemes != null) {
            set(SET_SIGNATURE_SCHEMES, "signatureSchemes", parameters, schemes);
            changed = true;
        }
        return changed;
    }

    /** the groups a connection will request: the explicit list, the post-quantum list, or null for the JDK default */
    public static String[] effectiveNamedGroups(String[] namedGroups, boolean requirePostQuantumKeyExchange) {
        if (requirePostQuantumKeyExchange) {
            return getPostQuantumNamedGroups();
        }
        return trim(namedGroups);
    }

    /**
     * The entries without surrounding white space and without blank ones. The JDK
     * drops a name it does not know, such as one with a space left after the comma.
     *
     * @return a new array, or null when nothing is left
     */
    public static String[] trim(String[] values) {
        if (values == null) {
            return null;
        }
        String[] trimmed = Arrays.stream(values).filter(Objects::nonNull).map(String::trim)
            .filter(value -> !value.isEmpty()).toArray(String[]::new);
        return trimmed.length > 0 ? trimmed : null;
    }

    /** whether the settings leave only post-quantum groups, by the switch or by a list made of nothing else */
    public static boolean isPostQuantumOnly(String[] namedGroups, boolean requirePostQuantumKeyExchange) {
        if (requirePostQuantumKeyExchange) {
            return true;
        }
        String[] groups = trim(namedGroups);
        return groups != null && Arrays.stream(groups).allMatch(SslParameterSupport::isPostQuantumGroup);
    }

    /**
     * The protocols to enable with these settings. The hybrid groups exist in TLSv1.3
     * only and an earlier protocol would use a classical key exchange, so when only
     * post-quantum groups are left TLSv1.3 is the one protocol.
     *
     * @param enabledProtocols the protocols enabled so far, or null for the JDK default
     * @return enabledProtocols as given when a classical group is allowed
     * @throws IllegalStateException when TLSv1.3 is needed and not among them
     */
    public static String[] protocols(String[] enabledProtocols, String[] namedGroups, boolean requirePostQuantumKeyExchange) {
        if (!isPostQuantumOnly(namedGroups, requirePostQuantumKeyExchange)) {
            return enabledProtocols;
        }
        if (enabledProtocols != null && !Arrays.asList(enabledProtocols).contains(TLS_1_3)) {
            throw new IllegalStateException((requirePostQuantumKeyExchange ? "requirePostQuantumKeyExchange needs "
                : "namedGroups " + Arrays.toString(trim(namedGroups)) + " are all post-quantum groups and need ")
                + TLS_1_3 + ", the enabled protocols are " + Arrays.toString(enabledProtocols));
        }
        return new String[] {TLS_1_3};
    }

    /** whether a handshake failed because the two sides share no named group, which the accepting side finds out */
    public static boolean isNamedGroupMismatch(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            String message = cause.getMessage();
            if (message != null && message.toLowerCase(Locale.ROOT).contains(NO_COMMON_NAMED_GROUP)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Adds what may explain the handshake failure of a connecting side: its named
     * group settings, or with none of them a JDK without the post-quantum groups
     * when the alert is the one a peer sends for no shared group. That alert does
     * not say so.
     *
     * @return the failure itself when neither can have caused it, such as a
     *         certificate that is not trusted, a socket error or a peer that only
     *         closed the connection
     */
    public static IOException handshakeFailure(IOException failure, String peer, String[] namedGroups, boolean requirePostQuantumKeyExchange) {
        if (!isNegotiationFailure(failure)) {
            return failure;
        }
        String[] groups = effectiveNamedGroups(namedGroups, requirePostQuantumKeyExchange);
        StringBuilder message = new StringBuilder("TLS handshake with ").append(peer).append(" failed: ")
            .append(failure.getMessage());
        if (groups != null) {
            message.append(isPostQuantumOnly(namedGroups, requirePostQuantumKeyExchange)
                    ? ". The peer may not support " + TLS_1_3 + " or the " : ". The peer may not support the ")
                .append("TLS named groups ").append(Arrays.toString(groups)).append(" of this connection");
            if (requirePostQuantumKeyExchange) {
                message.append(" (requirePostQuantumKeyExchange)");
            }
        } else if (isAlert(failure, List.of(NAMED_GROUP_ALERT)) && !HybridGroups.SUPPORTED) {
            message.append(". The peer may require post-quantum key exchange, which ").append(runtime())
                .append(" does not offer").append(namedGroupsProperty());
        } else {
            return failure;
        }
        IOException described = new SSLHandshakeException(message.toString());
        described.initCause(failure);
        return described;
    }

    // what a peer that cannot agree on a group or a protocol version answers with
    private static boolean isNegotiationFailure(IOException failure) {
        return isAlert(failure, NEGOTIATION_ALERTS);
    }

    private static boolean isAlert(IOException failure, List<String> alerts) {
        String message = failure.getMessage();
        if (!(failure instanceof SSLException) || message == null) {
            return false;
        }
        return alerts.stream().anyMatch(alert -> message.contains("Received fatal alert: " + alert));
    }

    static String[] postQuantumNamedGroups(String configured) {
        if (configured == null) {
            return DEFAULT_POST_QUANTUM_NAMED_GROUPS.clone();
        }
        String[] groups = trim(configured.split(","));
        return groups != null ? groups : new String[0];
    }

    static boolean offersAny(String[] supportedNamedGroups, String[] postQuantumNamedGroups) {
        return supportedNamedGroups != null && Arrays.stream(supportedNamedGroups)
            .anyMatch(supported -> contains(postQuantumNamedGroups, supported));
    }

    private static boolean isPostQuantumGroup(String namedGroup) {
        return contains(POST_QUANTUM_NAMED_GROUPS, namedGroup);
    }

    // the JDK matches group names without regard to case
    private static boolean contains(String[] namedGroups, String namedGroup) {
        return Arrays.stream(namedGroups).anyMatch(namedGroup::equalsIgnoreCase);
    }

    static void checkCombination(String[] namedGroups, boolean requirePostQuantumKeyExchange) {
        if (requirePostQuantumKeyExchange && isSet(namedGroups)) {
            throw new IllegalArgumentException("requirePostQuantumKeyExchange and namedGroups cannot both be set");
        }
    }

    static boolean isSet(String[] values) {
        return trim(values) != null;
    }

    private static void set(MethodHandle setter, String option, SSLParameters parameters, String[] values) {
        if (setter == null) {
            throw new IllegalStateException(option + " needs a JDK with SSLParameters." + setterName(option) + ", "
                + runtime() + " has none");
        }
        try {
            setter.invokeExact(parameters, values);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("Could not apply " + option, e);
        }
    }

    private static String setterName(String option) {
        return "set" + Character.toUpperCase(option.charAt(0)) + option.substring(1);
    }

    private static String runtime() {
        return "Java " + Runtime.version();
    }

    // the supported groups follow this property when it is set
    private static String namedGroupsProperty() {
        String configured = System.getProperty("jdk.tls.namedGroups");
        return configured != null ? " (jdk.tls.namedGroups=" + configured + ")" : "";
    }

    private static MethodHandle find(String name, MethodType type) {
        try {
            return MethodHandles.publicLookup().findVirtual(SSLParameters.class, name, type);
        } catch (ReflectiveOperationException e) {
            return null;
        }
    }
}
