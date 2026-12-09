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
package org.apache.activemq.transport;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

import org.apache.activemq.broker.SslContext;
import org.apache.activemq.transport.http.BlockingQueueTransport;
import org.apache.activemq.transport.tcp.SslParameterSupport;
import org.apache.activemq.util.IntrospectionSupport;
import org.eclipse.jetty.server.Connector;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.SecureRequestCustomizer;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.ssl.SslContextFactory;

public class SecureSocketConnectorFactory extends SocketConnectorFactory {

    private String keyPassword = System.getProperty("javax.net.ssl.keyPassword");
    private String keyStorePassword = System.getProperty("javax.net.ssl.keyStorePassword");
    private String keyStore = System.getProperty("javax.net.ssl.keyStore");
    private String trustStorePassword = System.getProperty("javax.net.ssl.trustStorePassword");
    private String trustStore = System.getProperty("javax.net.ssl.trustStore");
    private boolean needClientAuth;
    private boolean wantClientAuth;
    // Nullable so we can distinguish "not configured on this connector" (fall back to the legacy
    // jetty.ssl.* system property, else Jetty's default) from an explicit true/false.
    private Boolean sniHostCheck;
    private Boolean sniRequired;
    private String keyStoreType;
    private String secureRandomCertficateAlgorithm;
    private String trustCertificateAlgorithm;
    private String keyCertificateAlgorithm;
    private String protocol;
    private String auth;
    private String[] namedGroups;
    private String[] signatureSchemes;
    private boolean requirePostQuantumKeyExchange;

    private SslContext context;
    private SslContextFactory.Server contextFactory;

    public SecureSocketConnectorFactory() {

    }
    public SecureSocketConnectorFactory(SslContext context) {
        this.context = context;
    }

    public SecureSocketConnectorFactory(SslContextFactory.Server contextFactory) {
        this.contextFactory = contextFactory;
    }

    @Override
    public Connector createConnector(Server server) throws Exception {
        if (getTransportOptions() != null) {
            IntrospectionSupport.setProperties(this, getTransportOptions());
        }

        SSLContext sslContext = context == null ? null : context.getSSLContext();

        // Get a reference to the current ssl context factory...

        // fail at connector start, not on the first handshake, when this JDK cannot honour the request
        SslParameterSupport.apply(new SSLParameters(), namedGroups, signatureSchemes, requirePostQuantumKeyExchange);

        SslContextFactory.Server factory;
        if (contextFactory == null) {
            factory = new NamedGroupsSslContextFactory();
            if (context != null) {
                // Should not be using this method since it does not use all of the values
                // from the passed SslContext instance.....
                factory.setSslContext(sslContext);

            } else {
                if (keyStore != null) {
                    factory.setKeyStorePath(keyStore);
                }
                if (keyStorePassword != null) {
                    factory.setKeyStorePassword(keyStorePassword);
                }
                // Apply the key (key-manager) password when it differs from the keystore password.
                // When not set, Jetty falls back to the keystore password automatically.
                if (keyPassword != null) {
                    factory.setKeyManagerPassword(keyPassword);
                }
                if (keyStoreType != null) {
                    factory.setKeyStoreType(keyStoreType);
                }
                if (secureRandomCertficateAlgorithm != null) {
                    factory.setSecureRandomAlgorithm(secureRandomCertficateAlgorithm);
                }
                if (keyCertificateAlgorithm != null) {
                    factory.setKeyManagerFactoryAlgorithm(keyCertificateAlgorithm);
                }
                if (trustCertificateAlgorithm != null) {
                    factory.setTrustManagerFactoryAlgorithm(trustCertificateAlgorithm);
                }
                if (protocol != null) {
                    factory.setProtocol(protocol);
                }
                if (trustStore != null) {
                    setTrustStore(factory, trustStore);
                }
                if (trustStorePassword != null) {
                    factory.setTrustStorePassword(trustStorePassword);
                }
            }
            factory.setNeedClientAuth(needClientAuth);
            factory.setWantClientAuth(wantClientAuth);
        } else {
            factory = contextFactory;
        }

        // SNI required: the per-connector option (transport.sniRequired) takes precedence over the
        // legacy jetty.ssl.sniRequired system property.
        Boolean effectiveSniRequired = resolveSniOption(sniRequired, "jetty.ssl.sniRequired");
        if (effectiveSniRequired != null) {
            factory.setSniRequired(effectiveSniRequired);
        }

        // SNI host check: the per-connector option (transport.sniHostCheck) takes precedence over the
        // legacy jetty.ssl.sniHostCheck system property. When neither is set the connector keeps its
        // default behavior (no SecureRequestCustomizer override installed). The configured value is
        // honored as-is (previously it was always forced to false when the property was present).
        Boolean effectiveSniHostCheck = resolveSniOption(sniHostCheck, "jetty.ssl.sniHostCheck");
        HttpConnectionFactory httpConnectionFactory = null;
        if (effectiveSniHostCheck != null) {
            HttpConfiguration httpConfig = new HttpConfiguration();
            SecureRequestCustomizer customizer = new SecureRequestCustomizer();
            customizer.setSniHostCheck(effectiveSniHostCheck);
            httpConfig.addCustomizer(customizer);
            httpConnectionFactory =  new HttpConnectionFactory(httpConfig);
        }

        if ("KRB".equals(auth) || "BOTH".equals(auth)
            && Server.getVersion().startsWith("8")) {
            //return new Krb5AndCertsSslSocketConnector(factory, auth);
            return null;
        } else {
            ServerConnector connector = null;
            if(httpConnectionFactory == null) {
                connector = new ServerConnector(server, factory);
            } else {
                connector = new ServerConnector(server, factory, httpConnectionFactory);
            }

            server.setStopTimeout(30_000L);
            connector.setShutdownIdleTimeout(SHUTDOWN_IDLE_TIMEOUT_MS);
            return connector;
        }
    }
    private void setTrustStore(SslContextFactory factory, String trustStore2) throws Exception {
        String mname = Server.getVersion().startsWith("8") ? "setTrustStore" : "setTrustStorePath";
        factory.getClass().getMethod(mname, String.class).invoke(factory, trustStore2);
    }

    /**
     * Resolves an SNI option, preferring the per-connector value (set from a transport.* option)
     * over the legacy JVM-wide system property. Returns {@code null} when neither is configured so
     * the caller can leave the connector at its default behavior.
     */
    private static Boolean resolveSniOption(Boolean connectorValue, String systemProperty) {
        if (connectorValue != null) {
            return connectorValue;
        }
        String sysValue = System.getProperty(systemProperty);
        if (sysValue != null && !sysValue.isBlank()) {
            return Boolean.valueOf(sysValue);
        }
        return null;
    }



    // Properties
    // --------------------------------------------------------------------------------

    public String getKeyStore() {
        return keyStore;
    }

    public void setKeyStore(String keyStore) {
        this.keyStore = keyStore;
    }

    public String getKeyPassword() {
        return keyPassword;
    }

    public void setKeyPassword(String keyPassword) {
        this.keyPassword = keyPassword;
    }

    public String getKeyStoreType() {
        return keyStoreType;
    }

    public void setKeyStoreType(String keyStoreType) {
        this.keyStoreType = keyStoreType;
    }

    public String getKeyStorePassword() {
        return keyStorePassword;
    }

    public void setKeyStorePassword(String keyStorePassword) {
        this.keyStorePassword = keyStorePassword;
    }

    public String getProtocol() {
        return protocol;
    }

    public void setProtocol(String protocol) {
        this.protocol = protocol;
    }

    public String getSecureRandomCertficateAlgorithm() {
        return secureRandomCertficateAlgorithm;
    }

    public void setSecureRandomCertficateAlgorithm(String secureRandomCertficateAlgorithm) {
        this.secureRandomCertficateAlgorithm = secureRandomCertficateAlgorithm;
    }

    public String getKeyCertificateAlgorithm() {
        return keyCertificateAlgorithm;
    }

    public void setKeyCertificateAlgorithm(String keyCertificateAlgorithm) {
        this.keyCertificateAlgorithm = keyCertificateAlgorithm;
    }

    public String getTrustCertificateAlgorithm() {
        return trustCertificateAlgorithm;
    }

    public void setTrustCertificateAlgorithm(String trustCertificateAlgorithm) {
        this.trustCertificateAlgorithm = trustCertificateAlgorithm;
    }

    /**
     * @return the auth
     */
    public String getAuth() {
        return auth;
    }

    /**
     * @param auth the auth to set
     */
    public void setAuth(String auth) {
        this.auth = auth;
    }

    public boolean isWantClientAuth() {
        return wantClientAuth;
    }

    public void setWantClientAuth(boolean wantClientAuth) {
        this.wantClientAuth = wantClientAuth;
    }

    public boolean isNeedClientAuth() {
        return needClientAuth;
    }

    public void setNeedClientAuth(boolean needClientAuth) {
        this.needClientAuth = needClientAuth;
    }

    public Boolean getSniHostCheck() {
        return sniHostCheck;
    }

    /**
     * Per-connector override for TLS SNI host checking (transport.sniHostCheck). When unset the
     * legacy jetty.ssl.sniHostCheck system property is consulted, otherwise the connector default
     * applies. {@code true} enforces that the request host matches the served certificate;
     * {@code false} disables the check for clients connecting by IP or with a non-matching cert.
     */
    public void setSniHostCheck(Boolean sniHostCheck) {
        this.sniHostCheck = sniHostCheck;
    }

    public Boolean getSniRequired() {
        return sniRequired;
    }

    /**
     * Per-connector override for requiring TLS SNI (transport.sniRequired). When unset the legacy
     * jetty.ssl.sniRequired system property is consulted, otherwise the connector default applies.
     */
    public void setSniRequired(Boolean sniRequired) {
        this.sniRequired = sniRequired;
    }

    public String getTrustStore() {
        return trustStore;
    }

    public void setTrustStore(String trustStore) {
        this.trustStore = trustStore;
    }

    public String getTrustStorePassword() {
        return trustStorePassword;
    }

    public void setTrustStorePassword(String trustStorePassword) {
        this.trustStorePassword = trustStorePassword;
    }

    public String[] getNamedGroups() {
        return namedGroups;
    }

    /**
     * TLS named groups (key exchange algorithms) to offer, in preference order,
     * for example {@code X25519MLKEM768,x25519}. Not available on Java 17.
     */
    public void setNamedGroups(String[] namedGroups) {
        this.namedGroups = namedGroups;
    }

    public String[] getSignatureSchemes() {
        return signatureSchemes;
    }

    /** TLS signature schemes to offer, in preference order. Not available on Java 17. */
    public void setSignatureSchemes(String[] signatureSchemes) {
        this.signatureSchemes = signatureSchemes;
    }

    public boolean isRequirePostQuantumKeyExchange() {
        return requirePostQuantumKeyExchange;
    }

    /**
     * Offer only the post-quantum hybrid key exchange groups of TLS 1.3, so a
     * peer without them is refused. Needs a JDK whose TLS has these groups,
     * Java 25.0.5 and later today.
     */
    public void setRequirePostQuantumKeyExchange(boolean requirePostQuantumKeyExchange) {
        this.requirePostQuantumKeyExchange = requirePostQuantumKeyExchange;
    }

    /** Jetty applies these parameters to every engine it creates for the connector. */
    private final class NamedGroupsSslContextFactory extends SslContextFactory.Server {
        @Override
        public SSLParameters customize(SSLParameters sslParams) {
            SSLParameters customized = super.customize(sslParams);
            SslParameterSupport.apply(customized, namedGroups, signatureSchemes, requirePostQuantumKeyExchange);
            return customized;
        }
    }
}
