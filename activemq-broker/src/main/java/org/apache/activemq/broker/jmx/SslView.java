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
package org.apache.activemq.broker.jmx;

import java.net.URI;
import java.net.URISyntaxException;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import javax.net.ssl.ExtendedSSLSession;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIServerName;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.X509KeyManager;

import org.apache.activemq.broker.CompatibleSslContext;
import org.apache.activemq.broker.Connection;
import org.apache.activemq.broker.Connector;
import org.apache.activemq.broker.DefaultSslContext;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportServerSupport;
import org.apache.activemq.transport.tcp.SslParameterSupport;
import org.apache.activemq.util.IntrospectionSupport;
import org.apache.activemq.util.URISupport;

/**
 * Finds what the connection and connector MBeans show about TLS. Nothing here
 * binds a stopped connector or waits for a handshake.
 */
final class SslView {

    private static final String[] KEY_TYPES = {"RSA", "EC", "EdDSA", "RSASSA-PSS", "DSA"};

    private SslView() {
    }

    /** the session of a completed handshake, or null */
    static SSLSession session(Connection connection) {
        Transport transport = connection instanceof TransportConnection transportConnection ? transportConnection.getTransport() : null;
        return transport != null ? transport.narrow(SSLSession.class) : null;
    }

    static X509Certificate clientCertificate(Connection connection) {
        SSLSession session = session(connection);
        try {
            return session != null && session.getPeerCertificates()[0] instanceof X509Certificate certificate ? certificate : null;
        } catch (SSLPeerUnverifiedException e) {
            return null;
        }
    }

    static String requestedServerName(SSLSession session) {
        try {
            if (session instanceof ExtendedSSLSession extended) {
                for (SNIServerName name : extended.getRequestedServerNames()) {
                    if (name instanceof SNIHostName hostName) {
                        return hostName.getAsciiName();
                    }
                }
            }
        } catch (UnsupportedOperationException e) {
            // optional for a TLS provider
        }
        return null;
    }

    static String keyExchange(Connection connection) {
        SSLSession session = session(connection);
        if (session == null) {
            return null;
        }
        // the post-quantum groups are for TLSv1.3 only
        return "TLSv1.3".equals(session.getProtocol()) ? SslParameterSupport.keyExchange(options(connection.getConnector())) : "classical";
    }

    /** the transport options of the connector URI, none for a connector without TLS, which ignores them */
    static Map<String, Object> options(Connector connector) {
        URI uri = connector.isSsl() ? connector.getUri() : null;
        if (uri == null) {
            return Map.of();
        }
        try {
            return IntrospectionSupport.extractProperties(new HashMap<>(URISupport.parseParameters(uri)), "transport.");
        } catch (URISyntaxException e) {
            return Map.of();
        }
    }

    static String clientCertificateMode(Connector connector) {
        TransportServerSupport server = server(connector);
        return server != null ? server.getClientCertificateMode() : null;
    }

    static Map<String, Integer> connectionCounts(Connector connector) {
        Map<String, Integer> counts = new TreeMap<>();
        if (connector.isSsl() && connector instanceof TransportConnector transportConnector) {
            for (TransportConnection connection : transportConnector.getConnections()) {
                SSLSession session = session(connection);
                counts.merge(session != null ? session.getProtocol() : "unknown", 1, Integer::sum);
            }
        }
        return counts;
    }

    /**
     * An estimate: the earliest expiry of the certificates the connector seems to have.
     * Which one a client gets is decided in its handshake. They come from the key store
     * of the server or the key managers of the SslContext it was bound with, and when
     * neither tells, from the current connections.
     */
    static Long certificateExpiry(Connector connector) {
        if (!connector.isSsl() || !(connector instanceof TransportConnector transportConnector)) {
            return null;
        }
        TransportServerSupport server = server(connector);
        if (server == null) {
            return null;
        }
        List<X509Certificate> certificates = server.getServerCertificates();
        if (certificates.isEmpty()) {
            certificates = certificates(server.getSslContext());
        }
        if (certificates.isEmpty()) {
            certificates = new ArrayList<>();
            for (TransportConnection connection : transportConnector.getConnections()) {
                SSLSession session = session(connection);
                Certificate[] local = session != null ? session.getLocalCertificates() : null;
                if (local != null && local[0] instanceof X509Certificate certificate) {
                    certificates.add(certificate);
                }
            }
        }
        return certificates.stream().map(certificate -> certificate.getNotAfter().getTime()).min(Long::compare).orElse(null);
    }

    /** the certificate the key managers would choose for each type of key */
    private static List<X509Certificate> certificates(SslContext context) {
        KeyManager[] keyManagers = context instanceof CompatibleSslContext compatible ? compatible.getKeyManagersAsArray()
            : context instanceof DefaultSslContext simple ? simple.getKeyManagers() : null;
        List<X509Certificate> certificates = new ArrayList<>();
        for (KeyManager keyManager : keyManagers != null ? keyManagers : new KeyManager[0]) {
            if (keyManager instanceof X509KeyManager x509) {
                try {
                    for (String keyType : KEY_TYPES) {
                        String alias = x509.chooseServerAlias(keyType, null, null);
                        X509Certificate[] chain = alias != null ? x509.getCertificateChain(alias) : null;
                        if (chain != null && chain.length > 0) {
                            certificates.add(chain[0]);
                        }
                    }
                } catch (RuntimeException e) {
                    // one that cannot choose without a socket, the current connections tell then
                }
            }
        }
        return certificates;
    }

    private static TransportServerSupport server(Connector connector) {
        return connector instanceof TransportConnector transportConnector
            && transportConnector.getBoundServer() instanceof TransportServerSupport server ? server : null;
    }
}
