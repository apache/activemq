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
package org.apache.activemq.transport.amqp;

import static org.junit.Assert.assertNotNull;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.URI;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Arrays;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.DefaultSslContext;
import org.apache.activemq.broker.SslContext;
import org.apache.activemq.broker.TransportConnector;

/**
 * Raw TLS helpers shared by the ssl connector tests: a broker side
 * {@link SslContext} from a test keystore, a connector built by hand so it binds
 * with that context, and a client handshake whose named groups can be chosen.
 */
public final class SslTestSupport {

    public static final char[] PASSWORD = "password".toCharArray();
    public static final String KEYSTORE = "keystore";

    private SslTestSupport() {
    }

    public static SslContext sslContext(String keystoreName) throws Exception {
        KeyStore keyStore = loadKeyStore(keystoreName);
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, PASSWORD);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(keyStore);
        return new DefaultSslContext(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
    }

    /**
     * A context whose engines start with TLSv1.2 only, as a JVM run with
     * {@code -Djdk.tls.server.protocols=TLSv1.2} gives. Its server sockets are
     * left alone, so this is for the transports that build an engine per connection.
     */
    public static SslContext sslContextWithoutTls13(String keystoreName) throws Exception {
        SSLContext delegate = sslContext(keystoreName).getSSLContext();
        SSLContext limited = new SSLContext(new SSLContextSpi() {
            @Override
            protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom random) {
            }

            @Override
            protected SSLSocketFactory engineGetSocketFactory() {
                return delegate.getSocketFactory();
            }

            @Override
            protected SSLServerSocketFactory engineGetServerSocketFactory() {
                return delegate.getServerSocketFactory();
            }

            @Override
            protected SSLEngine engineCreateSSLEngine() {
                return tls12(delegate.createSSLEngine());
            }

            @Override
            protected SSLEngine engineCreateSSLEngine(String host, int port) {
                return tls12(delegate.createSSLEngine(host, port));
            }

            @Override
            protected SSLSessionContext engineGetServerSessionContext() {
                return delegate.getServerSessionContext();
            }

            @Override
            protected SSLSessionContext engineGetClientSessionContext() {
                return delegate.getClientSessionContext();
            }

            private SSLEngine tls12(SSLEngine engine) {
                engine.setEnabledProtocols(new String[] {"TLSv1.2"});
                return engine;
            }
        }, delegate.getProvider(), delegate.getProtocol()) {
        };
        return new SslContext() {
            @Override
            public SSLContext getSSLContext() {
                return limited;
            }
        };
    }

    /**
     * {@code BrokerService.addConnector(URI)} binds at once with the broker level
     * context, so the connector is built by hand and bound at broker start.
     */
    public static TransportConnector addConnector(BrokerService broker, String uri, SslContext sslContext) throws Exception {
        TransportConnector connector = new TransportConnector();
        connector.setUri(new URI(uri));
        connector.setSslContext(sslContext);
        return broker.addConnector(connector);
    }

    /**
     * Completes a TLS handshake against the connector, trusting whatever it
     * presents, and returns the negotiated protocol.
     *
     * @param clientNamedGroups the key exchange groups the client offers, or null for the JDK default
     * @throws IOException when the server refuses the handshake
     */
    public static String handshake(TransportConnector connector, String[] clientNamedGroups) throws Exception {
        return handshake(connector, clientNamedGroups, null);
    }

    /**
     * @param clientProtocol the only protocol the client offers, or null for the JDK default
     */
    public static String handshake(TransportConnector connector, String[] clientNamedGroups, String clientProtocol) throws Exception {
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, new TrustManager[] {new TrustAll()}, null);
        URI uri = connector.getConnectUri();
        try (SSLSocket socket = (SSLSocket) context.getSocketFactory().createSocket(uri.getHost(), uri.getPort())) {
            socket.setSoTimeout(10000);
            if (clientProtocol != null) {
                socket.setEnabledProtocols(new String[] {clientProtocol});
            }
            if (clientNamedGroups != null) {
                SSLParameters parameters = socket.getSSLParameters();
                setNamedGroups(parameters, clientNamedGroups);
                socket.setSSLParameters(parameters);
            }
            socket.startHandshake();
            return socket.getSession().getProtocol();
        }
    }

    /** SSLParameters.setNamedGroups exists since Java 20; this module compiles for 17 */
    public static void setNamedGroups(SSLParameters parameters, String[] namedGroups) throws Exception {
        SSLParameters.class.getMethod("setNamedGroups", String[].class).invoke(parameters, (Object) namedGroups);
    }

    /** asks the JDK directly, so a test does not rely on the answer of the code it tests */
    public static boolean hybridKeyExchangeOffered() throws Exception {
        Method getNamedGroups;
        try {
            getNamedGroups = SSLParameters.class.getMethod("getNamedGroups");
        } catch (NoSuchMethodException e) {
            return false;
        }
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, null, null);
        String[] supported = (String[]) getNamedGroups.invoke(context.getSupportedSSLParameters());
        return supported != null && Arrays.asList(supported).contains("X25519MLKEM768");
    }

    public static KeyStore loadKeyStore(String keystoreName) throws Exception {
        var url = SslTestSupport.class.getClassLoader().getResource(keystoreName);
        assertNotNull("test keystore not on classpath: " + keystoreName, url);
        KeyStore keyStore = KeyStore.getInstance("jks");
        try (var in = new FileInputStream(new File(url.toURI()))) {
            keyStore.load(in, PASSWORD);
        }
        return keyStore;
    }

    private static final class TrustAll implements X509TrustManager {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}
