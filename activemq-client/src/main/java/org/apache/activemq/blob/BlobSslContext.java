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
package org.apache.activemq.blob;

import java.io.IOException;
import java.security.GeneralSecurityException;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;

import org.apache.activemq.broker.SslContext;

/**
 * Keeps the socket factory of an {@link SslContext}. The JVM only reuses a connection for
 * requests with the same socket factory, and every message has its own copy of the
 * {@link BlobTransferPolicy}, so the copies share this object.
 */
class BlobSslContext {

    private final SslContext sslContext;
    private SSLContext current;
    private SSLSocketFactory socketFactory;

    BlobSslContext(SslContext sslContext) {
        this.sslContext = sslContext;
    }

    SslContext getSslContext() {
        return sslContext;
    }

    synchronized SSLSocketFactory getSocketFactory() throws IOException {
        final SSLContext latest;
        try {
            latest = sslContext.getSSLContext();
        } catch (GeneralSecurityException e) {
            throw new IOException("The SSL context for the blob transfer could not be created", e);
        }
        // a reload of the certificates creates another context
        if (socketFactory == null || latest != current) {
            current = latest;
            socketFactory = latest.getSocketFactory();
        }
        return socketFactory;
    }
}
