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
package org.apache.activemq.transport.failover;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.Map;

import org.apache.activemq.broker.SslContext;
import org.apache.activemq.transport.MutexTransport;
import org.apache.activemq.transport.ResponseCorrelator;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.TransportServer;
import org.apache.activemq.transport.tcp.SslParameterSupport;
import org.apache.activemq.util.IOExceptionSupport;
import org.apache.activemq.util.IntrospectionSupport;
import org.apache.activemq.util.URISupport;
import org.apache.activemq.util.URISupport.CompositeData;

public class FailoverTransportFactory extends TransportFactory {

    @Override
    public Transport doConnect(URI location) throws IOException {
        return doConnect(location, (SslContext) null);
    }

    @Override
    public Transport doConnect(URI location, SslContext sslContext) throws IOException {
        try {
            Transport transport = createTransport(parse(location), sslContext);
            transport = new MutexTransport(transport);
            transport = new ResponseCorrelator(transport);
            return transport;
        } catch (URISyntaxException e) {
            throw new IOException("Invalid location: " + location);
        }
    }

    @Override
    public Transport doCompositeConnect(URI location) throws IOException {
        try {
            return createTransport(parse(location));
        } catch (URISyntaxException e) {
            throw new IOException("Invalid location: " + location);
        }
    }

    @Override
    public Transport doCompositeConnect(URI location, SslContext sslContext) throws IOException {
        try {
            return createTransport(parse(location), sslContext);
        } catch (URISyntaxException e) {
            throw new IOException("Invalid location: " + location);
        }
    }

    protected CompositeData parse(URI location) throws URISyntaxException {
        SslParameterSupport.checkOptionNames(location, "nested.");
        return URISupport.parseComposite(location);
    }

    public Transport createTransport(CompositeData compositData) throws IOException {
        return createTransport(compositData, null);
    }

    public Transport createTransport(CompositeData compositData, SslContext sslContext) throws IOException {
        Map<String, String> options = new HashMap<>(compositData.getParameters());
        try {
            // an address that a broker sends to its clients gets them too
            SslParameterSupport.sharedOptions(compositData.getComponents()).forEach((name, value) -> options.putIfAbsent("nested." + name, value));
        } catch (URISyntaxException e) {
            throw IOExceptionSupport.create(e);
        }
        FailoverTransport transport = createTransport(options, sslContext);
        if (!options.isEmpty()) {
            throw new IllegalArgumentException("Invalid connect parameters: " + options);
        }
        transport.add(false,compositData.getComponents());
        return transport;
    }

    public FailoverTransport createTransport(Map<String, String> parameters) throws IOException {
        return createTransport(parameters, null);
    }

    public FailoverTransport createTransport(Map<String, String> parameters, SslContext sslContext) throws IOException {
        FailoverTransport transport = new FailoverTransport(sslContext);
        Map<String, Object> nestedExtraQueryOptions = IntrospectionSupport.extractProperties(parameters, "nested.");
        IntrospectionSupport.setProperties(transport, parameters);
        try {
            transport.setNestedExtraQueryOptions(URISupport.createQueryString(nestedExtraQueryOptions));
        } catch (URISyntaxException e) {
        }
        return transport;
    }

    @Override
    public TransportServer doBind(URI location) throws IOException {
        throw new IOException("Invalid server URI: " + location);
    }

}
