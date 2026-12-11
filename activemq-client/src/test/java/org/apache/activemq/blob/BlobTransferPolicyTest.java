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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Covers the {@code allowedProtocols} and {@code followRedirects} properties of
 * {@link BlobTransferPolicy}: an explicit instance value wins, otherwise the
 * system property, otherwise the built-in default; and {@link BlobTransferPolicy#copy()}
 * preserves whether a value was set explicitly.
 */
public class BlobTransferPolicyTest {

    private String savedAllowedProtocols;
    private String savedFollowRedirects;

    @Before
    public void clearProperties() {
        savedAllowedProtocols = System.getProperty(BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY);
        savedFollowRedirects = System.getProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY);
        System.clearProperty(BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY);
        System.clearProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY);
    }

    @After
    public void restoreProperties() {
        restore(BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY, savedAllowedProtocols);
        restore(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, savedFollowRedirects);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }

    // --- allowedProtocols ---

    @Test
    public void allowedProtocolsDefault() {
        BlobTransferPolicy policy = new BlobTransferPolicy();
        assertEquals(BlobTransferPolicy.DEFAULT_ALLOWED_PROTOCOLS, policy.getAllowedProtocols());
        assertTrue(policy.isProtocolAllowed("http"));
        assertTrue(policy.isProtocolAllowed("https"));
        assertFalse(policy.isProtocolAllowed("file"));
        assertFalse(policy.isProtocolAllowed("ftp"));
    }

    @Test
    public void allowedProtocolsFromSystemProperty() {
        System.setProperty(BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY, "https");
        BlobTransferPolicy policy = new BlobTransferPolicy();
        assertEquals("https", policy.getAllowedProtocols());
        assertFalse(policy.isProtocolAllowed("http"));
        assertTrue(policy.isProtocolAllowed("https"));
    }

    @Test
    public void allowedProtocolsInstanceOverridesSystemProperty() {
        System.setProperty(BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY, "https");
        BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setAllowedProtocols("http");
        assertEquals("http", policy.getAllowedProtocols());
        assertTrue(policy.isProtocolAllowed("http"));
        assertFalse(policy.isProtocolAllowed("https"));
    }

    @Test
    public void isProtocolAllowedIgnoresCaseAndWhitespace() {
        BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setAllowedProtocols(" HTTP , HTTPS ");
        assertTrue(policy.isProtocolAllowed("http"));
        assertTrue(policy.isProtocolAllowed("HTTPS"));
        assertFalse(policy.isProtocolAllowed("ftp"));
        assertFalse(policy.isProtocolAllowed(null));
    }

    // --- followRedirects ---

    @Test
    public void followRedirectsDefaultIsTrue() {
        assertTrue(new BlobTransferPolicy().isFollowRedirects());
    }

    @Test
    public void followRedirectsFromSystemProperty() {
        // the system property overrides the (true) default
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "false");
        assertFalse(new BlobTransferPolicy().isFollowRedirects());
    }

    @Test
    public void followRedirectsInstanceOverridesSystemProperty() {
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "true");
        BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setFollowRedirects(false);
        assertFalse(policy.isFollowRedirects());
    }

    // --- copy() ---

    @Test
    public void copyCarriesExplicitValues() {
        BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setAllowedProtocols("https");
        policy.setFollowRedirects(true);
        BlobTransferPolicy copy = policy.copy();
        assertEquals("https", copy.getAllowedProtocols());
        assertTrue(copy.isFollowRedirects());
    }

    @Test
    public void copyKeepsUnsetValuesResolvingToFallback() {
        // copy() must preserve "not set explicitly": the copy still resolves from the
        // system property / default, rather than freezing a value at copy time
        BlobTransferPolicy copy = new BlobTransferPolicy().copy();
        assertEquals(BlobTransferPolicy.DEFAULT_ALLOWED_PROTOCOLS, copy.getAllowedProtocols());
        assertTrue(copy.isFollowRedirects());
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "false");
        assertFalse("an unset copy should still honour the system property", copy.isFollowRedirects());
    }
}
