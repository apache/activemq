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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for the configurable settings on {@link BlobTransferPolicy}. They all resolve
 * from the value set on the policy, then the system property, then the built in default.
 */
public class BlobTransferPolicyTest {

    private static final List<String> PROPERTIES = List.of(
        BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY,
        BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY,
        BlobTransferPolicy.ALLOWED_REDIRECT_DOMAINS_PROPERTY,
        BlobTransferPolicy.USE_MESSAGE_URL_ON_CONSUME_PROPERTY,
        BlobTransferPolicy.USE_UPLOAD_URL_ON_CONSUME_PROPERTY,
        BlobTransferPolicy.FOLLOW_SYMBOLIC_LINKS_PROPERTY,
        BlobTransferPolicy.USE_CONNECTION_FACTORY_SSL_CONTEXT_PROPERTY);

    private final Map<String, String> saved = new HashMap<>();

    @Before
    public void saveProperties() {
        PROPERTIES.forEach(property -> saved.put(property, System.clearProperty(property)));
    }

    @After
    public void restoreProperties() {
        saved.forEach(BlobTransferPolicyTest::restore);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }

    @Test
    public void allowedProtocolsDefaultsToFileAndHttps() {
        assertEquals("file,https", BlobTransferPolicy.DEFAULT_ALLOWED_PROTOCOLS);

        BlobTransferPolicy policy = new BlobTransferPolicy();
        assertEquals("file,https", policy.getAllowedProtocols());
        assertTrue(policy.isProtocolAllowed("file"));
        assertTrue(policy.isProtocolAllowed("https"));
        assertFalse(policy.isProtocolAllowed("http"));
    }

    @Test
    public void allowedProtocolsFallBackToSystemProperty() {
        System.setProperty(BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY, "http,https");

        BlobTransferPolicy policy = new BlobTransferPolicy();
        assertEquals("http,https", policy.getAllowedProtocols());
        assertTrue(policy.isProtocolAllowed("http"));
        assertFalse(policy.isProtocolAllowed("file"));
    }

    @Test
    public void allowedProtocolsOnPolicyOverrideSystemProperty() {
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
        policy.setAllowedProtocols(" FILE , HTTPS ");
        assertTrue(policy.isProtocolAllowed("file"));
        assertTrue(policy.isProtocolAllowed("HTTPS"));
        assertFalse(policy.isProtocolAllowed("http"));
    }

    @Test
    public void checkProtocolAllowedThrowsForDisallowedProtocol() throws Exception {
        BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.checkProtocolAllowed("https");

        IOException ex = assertThrows(IOException.class, () -> policy.checkProtocolAllowed("http"));
        assertTrue(ex.getMessage(), ex.getMessage().contains("not allowed"));
    }

    @Test
    public void followRedirectsDefaultsToTrue() {
        assertTrue(BlobTransferPolicy.DEFAULT_FOLLOW_REDIRECTS);
        assertTrue(new BlobTransferPolicy().isFollowRedirects());
    }

    @Test
    public void followRedirectsFallsBackToSystemProperty() {
        BlobTransferPolicy policy = new BlobTransferPolicy();

        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "false");
        assertFalse(policy.isFollowRedirects());

        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, " TRUE ");
        assertTrue(policy.isFollowRedirects());
    }

    @Test
    public void followRedirectsOnPolicyOverridesSystemProperty() {
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "false");

        BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setFollowRedirects(true);
        assertTrue(policy.isFollowRedirects());

        BlobTransferPolicy other = new BlobTransferPolicy();
        other.setFollowRedirects(false);
        System.clearProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY);
        assertFalse(other.isFollowRedirects());
    }

    @Test
    public void copyCarriesExplicitSettings() {
        BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setAllowedProtocols("http");
        policy.setFollowRedirects(false);

        BlobTransferPolicy copy = policy.copy();
        assertEquals("http", copy.getAllowedProtocols());
        assertFalse(copy.isFollowRedirects());
    }

    @Test
    public void copyUsesItsOwnSettingsAfterTheOriginalCreatedStrategies() throws Exception {
        final BlobTransferPolicy policy = new BlobTransferPolicy();
        final BlobUploadStrategy upload = policy.getUploadStrategy();
        final BlobDownloadStrategy download = policy.getDownloadStrategy();
        assertSame("created once", upload, policy.getUploadStrategy());
        assertSame("created once", download, policy.getDownloadStrategy());

        final BlobTransferPolicy copy = policy.copy();
        assertSame(copy, ((DefaultStrategy) copy.getUploadStrategy()).transferPolicy);
        assertSame(copy, ((DefaultStrategy) copy.getDownloadStrategy()).transferPolicy);
        assertSame("the original keeps its own", download, policy.getDownloadStrategy());
    }

    @Test
    public void copyKeepsStrategiesThatWereSet() {
        final BlobTransferPolicy policy = new BlobTransferPolicy();
        final BlobUploadStrategy upload = new DefaultBlobUploadStrategy(policy);
        final BlobDownloadStrategy download = new DefaultBlobDownloadStrategy(policy);
        policy.setUploadStrategy(upload);
        policy.setDownloadStrategy(download);

        assertSame(upload, policy.copy().getUploadStrategy());
        assertSame(download, policy.copy().getDownloadStrategy());
    }

    @Test
    public void copyUsesTheUploadUrlOfItsBroker() throws Exception {
        final BlobTransferPolicy policy = new BlobTransferPolicy();
        // reading the settings of the factory must not turn the default into a set value
        assertEquals(policy.getDefaultUploadUrl(), policy.getUploadUrl());
        policy.getDownloadStrategy();

        final BlobTransferPolicy copy = policy.copy();
        copy.setBrokerUploadUrl(new File("target/blobs").toURI().toString());
        assertEquals(copy.getBrokerUploadUrl(), copy.getUploadUrl());
        assertTrue(copy.getDownloadStrategy() instanceof FileSystemBlobStrategy);

        copy.setUploadUrl("https://client/uploads/");
        assertEquals("https://client/uploads/", copy.copy().getUploadUrl());
    }

    @Test
    public void copyLeavesUnsetSettingsResolvingToFallback() {
        BlobTransferPolicy copy = new BlobTransferPolicy().copy();

        // the copy did not capture explicit values, so it still follows the system property
        System.setProperty(BlobTransferPolicy.ALLOWED_PROTOCOLS_PROPERTY, "http");
        System.setProperty(BlobTransferPolicy.FOLLOW_REDIRECTS_PROPERTY, "false");
        assertEquals("http", copy.getAllowedProtocols());
        assertFalse(copy.isFollowRedirects());
    }

    private static void assertBooleanSetting(String property, boolean defaultValue,
            Predicate<BlobTransferPolicy> getter, BiConsumer<BlobTransferPolicy, Boolean> setter) {
        final BlobTransferPolicy unset = new BlobTransferPolicy();
        assertEquals(property, defaultValue, getter.test(unset));

        System.setProperty(property, " " + !defaultValue + " ");
        assertEquals(property, !defaultValue, getter.test(unset));
        assertEquals("a copy stays unset", !defaultValue, getter.test(unset.copy()));

        final BlobTransferPolicy set = new BlobTransferPolicy();
        setter.accept(set, defaultValue);
        assertEquals(property, defaultValue, getter.test(set));
        assertEquals("a copy keeps the value", defaultValue, getter.test(set.copy()));
    }

    @Test
    public void booleanSettingsResolveFromPolicyThenSystemPropertyThenDefault() {
        assertBooleanSetting(BlobTransferPolicy.USE_MESSAGE_URL_ON_CONSUME_PROPERTY, false,
            BlobTransferPolicy::isUseMessageUrlOnConsume, BlobTransferPolicy::setUseMessageUrlOnConsume);
        assertBooleanSetting(BlobTransferPolicy.USE_UPLOAD_URL_ON_CONSUME_PROPERTY, false,
            BlobTransferPolicy::isUseUploadUrlOnConsume, BlobTransferPolicy::setUseUploadUrlOnConsume);
        assertBooleanSetting(BlobTransferPolicy.FOLLOW_SYMBOLIC_LINKS_PROPERTY, true,
            BlobTransferPolicy::isFollowSymbolicLinks, BlobTransferPolicy::setFollowSymbolicLinks);
        assertBooleanSetting(BlobTransferPolicy.USE_CONNECTION_FACTORY_SSL_CONTEXT_PROPERTY, true,
            BlobTransferPolicy::isUseConnectionFactorySslContext,
            BlobTransferPolicy::setUseConnectionFactorySslContext);
    }

    @Test
    public void settingsAreReadFromTheBrokerUrl() throws Exception {
        final BlobTransferPolicy policy = new ActiveMQConnectionFactory("tcp://localhost:61616"
            + "?jms.blobTransferPolicy.useMessageUrlOnConsume=true"
            + "&jms.blobTransferPolicy.useUploadUrlOnConsume=true"
            + "&jms.blobTransferPolicy.followSymbolicLinks=false"
            + "&jms.blobTransferPolicy.followRedirects=false"
            + "&jms.blobTransferPolicy.allowedProtocols=http,https"
            + "&jms.blobTransferPolicy.allowedRedirectDomains=.east.company.com,.west.company.com")
            .getBlobTransferPolicy();

        assertTrue(policy.isUseMessageUrlOnConsume());
        assertTrue(policy.isUseUploadUrlOnConsume());
        assertFalse(policy.isFollowSymbolicLinks());
        assertFalse(policy.isFollowRedirects());
        assertEquals("http,https", policy.getAllowedProtocols());
        assertEquals(".east.company.com,.west.company.com", policy.getAllowedRedirectDomains());
    }

    private static void assertRedirect(boolean allowed, BlobTransferPolicy policy, String... hosts) {
        for (String host : hosts) {
            assertEquals(host, allowed, policy.isRedirectHostAllowed(host));
        }
    }

    @Test
    public void noRedirectDomainIsAllowedByDefault() {
        final BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setUploadUrl("https://blobs.company.com/uploads/");
        assertNull(policy.getAllowedRedirectDomains());
        assertRedirect(false, policy, "cdn.company.com", "company.com", "blobs.company.com", "", null);

        policy.setAllowedRedirectDomains("");
        assertRedirect(false, policy, "cdn.company.com", "blobs.company.com", "");
    }

    @Test
    public void allowedRedirectDomainsMatchHosts() {
        final BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setAllowedRedirectDomains(" .us-east1.company.com , .US-East2.company.com, cdn.other.com,");
        assertRedirect(true, policy, "a.us-east1.company.com", "b.a.us-east2.company.com", "cdn.other.com",
            "A.US-EAST1.Company.COM", "cdn.other.com.");
        assertRedirect(false, policy, "blobs.company.com", "us-east1.company.com", "evil-us-east1.company.com",
            "a.cdn.other.com", "evilcdn.other.com", "cdn.other.com.evil.com");
        assertEquals(policy.getAllowedRedirectDomains(), policy.copy().getAllowedRedirectDomains());
    }

    @Test
    public void allowedRedirectDomainsFallBackToSystemProperty() {
        System.setProperty(BlobTransferPolicy.ALLOWED_REDIRECT_DOMAINS_PROPERTY, ".other.com");
        final BlobTransferPolicy policy = new BlobTransferPolicy();
        assertRedirect(true, policy, "cdn.other.com");

        policy.setAllowedRedirectDomains(".company.com");
        assertRedirect(true, policy, "cdn.company.com");
        assertRedirect(false, policy, "cdn.other.com");
    }

    /**
     * Allowing http does not bring back the http default that older versions had.
     */
    @Test
    public void allowingHttpDoesNotChangeTheDefaultUploadUrl() {
        final BlobTransferPolicy policy = new BlobTransferPolicy();
        policy.setAllowedProtocols("http,https,file");
        assertEquals("https://localhost:8080/uploads/", policy.getUploadUrl());
    }
}
