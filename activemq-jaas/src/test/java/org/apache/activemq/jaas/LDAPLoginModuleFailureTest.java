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
package org.apache.activemq.jaas;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Map;

import javax.security.auth.Subject;
import javax.security.auth.login.FailedLoginException;
import javax.security.auth.login.LoginException;

import org.junit.Test;

public class LDAPLoginModuleFailureTest {

    @Test
    public void missingUserSearchFilterRejectsLogin() throws LoginException {
        assertInvalidUserSearchFilter(Map.of());
    }

    @Test
    public void emptyUserSearchFilterRejectsLogin() throws LoginException {
        assertInvalidUserSearchFilter(Map.of("userSearchMatching", ""));
    }

    @Test
    public void falseAuthenticationResultRejectsLogin() throws LoginException {
        var subject = new Subject();
        var module = new LDAPLoginModule() {
            @Override
            protected boolean authenticate(String username, String password) {
                return false;
            }
        };
        module.initialize(subject, new JassCredentialCallbackHandler("user", "password"), Map.of(),
                Map.of("userSearchMatching", "(uid={0})"));

        assertThrows(FailedLoginException.class, module::login);
        assertFalse(module.commit());
        assertTrue(subject.getPrincipals().isEmpty());
    }

    private static void assertInvalidUserSearchFilter(Map<String, String> options) throws LoginException {
        var subject = new Subject();
        var module = new LDAPLoginModule() {
            @Override
            protected void openContext() {
                throw new AssertionError("Invalid LDAP configuration must be rejected before opening a context");
            }
        };
        module.initialize(subject, new JassCredentialCallbackHandler("user", "password"), Map.of(), options);

        var failure = assertThrows(FailedLoginException.class, module::login);
        assertTrue(failure.getMessage().contains("userSearchMatching"));
        assertFalse(module.commit());
        assertTrue(subject.getPrincipals().isEmpty());
    }
}
