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
package org.apache.activemq.security;

import org.apache.activemq.command.ActiveMQDestination;

/**
 * Optional full-scope check for wildcard publishing, applied in addition to the usual
 * {@link AuthorizationMap#getWriteACLs(ActiveMQDestination)} check. Standalone maps that
 * do not implement this interface retain their own rules for wildcard destinations.
 * <p>
 * Composite destinations do not need this interface: with every map, each child of a composite is checked like a direct
 * send to it, in addition to the ACLs of the composite.
 */
public interface WildcardPublishAuthorization {

    /** Returns whether the caller can write to every concrete destination matched by the non-temporary pattern. */
    boolean isAuthorizedToWriteToPattern(ActiveMQDestination destination, SecurityContext securityContext);
}
