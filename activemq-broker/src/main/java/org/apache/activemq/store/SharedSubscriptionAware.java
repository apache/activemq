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
package org.apache.activemq.store;

/**
 * Implemented by a persistence adapter that knows whether it can record that
 * a durable subscription is a shared subscription. An adapter that does not
 * implement it stores the whole SubscriptionInfo with its store wire format,
 * which carries the shared flag from OpenWire v13.
 */
public interface SharedSubscriptionAware {

    /**
     * @return true when a shared durable subscription comes back as a shared
     *         subscription after a restart
     */
    boolean isPersistShared();
}
