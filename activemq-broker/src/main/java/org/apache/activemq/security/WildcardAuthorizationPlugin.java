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

import org.apache.activemq.broker.Broker;
import org.apache.activemq.broker.BrokerPlugin;

/**
 * A broker plugin that controls whether producers and consumers may use
 * composite and wildcard destinations. It is additive to the standard
 * {@link AuthorizationPlugin}: configure both to control who may use a
 * destination and, separately, who may open composite or wildcard producers and
 * consumers on it.
 *
 * @org.apache.xbean.XBean element="wildcardAuthorizationPlugin"
 */
public class WildcardAuthorizationPlugin implements BrokerPlugin {

    private WildcardAuthorizationMap map;

    public WildcardAuthorizationPlugin() {
    }

    public WildcardAuthorizationPlugin(WildcardAuthorizationMap map) {
        this.map = map;
    }

    @Override
    public Broker installPlugin(Broker broker) {
        if (map == null) {
            throw new IllegalArgumentException("You must configure a 'map' property");
        }
        return new WildcardAuthorizationBroker(broker, map);
    }

    public WildcardAuthorizationMap getMap() {
        return map;
    }

    public void setMap(WildcardAuthorizationMap map) {
        this.map = map;
    }
}
