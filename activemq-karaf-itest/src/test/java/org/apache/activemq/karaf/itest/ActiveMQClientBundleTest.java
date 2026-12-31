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
package org.apache.activemq.karaf.itest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQConnectionMetaData;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.ops4j.pax.exam.Configuration;
import org.ops4j.pax.exam.Option;
import org.ops4j.pax.exam.junit.PaxExam;

@RunWith(PaxExam.class)
public class ActiveMQClientBundleTest extends AbstractFeatureTest {

	@Configuration
	public static Option[] configure() {
		return new Option[] //
		{ //
				configure("activemq-client") //
		};
	}

    @Test(timeout = 2 * 60 * 1000)
    public void test() throws Exception {
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory();
        factory.getBrokerURL();

        // todo: validate connection to remote broker
    }

    /**
     * The version comes from the Implementation-Version of the activemq-osgi bundle
     */
    @Test(timeout = 2 * 60 * 1000)
    public void testProviderVersion() throws Exception {
        assertNotNull("activemq-osgi has no Implementation-Version", ActiveMQConnectionMetaData.PROVIDER_VERSION);
        assertEquals(6, ActiveMQConnectionMetaData.PROVIDER_MAJOR_VERSION);
    }
}
