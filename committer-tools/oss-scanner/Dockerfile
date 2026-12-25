#
#    Licensed to the Apache Software Foundation (ASF) under one or more
#    contributor license agreements.  See the NOTICE file distributed with
#    this work for additional information regarding copyright ownership.
#    The ASF licenses this file to You under the Apache License, Version 2.0
#    (the "License"); you may not use this file except in compliance with
#    the License.  You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
#

# Build environment of Apache ActiveMQ for the Anthropic OSS Scanner
# (https://github.com/anthropics/oss-scanner).
#
# The scanner builds this file with the ActiveMQ checkout as the build context,
# so the sources end up in /src. The network is available while the image
# builds and is removed for the scan, so everything a later offline build or
# test needs is fetched here.
#
# JDK 25 is required. The multi-release jars carry classes for newer Java
# versions (activemq-client/src/main/java21, activemq-broker/src/main/java24)
# and the Maven profiles that compile them are active only on those JDKs.
# A release build needs Java 25 for the same reason.
#
# To build it by hand, from the root of the checkout:
#   docker build -f committer-tools/oss-scanner/Dockerfile -t activemq-oss-scanner .
FROM maven:3.9-eclipse-temurin-25

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8

# git: for the history of the checkout. procps: bin/activemq uses ps.
# libnss-myhostname: lets the host name of the container resolve when the
# container has no network. Brokers publish their address with the host name,
# and without this the tests that connect to it fail in the scan.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git procps unzip libnss-myhostname \
    && rm -rf /var/lib/apt/lists/* \
    && grep -q myhostname /etc/nsswitch.conf

# Scanner contract: the checkout lives inside the image, at /src.
COPY . /src
WORKDIR /src

# Build every module as CI does and install it into the local Maven repository
# of the image (/root/.m2), so a later offline build of one module finds the
# other modules. Test classes are compiled, tests are not run.
RUN mvn --batch-mode --no-transfer-progress -e install -DskipTests

# Unpack the binary distribution, so a broker can be started the way a user
# starts it: /opt/activemq/bin/activemq console
RUN mkdir -p /opt/activemq \
    && tar -xzf assembly/target/apache-activemq-*-bin.tar.gz -C /opt/activemq --strip-components=1

# Run one quick test class in each of the main modules while the network is
# available. This downloads the Surefire providers, which Maven fetches only
# when a test really runs. A failing test does not stop the build.
RUN modules="activemq-client,activemq-openwire-legacy,activemq-broker" \
    && modules="$modules,activemq-stomp,activemq-mqtt,activemq-amqp,activemq-http" \
    && modules="$modules,activemq-kahadb-store,activemq-jaas,activemq-shiro" \
    && modules="$modules,activemq-web,activemq-runtime-config,activemq-unit-tests" \
    && tests="IdGeneratorTest,OpenWireLegacyValidationTest,LockFileTest" \
    && tests="$tests,StompFrameTest,MQTTCodecTest,AmqpTransportFactoryConfigurationTest" \
    && tests="$tests,HttpTransportUtilsTest,DataFileAccessorPoolTest" \
    && tests="$tests,PropertiesLoginModuleTest,EnvironmentFilterTest,ViewUtilsTest" \
    && tests="$tests,PropertiesPlaceHolderUtilTest,ActiveMQDestinationTest,SelectorParserTest" \
    && (mvn --batch-mode --no-transfer-progress test \
          -pl "$modules" -Dtest="$tests" \
          -Dsurefire.failIfNoSpecifiedTests=false \
          -Dmaven.test.failure.ignore=true \
        || echo "WARNING: the test run that fills the Maven cache reported a problem")

# The scan has no network. Make every later Maven run offline. The checkout is
# not changed for this.
RUN printf '%s\n' '<settings>' '  <offline>true</offline>' '</settings>' > /root/.m2/settings.xml

# Show that a test runs offline with what the image holds. To reproduce a
# finding, run a test of one module in the same way:
#   mvn -o -pl activemq-unit-tests test -Dtest=<TestClass>
RUN mvn --batch-mode --no-transfer-progress test \
      -pl activemq-client,activemq-unit-tests \
      -Dtest=IdGeneratorTest,ActiveMQDestinationTest \
      -Dsurefire.failIfNoSpecifiedTests=false \
    || echo "WARNING: the offline test run reported a problem"

# Show that the unpacked broker starts on this JDK, then leave it stopped and
# without data.
RUN bash -c '/opt/activemq/bin/activemq start >/dev/null; \
      for i in $(seq 1 90); do (exec 3<>/dev/tcp/127.0.0.1/61616) 2>/dev/null && started=yes && break; sleep 1; done; \
      /opt/activemq/bin/activemq stop >/dev/null 2>&1; \
      rm -rf /opt/activemq/data/kahadb /opt/activemq/data/*.log /opt/activemq/data/*.pid /opt/activemq/tmp; \
      [ "$started" = yes ] && echo "the broker of /opt/activemq started and stopped" \
        || echo "WARNING: the broker of /opt/activemq did not open port 61616"'
