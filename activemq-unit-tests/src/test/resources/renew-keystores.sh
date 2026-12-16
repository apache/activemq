#!/bin/bash
# ------------------------------------------------------------------------
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# ------------------------------------------------------------------------
#
# Creates the keystores listed here again, with new keys. Run it from the
# root of the source tree, with keytool of a current JDK on the PATH:
#
#   activemq-unit-tests/src/test/resources/renew-keystores.sh
#
# The aliases, the names in the certificates and the passwords have to stay
# as they are: tests map the names to users. RSA has to stay as well, tests
# ask for ECDHE_RSA cipher suites. The signature needs an algorithm that the
# newest Java accepts. A broker cannot use a certificate that is signed with
# MD2 or MD5 on Java 27, and the handshake fails.

set -euo pipefail

KEY="-keyalg RSA -keysize 3072 -sigalg SHA384withRSA"
PASS="-storepass password"
YEARS_27=9999
YEARS_10=3650

[ -d activemq-unit-tests ] || { echo "run this from the root of the source tree"; exit 1; }

# key <keystore> <type> <alias> <days> <name> [more keytool options]
key() {
  local store=$1 type=$2 alias=$3 days=$4 name=$5; shift 5
  rm -f "$store"
  keytool -genkeypair $KEY -storetype "$type" -keystore "$store" $PASS -keypass password \
    -alias "$alias" -validity "$days" -dname "$name" "$@"
}

# copy_key <from> <to> <type>
copy_key() {
  rm -f "$2"
  keytool -importkeystore -noprompt -srckeystore "$1" -srcstorepass password \
    -destkeystore "$2" -deststoretype "$3" -deststorepass password
}

# trust <keystore with the key> <alias> <truststore> <type>
trust() {
  rm -f "$3"
  keytool -exportcert -keystore "$1" $PASS -alias "$2" \
    | keytool -importcert -noprompt -storetype "$4" -keystore "$3" $PASS -alias "$2"
}

# stomp, mqtt, ra and client: the client has the key of the server
STOMP=activemq-stomp/src/test/resources
key $STOMP/server.keystore JKS mykey $YEARS_27 "CN=localhost, OU=activemq.org, O=activemq.org, L=LA, ST=CA, C=US"
copy_key $STOMP/server.keystore $STOMP/client.keystore JKS
for dir in activemq-mqtt/src/test/resources activemq-ra/src/test/resources activemq-client/src/test/resources/ssl; do
  cp $STOMP/server.keystore $STOMP/client.keystore $dir
done
copy_key $STOMP/server.keystore activemq-client/src/test/resources/ssl/client-pkcs12.keystore PKCS12

# unit-tests and http: the client trusts the certificate of the server
UNIT=activemq-unit-tests/src/test/resources
key $UNIT/server.keystore JKS broker $YEARS_27 "CN=localhost, OU=activemq.org, O=activemq.org, L=Unknown, ST=Unknown, C=Unknown"
trust $UNIT/server.keystore broker $UNIT/client.keystore JKS
cp $UNIT/server.keystore $UNIT/client.keystore activemq-http/src/test/resources

# AMQ3625Test
AMQ3625=$UNIT/org/apache/activemq/bugs/amq3625/keys
key $AMQ3625/broker2.ks JKS broker $YEARS_27 "CN=Dave Stanley, OU=FuseSource, O=Progress, L=MA, ST=Unknown, C=US"
key $AMQ3625/client2.ks JKS client $YEARS_27 "CN=Dave Stanley, OU=FuseSource, O=Progress, L=Unknown, ST=MA, C=US"
trust $AMQ3625/broker2.ks broker $AMQ3625/client2.ts JKS

# activemq-sslcontext.xml: the password of the key is not the one of the keystore
SSLCONTEXT=$UNIT/org/apache/activemq/security
rm -f $SSLCONTEXT/sslcontext-keystore.ks $SSLCONTEXT/sslcontext-client.ts
keytool -genkeypair $KEY -storetype JKS -keystore $SSLCONTEXT/sslcontext-keystore.ks -storepass passwordone -keypass passwordtwo \
  -alias broker -validity $YEARS_27 -dname "CN=Claudio Corsi, OU=FuseSource, O=FuseSource, L=Bedford, ST=MA, C=US"
keytool -exportcert -keystore $SSLCONTEXT/sslcontext-keystore.ks -storepass passwordone -alias broker \
  | keytool -importcert -noprompt -storetype JKS -keystore $SSLCONTEXT/sslcontext-client.ts -storepass passwordone -alias broker

# the sample in the distribution, like jetty-keystore.ks beside it
CONF=assembly/src/release/conf
key $CONF/broker.ks PKCS12 broker-localhost $YEARS_10 "CN=localhost, OU=ActiveMQ Broker, O=Apache ActiveMQ, C=US" \
  -ext SAN=dns:localhost,ip:127.0.0.1
trust $CONF/broker.ks broker-localhost $CONF/broker.ts PKCS12
