# Apache ActiveMQ: threat model for the OSS Scanner

This file is read by the Anthropic OSS Scanner before it starts. It is a short
guide to the security model of the project and to the image the scan runs in.

## Read these two files first

The security model of the project is in the checkout:

- `/src/THREAT_MODEL.md`: scope, trust boundaries, the adversary, the security
  properties the project provides (section 8) and does not provide (section 9),
  known non-findings (section 11a) and triage dispositions (section 13).
- `/src/SECURITY.md`: supported versions, what operators are expected to
  configure, "Security vs Features" and "Non-Security issues".

Read both in full. They are the authority. Where this file is shorter or seems
to differ, those two files win.

## What this project does and where untrusted input enters

ActiveMQ is a Java message broker and its Java client. The broker is a network
daemon. Untrusted input enters here:

- Transport connectors: OpenWire (`tcp`, `ssl`, `nio`, `auto`), AMQP, STOMP,
  MQTT, WebSocket and the HTTP tunnel. Every byte a client sends is untrusted:
  frames, commands, headers, destination names, selectors, message bodies.
- `ObjectMessage` bodies, which are Java serialized objects behind an
  allow-list of packages.
- The web console, the Jolokia REST API and JMX, which are for administrators.
- Links between brokers. A peer broker has an identity but may send anything.
- In the other direction, what a broker sends to the Java client.

The main adversary is a network client that reaches an enabled connector of a
broker on which the operator has configured authentication and authorization.
The client is either not logged in, or logged in with few permissions.

## Components that matter most and least

Most:

- Unmarshalling of the wire protocols: `activemq-client`
  (`org.apache.activemq.openwire`, `org.apache.activemq.transport`),
  `activemq-openwire-legacy`, `activemq-stomp`, `activemq-mqtt`,
  `activemq-amqp`, `activemq-http`.
- Authentication and authorization: `org.apache.activemq.security` in
  `activemq-broker`, `activemq-jaas`, `activemq-jaas-oauth2`, `activemq-shiro`.
- The broker core in `activemq-broker`: connections, sessions, producers,
  consumers, transactions, destinations, advisories, network bridges.
- The `ObjectMessage` allow-list, in the broker and in the client.
- The management side: `activemq-web-console`, `activemq-web`, Jolokia, JMX.

Less, but still in scope: the stores (`activemq-kahadb-store`,
`activemq-jdbc-store`) for the durability property only, the connection pools,
the resource adapter and the Spring and OSGi integration.

Out of scope: `activemq-web-demo`, everything under `examples/`, the sample
files in `conf/` including their sample passwords, and test code. A defect in a
third-party library is out of scope. The way ActiveMQ uses the library is in
scope. ActiveMQ Artemis is another code base.

## How to exercise it

The image has JDK 25 and Maven. Maven is set to offline in
`/root/.m2/settings.xml`. Every module is built and installed in the local
Maven repository. The jars are multi-release: on this JDK the classes from
`activemq-client/src/main/java21` and `activemq-broker/src/main/java24` are the
ones that run.

Run a test of one module:

    cd /src
    mvn -pl activemq-unit-tests test -Dtest=SimpleAuthenticationPluginTest

Most broker tests are in `activemq-unit-tests`. The protocol modules have their
own tests. Tests start a broker inside the test JVM, so a reproducer can be one
new JUnit 4 test class in `src/test/java` of the module. After a change to the
main code of a module, install that module so the modules that depend on it see
the change:

    mvn -pl activemq-broker install -DskipTests

Tests with authentication and authorization configured are in
`activemq-unit-tests/src/test/java/org/apache/activemq/security`. Their broker
files are in `activemq-unit-tests/src/test/resources/org/apache/activemq/security`.
Use them as a starting point: most reports need a broker with authentication
and authorization configured to be valid.

A broker as users run it is unpacked in `/opt/activemq`:

    /opt/activemq/bin/activemq console

The default `conf/activemq.xml` has only the OpenWire connector on port 61616,
no authentication and no authorization. The same file holds a `<plugins>`
element inside a comment, with JAAS authentication and an authorization map.
Remove the comment marks around it to turn both on. The users are in
`conf/users.properties`, the groups in `conf/groups.properties`. The lines of
the other connectors (AMQP, STOMP, MQTT, WebSocket) are in a comment in the
same file. The web console and the Jolokia API of that broker listen on
`127.0.0.1:8161`. Their sample login is `admin` / `admin`.

A small Java program runs against that broker like this:

    java -cp '/opt/activemq/lib/*:/opt/activemq/lib/optional/*' Client.java

The scan has no network. Only the loopback interface exists, and the host name
of the container resolves to a loopback address.

The Karaf integration tests (`activemq-karaf-itest`) download a Karaf server
when they run, so they do not work in the scan.

## What is not a vulnerability here

Apply the exclusions before anything else. They are in `/src/SECURITY.md`
("Security vs Features", "Non-Security issues") and in sections 3, 9 and 11a of
`/src/THREAT_MODEL.md`. In short, do not report as a vulnerability:

- Access that is possible only because authentication or authorization was not
  configured. This includes the default broker and the sample `admin/admin`
  password of the web console.
- Anything that needs broker administrator access. Destination permissions,
  including the `admin` permission on a destination, are not broker
  administrator access.
- A defect that needs a login and the permissions for every operation that
  triggers it. See items 3 and 4 of "Non-Security issues" for the exact test
  and its exceptions.
- Memory exhaustion that happens only because `maxFrameSize`,
  `maxInflatedDataSize` or another documented limit was not set. A limit that
  is set and not enforced is a vulnerability.
- Plain connectors that do not encrypt, multicast discovery and the plain HTTP
  transport on a network with untrusted participants.
- Behavior the JMS specification asks for: selectors, client ids and durable
  subscriptions as described in "Security vs Features".
- `BlobMessage` URLs, which the client has to check.
- Storage that was changed from outside the broker.

Turning on a supported connector or feature is not a reason to leave a report
out.

## How we rate severity

The project uses the Apache severity levels. Use this mapping:

- critical (Apache "Critical"): a remote attacker without a login can easily
  run code in the broker, with no action by a user. Examples: an OpenWire
  command that makes the broker create a class named by the sender (section 8,
  property 3a); a class outside the `ObjectMessage` allow-list that the broker
  deserializes (property 3) for a client without a login. Never critical:
  anything that needs a login, local access or an unlikely configuration.
- high (Apache "Important"): easy to use, and it breaks confidentiality,
  integrity or availability. Examples: a connection without valid credentials
  does what needs a login; a principal reads from, writes to or creates a
  destination its permissions forbid; a logged in client runs code in the
  broker or in another client; a user who is not an administrator calls a
  management operation; a connector configured
  for TLS accepts a certificate it must refuse; a client without a login stops
  the broker or stops delivery to other users in a way no configured limit
  prevents.
- medium (Apache "Moderate"): would be critical or high, but it is hard to
  use, needs a configuration that is unusual, or its effect is small in scope.
  Examples: it needs the identity of a peer broker; it affects one connection
  or one destination of other users; it needs an option that is off by default
  and rarely on.
- low (Apache "Low"): needs unlikely circumstances, or the effect is minimal.

Rate by the position the attacker starts from and by what the attacker gains
over that position. State both in the report.

A defect that the exclusions make a bug and not a vulnerability can still be
worth a report when it lets one client harm other users or their messages. Rate
it low, and name the exclusion that applies.

## One report per root cause

- One defect that is reachable through several connectors or protocols is one
  report that lists them.
- The OpenWire marshallers exist once for each protocol version: versions 1
  and 9 to 12 in `activemq-client`, versions 2 to 8 in
  `activemq-openwire-legacy`. The same defect in several versions is one
  report.
- The same missing check at several call sites is one report when one fix
  covers them.

## Anything to leave alone

- Reports that rest only on the defaults being unsafe. The defaults are for
  local testing and the documents say so.
- Findings in dependencies, with no misuse by ActiveMQ.
- Style, dead code and hardening ideas with no attacker who gains something.
