# Apache ActiveMQ Security Policy

## Active Versions

| Version | Supported          | Note |
| ------- | ------------------ | ---- |
| 6.4.x   | :white_check_mark: |      |
| 6.3.x   | :white_check_mark: |      |
| 6.2.x   | :x: | |
| 6.1.x   | :x: | |
| 6.0.x   | :x: | | 
| 5.19.x   | :white_check_mark: | Except for EOL dependencies: Spring and Jetty |
| <= 5.18.x | :x:                | |

## Reporting a Vulnerability

For information on how to report a new security problem please see [here](https://www.apache.org/security/).
Our existing security advisories are published [here](https://activemq.apache.org/security-advisories).

## ActiveMQ's Security Severity Rating system

Apache ActiveMQ has adopted Apache's Security Severity system. This rating system 
was designed to provider users a simple range of severity to plan their updates 
accordingly.

The CVSS scoring system is complex and there are gaps in the definitions that 
can lead to prolonged negotiation over security scoring. 

The Apache Security Severity system provides a fair balance to users and researchers, 
while easing the effort required by the Apache ActiveMQ volunteers.

## ActiveMQ Security Recommendations

Apache ActiveMQ's flexibility and wide ranging set of capabilities and features lends
itself to being exposed to security vulnerabilities, especially ones from third-party
projects such as Spring and Jolokia.

Apache ActiveMQ project recommends applying defense-in-depth and security-first to provide layers of security to environments running production workloads.

Layers of security provide valuable options to prevent attacks, and to provide a buffer for when vulnerabilities at any layer are reported to provide reasonable time to test and apply fixes without impacting business-critical messaging traffic.

Users are expected to secure their environments

1. The Web Console and Jolokia REST API are not designed to be exposed to the public Internet. Only admins should be granted access.

2. Require user authentication and authorization for all connectivity including JMX, Jolokia, REST API and the web console.

3. Require SSL connections on all transport connectors.

4. Disable transport connectors for protocols that are not used by application clients.

5. Configure an appropriate [maxFrameSize](https://activemq.apache.org/components/classic/documentation/configuring-wire-formats) on transports for your use case to prevent OOM DOS. The default XML configuration defaults to 10 MB but this can be adjusted as needed. 

6. Two-way SSL is the recommended security mechanism for identity and authentication of application clients.

7. Stay current with Java JDK updates

8. Use highest possible security SSL protocol and algorithms.

9. Limit inbound and outbound network connectivity to and from an ActiveMQ server.

10. Do not run the broker using the root user, instead create a user account to use for the broker. Users are expected to secure their OS and their file system with proper permissions and controls. The broker does not try and limit access to files, it relies on the operating system to do so.

11. Normal users need permission to create advisory topics but should generally **not** be given permission to read/write to those topics as those messages are meant for admins. A notable exception is for temporary destination advisory topics. For more information see the authorization section [here](https://activemq.apache.org/components/classic/documentation/security#authorization).

12. Specify maxUncommittedCount (Broker) and maxDestinations (PolicyEntry) to prevent DoS attacks.

    Also specify maxOpenLocalTransactionsPerConnection (Broker) to cap how many local transactions a single connection may hold open at once, and maxOpenTransactions (Broker) for a broker-wide cap on local and XA transactions across all connections. XA transactions count only toward maxOpenTransactions, because a branch can be joined from several connections and a prepared one outlives its connection; set maxOpenTransactions if clients use XA. Both default to -1, which disables the check; 0 permits no client transactions. The recommended starting value for the per-connection limit is 1000, and operators need to adjust it to their environment: it must stay above the number of local transactions a legitimate client holds open at once on one connection, for example a pooled connection shared by many transacted sessions. The per-connection default is expected to become 1000 in 7.0. The limits apply to transactions that clients begin. Transactions the broker starts itself (prepared XA transactions recovered at startup, and the local transaction a virtual topic with transactedSend uses for its fan-out) are counted toward maxOpenTransactions but are never refused.

    OpenWire over the HTTP tunnel (`http://`, `https://`) sends a refused begin, like any other broker error, to the client as XML. On Java 17 and later, both the broker and the client JVM need `--add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.util=ALL-UNNAMED` to write and read the exception. `bin/activemq` sets them for the broker; embedded brokers and client applications must add them. Without them the HTTP connection fails instead, and its other open transactions are rolled back.

13. Administrators are expected to change the default password (and optionally the default 'admin' user id)

14. Recommend enabling connection authorization for network connections and allowed userName-to-clientId mapping. (v6.4.0 and higher)

15. Recommend enabling IP allow/deny lists on all transport connectors. (v6.4.0 and higher)

### Revoking destination read access

A runtime change that removes destination read permission applies to new
consumers, including those created on connections that are already open. It
does not re-authorize existing consumers or close their connections. Those
consumers may continue to receive newly published messages.

To stop delivery to affected consumers, administrators are expected to close
all connections carrying those consumers after the updated ACL takes effect.
Closing a shared or pooled connection can interrupt other sessions on that
connection. Administrators decide when to close connections based on their
revocation requirements; allowing existing sessions to drain does not revoke
read access immediately.

### Multicast discovery and HTTP transports

Multicast discovery and plain HTTP (`http://`) transports are not secure protocols.
Use them only on trusted networks and with caution; do not expose them to
untrusted hosts or shared networks with untrusted participants.

Multicast discovery does not authenticate announcements. Enabling it trusts the
participants that can send discovery packets to supply connection URIs. This
applies to network connectors, discovery clients, and proxy connectors using
multicast discovery, including `fanout:multicast://default`. Discovery can cause
outbound connections or transport side effects before broker authentication;
enabling broker authentication does not authenticate discovery packets. Isolate
the discovery network, restrict access to proxy ports and outbound destinations,
or disable multicast discovery and configure explicit peer addresses instead.

Plain HTTP provides no transport encryption or integrity protection. For secure
messaging, use a TLS-enabled transport such as `ssl://`, preferably with two-way
TLS.

Reports that depend on an untrusted participant injecting or altering traffic on
these trusted-only networks are outside the supported security model. This
includes forged discovery announcements that direct outbound requests (SSRF),
trigger embedded broker creation, or exhaust resources through those actions.
This exclusion does not cover independent authentication or authorization
bypasses, or failures of configured TLS or other security controls.

### Wildcard publishing authorization

`DefaultAuthorizationMap` (including the standard XML `<authorizationMap>`),
`SimpleAuthorizationMap`, and Cached LDAP authorization maps require one write
grant that covers the entire non-temporary wildcard publish pattern. Subclasses
inherit this check in addition to their existing write ACL rules.

For example, a user whose only write grant is `app.alice.>` can publish to
`app.alice.*` but not to `app.*.jobs`. Two grants that only together cover a
pattern do not allow it.

Other `AuthorizationMap` implementations keep their existing write rules, and
the broker does not enforce full-pattern coverage for them. Custom providers can
implement `WildcardPublishAuthorization` to add that check to their write ACLs.
The legacy `LDAPAuthorizationMap` does not need it, because it looks up the exact
name of the destination.

The check applies to new messages. A queue with a wildcard in its name that was
filled before the upgrade still delivers its messages to matching consumers.

## ActiveMQ Security Improvement Project

The Apache ActiveMQ team has initiated a security hardening project to move from a default configuration that is geared for developer testing and learning to a secured-by-default stance.

1. Enhancements to the SSL authentication plugin to fix wantAuth mode

2. [Done] Updates to SSL handling to allow configuring per-transport and per-network connector SSL keys

3. [Done] Refactoring of Jetty service to use Jetty-provided configurations instead of Spring-style configuration for Jetty service used by API and web console.

4. [Done] Limiting XBean URI schemes

5. Long-term: Replace Spring as the primary means of configuring and booting Apache ActiveMQ servers.

6. [Done] Add allow/deny lists to transport connectors to limit IP addresses

7. [Done] VM Transport creation blocks the XBean factory by default

8. [Done] Limit the maximum size of uncompressed message bodies with the `maxInflatedDataSize` and `maxInflatedDataSizeRatio` settings.

9. [Done] Validate all size values during unmarshalling before using those sizes for allocating buffers

10. [Done] The WebConsole and Jolokia have been restricted to only admins.

11. [Done] Authorize connection clientIds allowed for given userId

12. [#2595] Add support for Post Quantum Cryptography

## Security vs Features

AI code scanning tools often mistaken designed features as a security issue. It is the responsibility of the reporter to review AI output and verify if it's a real issue. There has been a large number of invalid submissions that could be avoided by simply reviewing the JMS spec and the features of the broker itself.

Some of the most common reported examples:

1. JMS Selectors - An optional query parameter designed to filter messages on a queue or topic that is not security related. It is used by clients to consume a subset of messages on the destination instead of all messages. However, if a client is authorized for a destination it is always free to consume all the messages if it chooses so by simply not setting the selector. Therefore any reports showing issues with selectors allowing the consumption of extra messages would be considered a bug and not a security issue as long as it doesn't escape the destination the client is authorized for.

2. ClientId - A non-secret unique identifier used to provide once-and-only-once delivery that are designed to be used between connections and be deleted. The JMS spec specifically allows any authorized connection to use the same clientid as long as it isn't currently in use. Some protocols, such as MQTT, also allow link stealing and taking over if in use.

3. Durable Subscriptions - The JMS spec allows authorized connections to connect to any existing durable subscription (combination of client id and subscription name) as long as it is offline. Authorized clients are allowed to delete the durable subscriptions as well even if they didn't create it.

4. BlobMessages - Blob message support is a side-channel for moving large messages with the JMS API by routing the large message through a different endpoint such as http, sftp or scp. Clients using BlobMessages are responsible for validating the authenticity and validity of the uri provided by the received message before taking any action such as downloading or deleting the file. ActiveMQ recommends using SSL secured transports, with two-way SSL as the most preferred.

## Non-Security issues

1. Attacks that are only possible because the relevant authentication or authorization control was not configured. Users are expected to configure security for their deployment.

2. Attacks that require the attacker to have been granted broker administrator access. This does not exclude a non-admin bypassing an admin-only restriction on the Web Console, Jolokia, or another management interface. Ordinary messaging credentials and destination-level permissions (including the `admin` permission to create or remove destinations) are not broker administrator access.

3. **Attacks requiring authentication and authorization.** We generally treat
   a defect as a product bug, not a security vulnerability, if exploiting it
   requires the attacker to authenticate successfully and already hold the
   separate permissions needed to perform the operations that trigger it.
   The test is which operations the attacker must be authorized to perform,
   not whether every resulting effect was authorized. The exclusion does not
   apply if the attack bypasses an authentication or authorization check
   required to perform a triggering operation.

   In rare cases, the project may, at its discretion, refer an otherwise
   excluded report for security review. Any CVE assignment follows the ASF
   security process.

4. **Attacks requiring authentication only.** If exploiting a reported issue
   requires the attacker to authenticate successfully, but does not require
   any additional permissions, we may treat it as a product bug when both of
   the following are true:

   - The triggering operation is documented as available to all authenticated
     users.
   - The impact is confined to the caller's own session or resources, or is
     explicitly excluded by the threat model.

   A missing authorization check does not establish that
   the operation is intended for all authenticated users. This clause does not
   apply if the defect defeats a configured security control, grants access to
   another user's data or privileges, or disrupts service for other users beyond
   ordinary contention from authorized traffic.

   The conditions and exceptions in this clause apply to authentication-only
   reports, not to reports covered by item 3.

5. DoS attacks caused by OOM because users did not configure a maxFrameSize or maxInflatedDataSize which are designed to limit the size of messages in memory.

6. Attacks that depend on exposing multicast discovery or plain HTTP transports
   to untrusted network participants. See [Multicast discovery and HTTP transports](#multicast-discovery-and-http-transports)
   for the trust requirements and limits of this exclusion.

7. Continued delivery to an already-authorized consumer left connected after
   a runtime read ACL change is not an authorization bypass. See
   [Revoking destination read access](#revoking-destination-read-access). This
   does not exclude a bypass of the updated ACL when creating a new consumer.

Enabling a supported connector or feature is not itself a reason to exclude a
report.

## Threat Model

What the project treats as in scope and out of scope, the security
properties it provides and disclaims, the adversary model, and how
findings are triaged are documented in [THREAT_MODEL.md](./THREAT_MODEL.md).
