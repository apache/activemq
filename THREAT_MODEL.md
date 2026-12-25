<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/legal/release-policy.html -->

# Apache ActiveMQ — Threat Model

## §1 Header

- **Project:** Apache ActiveMQ — the 6.x and 5.x message broker and
  its Java client.
- **Version binding:** The [active versions in `SECURITY.md`](./SECURITY.md#active-versions)
  define the supported release lines and dependency exceptions. Reports
  against unsupported lines may inform triage on supported lines, but those
  unsupported lines are not eligible for fixes.
- **Date:** 2026-11-03
- **Author:** ASF Security team, drafted via the threat-model-producer
  (Scovetta) rubric at the ActiveMQ PMC's request (path 3).
- **Reporting cross-reference:** Report suspected violations of §8, or
  potential security impacts not covered by the model, privately per
  [`SECURITY.md`](./SECURITY.md#reporting-a-vulnerability) and the ASF process
  at <https://www.apache.org/security/>. See §3 for exclusions and §13 for
  dispositions.
  Existing advisories are published at
  <https://activemq.apache.org/security-advisories>.
- **Status:** Draft / awaiting maintainer review — 2026-07-04.
- **Provenance legend:** *(documented)* = stated in ActiveMQ's own docs,
  `SECURITY.md`, website, or default config; *(maintainer)* = confirmed by a
  PMC member through this process; *(inferred)* = reasoned from architecture,
  default config, or domain knowledge and **not yet confirmed** — every
  *(inferred)* claim has a matching numbered question in §14.
- **Draft confidence:** ~54 *(documented)* citations / 0 *(maintainer)* / 22
  *(inferred)* tags (mapping to the 10 §14 questions). This is a first
  public-artifact draft built from ActiveMQ's `SECURITY.md`, website, and
  default config; the balance should shift toward *(maintainer)* as the PMC
  reacts.

**What ActiveMQ is.** ActiveMQ is a Java message broker: a
long-running server process that accepts connections from message producers and
consumers over one or more wire protocols (OpenWire, AMQP, MQTT, STOMP,
WebSocket), routes and stores messages on queues and topics, and enforces
optional authentication and authorization. It ships a Java client library, a
persistence layer (KahaDB or JDBC), a management surface (JMX plus a
Jetty-hosted web console), and the ability to link brokers into a
network-of-brokers. It is a network-facing daemon, not an in-process library —
so the threat model is dominated by the boundary between untrusted network
clients and the broker, and by the operator's configuration choices.

---

## §2 Scope and intended use

ActiveMQ is deployed as a **standalone or clustered broker daemon**,
typically as backing message infrastructure for an application or integration
layer. It is also **embedded in-process** (broker + VM transport) inside host
applications, and its **client library** is linked into producers and
consumers. *(documented — embedded broker and VM transport are first-class
documented deployment modes)*

Because it is a network service, there is no single "caller". The roles that
matter, each with its own trust level:

- **Client / connection (untrusted by default):** any party that can open a TCP
  (or WS/HTTP) connection to an enabled transport connector. Until an
  authentication plugin is configured, a client is anonymous. *(documented —
  default `activemq.xml` ships auth/authz plugins disabled)*
- **Authenticated principal (semi-trusted):** a client that has passed JAAS or
  `SimpleAuthenticationPlugin` login and holds a set of group memberships,
  scoped by authorization entries. *(documented — JAAS / authorization docs)*
- **Operator / administrator (fully trusted):** whoever controls broker
  configuration, credentials, or the management plane. Destination-level
  `admin` permission is not broker administrator access. *(documented —
  `SECURITY.md`, authorization docs)*
- **Peer broker (authenticated but adversarial):** the other end of a
  network-of-brokers link. Holds a legitimate identity but can behave
  arbitrarily. *(inferred — see §14 Q9)*

### Component-family table

| Family | Representative entry point | Touches outside the process | In this model? |
| --- | --- | --- | --- |
| OpenWire transport & protocol | `tcp://0.0.0.0:61616` OpenWire connector; `activemq-openwire-legacy` | Network (untrusted clients) | **In** |
| Alternate wire protocols | AMQP `5672`, STOMP `61613`, MQTT `1883`, WS `61614` connectors | Network (untrusted clients) | **In** (when enabled) |
| JMS `ObjectMessage` payload deserialization | Java serialized message bodies; `SERIALIZABLE_PACKAGES` allow-list | Network → JVM object graph | **In** |
| Authentication & authorization | JAAS login modules, `SimpleAuthenticationPlugin`, `authorizationEntry` | Filesystem (property files), LDAP | **In** |
| Web console / management REST | Jetty admin app on `8161`, Jolokia/JMX-over-REST | Network (management plane) | **In** |
| JMX management surface | RMI/JMX MBean server | Network / local management | **In** |
| Persistence store | KahaDB files, JDBC store | Filesystem / database | **In** (integrity/availability of stored messages) |
| Network-of-brokers | `networkConnector` broker-to-broker links | Network (peer brokers) | **In** |
| Java client library | `ActiveMQConnectionFactory`, OpenWire client marshaller | Network (broker → client) | **In** |
| Multicast discovery | Network connectors, discovery clients, proxy connectors using `fanout:multicast://default` | Network (discovery announcements and advertised destinations) | Trusted-network use only; forged announcements from untrusted participants are **Out** — see §3 |
| Plain HTTP transport | `http://` messaging transport | Network (plaintext HTTP traffic) | Trusted-network use only; traffic injection/interception is **Out** — see §3; independent security-control failures remain **In** |
| Bundled examples / demos / `conf/` samples | `examples/`, sample `activemq.xml`, `credentials.properties` | Varies | **Out** — see §3 |

---

## §3 Out of scope (explicit non-goals)

- **Access allowed because the relevant authentication or authorization
  control was not configured.** The sample broker ships messaging auth/authz
  disabled; access permitted only because a relevant control is absent is a
  configuration gap. That does not excuse a failure of a configured control
  or an independent security property. *(documented — `SECURITY.md`)*
- **Attacks that require granted broker administrator access.** An actor who
  must already control broker configuration or hold operator rights is out of
  scope. Reaching an admin-only operation without those rights is not excluded.
  An operator setting up the deployment or destination before the attack does
  not grant the attacker admin rights. *(documented — `SECURITY.md`)*
- **Defects triggered through authenticated operations.** Apply the two
  clauses in [`SECURITY.md` → Non-Security issues](./SECURITY.md#non-security-issues).
  If an attack requires the caller to authenticate and already hold the
  separate permissions for the triggering operations, classify it as `BUG`
  unless it bypasses a check required for one of those operations or the
  project exercises its discretion under item 3 to refer the report for
  security review. For reports that require login but no separate
  authorization, apply item 4 instead.
- **Resource exhaustion due to an omitted applicable limit or ordinary workload
  sizing.** OOM because the operator omitted bounds such as `maxFrameSize` or
  `maxInflatedDataSize` is excluded. The project also recommends settings such
  as `maxUncommittedCount` and `maxDestinations` to limit resource usage. This
  does not exclude a dispatch or other availability defect merely because it
  presents as a denial of service. *(documented — `SECURITY.md`; see §14 Q7/Q8)*
- **JMS-specification behaviors that look like access-control gaps but are
  not:** message selectors filtering *within* a destination the principal is
  already authorized for; `ClientId` identifier semantics per the JMS spec;
  durable-subscription access by an already-authorized connection. *(documented
  — `SECURITY.md` "not security issues" list)*
- **`BlobMessage` URI fetching.** The URIs a `BlobMessage` references are the
  client's responsibility to validate; the broker does not vouch for them.
  *(documented — `SECURITY.md`)*
- **Attacks relying on untrusted access to multicast discovery or plain HTTP
  transport networks.** These protocols are for trusted networks only and must
  be used with caution. Multicast announcements are unauthenticated; their
  connection URIs are trusted input. Reports based on forged announcements
  causing outbound requests (SSRF), embedded broker creation, or resource
  exhaustion through those actions are out of model, including through network
  connectors, discovery clients, and proxy connectors. Plain HTTP does not
  provide transport confidentiality or integrity. Independent authentication or
  authorization bypasses and failures of configured TLS or other security
  controls remain in scope. *(documented — `SECURITY.md`, "Multicast discovery
  and HTTP transports")*
- **Bundled examples, demos, and the sample `conf/` files** (including the
  `admin/admin` web-console credentials and `credentials.properties`
  placeholders). These exist for out-of-the-box startup and local
  experimentation and are not a production posture; they are threat-modeled
  separately (i.e. not at all as a security guarantee). *(confirmed — see §14
  Q1)*
- **Third-party JAAS back-ends, LDAP servers, JDBC databases, and the JVM/TLS
  stack themselves.** ActiveMQ integrates with them; their own vulnerabilities
  are out of this model (though our *use* of them is in scope). *(confirmed —
  see §14 Q2)*
- **ActiveMQ Artemis.** Separate codebase, separate model. *(documented)*

---

## §4 Trust boundaries and data flow

The primary trust boundary is the **transport connector**: the moment bytes
arrive from a network client and are unmarshalled into broker-internal
protocol commands and message objects. Everything a client sends — protocol
frames, headers, destination names, selectors, and message bodies — is
untrusted until an authentication plugin has established a principal, and
remains authorization-scoped thereafter. *(confirmed — see §14 Q3)*

Secondary boundaries:

- **Management plane (web console / JMX / Jolokia) vs. broker core.** The
  management surface is intended for operators, not clients; reaching it is a
  distinct boundary from reaching a transport connector. *(confirmed — see §14
  Q4)*
- **Broker vs. persistence store.** KahaDB files and the JDBC database are
  trusted storage: the broker assumes it is the only writer and that the store
  has not been tampered with out of band. *(confirmed — see §14 Q5)*
- **Broker vs. peer broker.** A network-of-brokers link crosses into another
  administrative domain's broker. *(confirmed — see §14 Q9)*

**Reachability precondition per family** (the test a triager applies before
anything else):

Reachability is necessary, not sufficient. Identify the permissions needed to
trigger the defect and apply the exclusions in §3. Where no exclusion applies,
evaluate the resulting impact against §8 and triage under §13. Enabling a
supported connector or feature is not itself an exclusion.

- OpenWire / AMQP / MQTT / STOMP / WS finding — in-model only if reachable from
  bytes an unauthenticated or authenticated *client* can send to an
  **enabled** connector. A finding in `activemq-openwire-legacy` reachable from
  a crafted OpenWire command is the canonical in-model case (this is the
  CVE-2023-46604 class). *(documented — advisory history)*
- `ObjectMessage` deserialization finding — in-model only if the offending
  class is inside the configured `SERIALIZABLE_PACKAGES` allow-list (or the
  operator/client has widened it). A gadget outside the allow-list that is
  nonetheless deserialized is a `VALID` allow-list-bypass finding; a gadget the
  operator explicitly allow-listed is out of model. *(documented — allow-list
  docs; see §11a)*
- Authorization finding — in-model only if a principal reaches a destination or
  operation their granted `read`/`write`/`admin` entries should forbid.
  *(documented — authorization docs)*
- Web-console / Jolokia / JMX finding — in-model if an actor without operator
  rights can reach an operation intended to require them. *(confirmed — see
  §14 Q4; `SECURITY.md`)*

---

## §5 Assumptions about the environment

- **Runtime:** a JVM of the version the release line targets, with a
  conformant TLS provider. Java serialization semantics are assumed to be the
  standard JDK's. *(confirmed — see §14 Q6)*
- **Clock / TLS:** message expiry, TLS certificate validation, and JAAS
  credential checks assume a correct system clock and a correctly configured
  trust store. *(confirmed — see §14 Q6)*
- **Filesystem:** the KahaDB data directory, JAAS property files
  (`users.properties`, `groups.properties`), keystores, and `activemq.xml` are
  on storage writable only by the broker's OS user and trusted operators. The
  broker assumes exclusive ownership of its KahaDB directory. *(confirmed — see
  §14 Q5)*
- **Network placement:** the broker expects the operator to place it behind
  appropriate network controls; the project's stance is defense-in-depth
  (authentication, SSL/TLS, network restrictions, OS-level permissions) and the
  defaults are for developer testing, not production. *(documented —
  `SECURITY.md`: "Users are expected to secure their environments")*
- **Trusted-only protocols:** operators isolate multicast discovery and plain
  HTTP transports from untrusted participants, including on shared local
  networks. Broker authentication does not authenticate discovery announcements
  or prevent all discovery-triggered side effects before authentication.
  *(documented — `SECURITY.md`)*
- **Credential reload:** from 5.12 onward, JAAS property files are re-read only
  if `reload=true` is set; otherwise credentials are read once at startup. An
  operator who expects live credential revocation without that flag is
  mis-assuming. *(documented — security docs)*

**What the broker does to its host (negative-side-effect inventory).** The
broker *does* open listening sockets (per enabled connectors), open outbound
sockets (network-of-brokers, LDAP, JDBC, `BlobMessage` fetch by clients), read
and write its KahaDB directory, read environment (`ACTIVEMQ_OPTS`,
`ACTIVEMQ_HOME`), and start a JMX/RMI server and a Jetty container when those
are enabled. It is a full daemon and makes **no** "no-side-effects" promise.
The relevant question for an integrator is not *whether* it touches the host
but *which* connectors and management surfaces are enabled. *(confirmed — see
§14 Q7)*

### §5a Build-time and configuration variants

ActiveMQ's security envelope is dominated by **runtime configuration**, and
several load-bearing knobs ship in their less-secure state so the sample broker
starts unattended. This is the crux of the model: most "vulnerabilities"
reported against a default install are configuration gaps (§3), and the
maintainer stance below is what licenses that call.

| Knob | Default | Effect on the model | Maintainer stance |
| --- | --- | --- | --- |
| Authentication plugin (JAAS / `SimpleAuthenticationPlugin`) | **disabled** in sample `activemq.xml` | With it off, all clients are anonymous | Dev-convenience; operator must enable — *(documented, `SECURITY.md`)* |
| Authorization plugin (`authorizationPlugin` / `authorizationEntry`) | **disabled** in sample config | With it off, any connected client can use any destination | Dev-convenience; operator must enable — *(documented)* |
| Wildcard and composite authorization (`wildcardAuthorizationPlugin`) | **disabled** in sample config | Restricts use of wildcard and composite destinations independently when rules exist for that kind | Enable and scope rules alongside ordinary destination ACLs — see [`SECURITY.md`](./SECURITY.md#restricting-wildcard-and-composite-destinations) |
| Enabled transport connectors | only OpenWire `tcp://0.0.0.0:61616` enabled; AMQP/STOMP/MQTT/WS commented out | Each enabled connector is a new untrusted surface | Operator opts in per protocol — *(documented, default config)* |
| `wireFormat.maxFrameSize` | `10485760` (10 MB) in default OpenWire URI | Caps a single frame; unset → unbounded-frame OOM | Operator-tunable; OOM when unset is out of model — *(documented, `SECURITY.md`)* |
| `maxInflatedDataSize` | operator-set | Caps decompressed payload; unset → decompression-bomb OOM | Operator must set; OOM when unset is out of model — *(documented, `SECURITY.md`)* |
| `org.apache.activemq.SERIALIZABLE_PACKAGES` (via `ACTIVEMQ_OPTS`) | a default broker-necessary allow-list | Widening (esp. `=*`) re-opens `ObjectMessage` RCE | Narrow list is the supported posture; `*` is explicitly unsafe — *(documented)* |
| Client `setTrustAllPackages(true)` / `setTrustedPackages(...)` | `trustAll` off; default trusted list | Client-side deserialization allow-list; `trustAll` disables it | For testing only per docs — *(documented)* |
| Web Console and Jolokia | admin-only management access; sample `admin/admin` credentials | Broker messaging permissions do not grant management access | Change the sample password and keep management access on restricted networks — *(documented, `SECURITY.md`)* |
| Anonymous access (`anonymousAccessAllowed`) | off unless set (5.4.0+) | Permits unauthenticated connections as `anonymous` | Explicit operator opt-in — *(documented)* |
| SSL/TLS vs. plain connectors | plain TCP OpenWire in default config | Plain connectors carry traffic unencrypted | Operator chooses `ssl://`/`nio+ssl://` for production — *(documented)* |
| IP allow/deny | allow all | network reachable | Operator chooses to enable IP-allow/deny protection for production — *(documented)* |
| Connection authorization | allow network connections and clientIds from any user | With it off, clients may spoof as a network connection or clientId | Operator chooses to enable connection authorization for production — *(documented)* |

**Insecure configuration.** If an impact depends on an operator omitting or
intentionally relaxing the relevant protection, it is out of scope for that
protection (see §3 and §9). Enabling a supported connector or feature is not
itself a security exclusion.

---

## §6 Assumptions about inputs

The broker accepts protocol frames from network clients, message bodies
(including serialized Java objects), management requests, JAAS credentials, and
peer-broker traffic. The following table is the per-surface trust matrix a
triager uses to look up a specific reported sink.

| Surface / message | Parameter | Attacker-controllable? | Caller/operator must enforce |
| --- | --- | --- | --- |
| OpenWire connector (`:61616`) | protocol command bytes, class-type fields | **yes** (any client to enabled connector) | enable authn; keep `SERIALIZABLE_PACKAGES` narrow; patch OpenWire marshaller |
| OpenWire / all connectors | frame size | **yes** | set `wireFormat.maxFrameSize` |
| Compressed payloads | inflated size | **yes** | set `maxInflatedDataSize` |
| Any connector | destination name, headers, selector string | **yes** | authorization entries; treat selectors as filters not access control |
| `ObjectMessage` body | serialized Java object graph | **yes** | allow-list packages; never `SERIALIZABLE_PACKAGES=*` in production |
| `BlobMessage` | referenced URI | **yes** (from producer) | **client** trusts the data of the broker it connects to, so limit who may send with authorization entries; the built-in strategies only fetch, delete or follow a redirect below the upload URL, unless `useMessageUrlOnConsume=true`, `useUploadUrlOnConsume=true` or `allowedRedirectDomains` is set |
| AMQP / MQTT / STOMP / WS | protocol-specific frames | **yes** (when enabled) | enable authn; per-protocol limits |
| JAAS login | username / password / TLS cert | **yes** | correct login-module config; `reload=true` for live revocation |
| Authorization | principal's group memberships | derived from trusted JAAS back-end | keep JAAS store authoritative |
| Web console / Jolokia (`:8161`) | HTTP requests, MBean operations | **yes** if reachable | require auth; change default creds; restrict network |
| JMX | MBean invocations | **yes** if RMI port exposed | restrict/authenticate JMX; do not expose |
| Network-of-brokers | peer commands, forwarded messages | **yes** (peer is adversarial) | authenticate the link; scope forwarded destinations |
| Multicast discovery | advertised connection URIs | trusted input; no sender authentication | isolate discovery traffic; restrict proxy-port access and outbound destinations, or use explicit peer addresses |
| Plain HTTP transport | plaintext requests and responses | trusted-network traffic; no transport integrity | isolate from untrusted participants; prefer correctly configured TLS and peer authentication |
| KahaDB / JDBC store | on-disk / in-DB records | no — trusted storage | OS/DB permissions; exclusive broker ownership |

Size/shape/rate: messages are streamed and may be large; the broker relies on
`maxDestinations`, `maxUncommittedCount`, `maxFrameSize`, `maxInflatedDataSize`, `maximumConnections`
(default `1000` on the sample OpenWire connector), producer flow control, and
memory/store limits to bound resource use — **all of which are operator-tuned**.
*(documented for the named knobs; §14 Q8 for the completeness of this list)*

---

## §7 Adversary model

**Primary in-scope adversary:** a network client that can reach an **enabled
transport connector** on a broker where the operator **has** configured
authentication and authorization. The adversary may be unauthenticated or an
authenticated low-privilege principal. Authentication establishes identity;
it does not make client input trusted. An adversary may be in scope while a
particular report about operations they are permitted to perform is excluded
from security triage under §3. *(see §4 and §14 Q3)*

**Also in scope:** a network attacker on the path of a plaintext connector,
subject to the trusted-only multicast/plain HTTP exclusions in §3 and §9, and an
**authenticated-but-Byzantine peer broker** on a network-of-brokers link.
*(confirmed — see §14 Q3, Q9; trusted-only exclusions documented in `SECURITY.md`)*

**Explicitly out of scope:**

- **The operator/administrator.** An actor already granted broker operator
  rights is trusted; reaching a management interface does not itself establish
  those rights. *(documented — `SECURITY.md`)*
- **An actor relying on the absence of the relevant control.** Access allowed
  only because the applicable auth/authz or IP access rule was not configured
  is a configuration gap, not a bypass. This does not exclude failures of
  independent security properties. *(see §3)*
- **A local attacker with filesystem access to the KahaDB directory, keystores,
  or credential files.** Storage is trusted. *(confirmed — see §14 Q5)*
- **Attackers exploiting the operator's failure to set documented resource
  bounds.** OOM from unset `maxUncommittedCount`, `maxDestinations`,
  `maxFrameSize`/`maxInflatedDataSize` is excluded.
  *(documented)*

---

## §8 Security properties the project provides

Each property states its relevant configuration prerequisites. An unrelated
security setting does not determine whether that property applies. See §5a
and §10 for the recommended deployment posture.

1. **Client authentication.** Given a configured JAAS or
   `SimpleAuthenticationPlugin`, the broker rejects connections that do not
   present valid credentials (or a valid TLS client cert, per config).
   *Violation symptom:* an unauthenticated connection performs
   authenticated-only operations. *(documented — authentication docs)*
2. **Destination authorization.** Given a configured authorization plugin, the
   broker enforces destination `read`/`write`/`admin` permissions from the
   principal's group `authorizationEntry` set (wildcards included). Advisory-topic
   access follows the documented rules. For consumers, the broker checks `read`
   permission at creation, even on an existing connection; it does not
   re-authorize existing consumers after a runtime read ACL change (see §9).
   When `wildcardAuthorizationPlugin` governs a destination kind, it also
   checks whether the requested wildcard or composite is allowed for producing,
   consuming, or destination creation, including sends that select a destination
   per message. The plugin does not establish ownership of durable subscriptions
   or revalidate each topic already associated with a durable subscription.
   Reusing a client ID does not grant destination read permission.
   *Violation symptom:* a new consumer is admitted, a message is produced, or
   a destination is created despite the applicable ACL or plugin rule denying
   that operation.
   *(documented — authorization docs, `SECURITY.md`)*
3. **Deserialization allow-listing for `ObjectMessage`.** With the default (or
   a narrowed) `SERIALIZABLE_PACKAGES` list, the broker and client refuse to
   deserialize classes outside the allow-list, blocking arbitrary-gadget
   `ObjectMessage` RCE. *Violation symptom:* a class outside the configured
   allow-list is instantiated during message unmarshalling. *Severity:*
   security-critical (RCE — this control exists because of CVE-2015-5254).
   *(documented — allow-list docs)*
3a. **OpenWire protocol unmarshalling does not instantiate arbitrary
   classpath classes.** The OpenWire marshaller must not be coercible into
   reflectively constructing attacker-named classes from protocol fields.
   *Violation symptom:* a crafted OpenWire command causes arbitrary class
   instantiation / command execution. *Severity:* security-critical (this is
   the CVE-2023-46604 class; the property is the *post-fix* guarantee).
   *(documented — advisory history)*
4. **Transport confidentiality/integrity when TLS is configured.** On
   `ssl://` / `nio+ssl://` connectors with a correct keystore/truststore,
   client-broker (and broker-broker) traffic is encrypted and the endpoint
   authenticated. *Violation symptom:* traffic readable/modifiable on a
   connector configured for TLS, or accepted cert that should be rejected.
   *Severity:* security-critical. *(documented — SSL transport docs)*
5. **Management-surface access control.** The Web Console and Jolokia are
   intended for administrators, and operator-only JMX operations require
   appropriately secured JMX access. *Violation symptom:* an unauthenticated
   user or authenticated non-admin can invoke an operation that requires
   administrator rights despite the applicable access controls. *(documented —
   `SECURITY.md`; see §14 Q4/Q6 for deployment details)*
6. **Resource bounds are honored once set.** When the operator sets
   `maxUncommittedCount`, `maxDestinations`, `maxFrameSize`, `maxInflatedDataSize`, `maximumConnections`, memory/store
   limits, and flow control, the broker enforces them; a single client cannot
   exceed the configured frame/inflation/connection ceilings. *Violation
   symptom:* the broker exceeds a **configured** bound (accepts an oversized
   frame, inflates past the cap). A configured-bound bypass is one kind of
   security-relevant availability failure; it is not the only kind. OOM due
   solely to an omitted applicable bound is out of scope per §3.
   *(documented — `SECURITY.md`, default config)*
7. **Message durability/integrity of the persistence store.** Given exclusive,
   uncorrupted storage, persistent messages survive restart and are delivered
   per their QoS. *Violation symptom:* acknowledged persistent messages lost or
   corrupted absent hardware/OS fault. *Severity:* correctness-critical (data
   loss); not a confidentiality/authz property. *(confirmed — see §14 Q5)*
8. **Connection authorization.** When configured (6.4.0 and later), a user
   can establish only the network connections and use only the client IDs
   allowed by the applicable connection authorization rules. *Violation
   symptom:* a client impersonates a peer broker or uses a `ClientId` that the
   configured rules forbid. *(documented — `SECURITY.md`)*
9. **Broker-provided producer attribution.** Where the broker is configured to
   convey the authenticated producer's identity, that attribution must not be
   replaceable by client-supplied data. This does not make ordinary application
   properties proof of identity; see the [JMSXUserID documentation](https://activemq.apache.org/components/classic/documentation/jmsxuserid)
   for the configuration requirements and anonymous-access caveat.

---

## §9 Security properties the project does *not* provide

- **No security from the default distribution.** Out of the box the broker has
  authentication and authorization **disabled** and ships sample credentials;
  it is not secure until configured. The defaults are for developer testing.
  *(documented — `SECURITY.md`, default config)*
- **No protection for operators against themselves.** The broker trusts actors
  already granted broker administrator rights. A client without those rights
  remains untrusted, even if it is authenticated. *(documented — `SECURITY.md`)*
- **No automatic revocation of existing consumers on a runtime read ACL change.**
  A consumer that was authorized when created may continue to receive newly
  published messages while its connection remains open. This is by design, not
  a bypass of the ACL check for new consumers. See §10 and
  [`SECURITY.md`](./SECURITY.md#revoking-destination-read-access). *(documented)*
- **No unbounded-resource defense by default.** Without `maxUncommittedCount`,
  `maxDestinations`, `maxFrameSize` / `maxInflatedDataSize`
  (and connection/memory limits) set, a client can drive the broker to OOM;
  that is explicitly the operator's bound to set.
  *(documented — `SECURITY.md`)*
- **No availability isolation from ordinary workload on a shared destination.**
  Valid application traffic producing contention within the operator's sizing
  and destination policies is not by itself a security issue. This does not
  classify every broker-induced delivery failure as ordinary contention. A
  failure affecting another principal's traffic should be evaluated on its
  actual impact under §13. *(see §14 Q7/Q8)*
- **No safety when the deserialization allow-list is widened.** Setting
  `SERIALIZABLE_PACKAGES=*` or client `setTrustAllPackages(true)`, or
  allow-listing a package that contains a gadget, re-opens `ObjectMessage`
  deserialization RCE. The allow-list is only as safe as its contents.
  *(documented — allow-list docs)*
- **No transport security on plaintext connectors.** Plain `tcp://`
  OpenWire (the default), and plain AMQP/STOMP/MQTT/WS, carry credentials and
  message bodies in cleartext; confidentiality/integrity require the operator
  to choose an SSL variant. *(documented — OpenWire docs warn "traffic is
  unencrypted")*
- **No security against untrusted participants on multicast discovery or plain
  HTTP transport networks.** Multicast discovery does not authenticate senders
  or establish that advertised connection URIs are safe. Plain HTTP provides
  neither transport confidentiality nor integrity. These protocols require
  trusted networks and caution (§3).
  This does not disclaim independent authentication/authorization guarantees
  or the operation of configured security controls. *(documented — `SECURITY.md`)*

**False friends** (things that look like a security control but are not):

- **JMS message selectors are a *filter*, not an access-control boundary.**
  Selectors filter messages *within* a destination the principal is already
  authorized for; they do not restrict which destinations a principal may
  reach. Reporting "a selector let me see a message" on an authorized
  destination is not a vuln. *(documented — `SECURITY.md`)*
- **`ClientId` is an identifier, not an authentication token.** Normal reuse
  is not a bypass. This does not excuse a violation of configured
  user-to-`ClientId` authorization (§8). *(documented — `SECURITY.md`)*
- **The `SERIALIZABLE_PACKAGES` allow-list is a *package* gate, not a
  gadget-chain analysis.** It bounds which packages may deserialize; it does
  not certify that every class in an allowed package is gadget-free. *(inferred
  — see §14 Q10)*
- **The web console / Jolokia is a management tool, not a client
  authorization layer.** Reaching it is operator-equivalent; it is not scoped
  by JMS `authorizationEntry` permissions. *(inferred — see §14 Q4)*
- **`BlobMessage` URIs are not validated by the broker.** They look like broker
  data but the fetch and its target are the client's trust decision.
  *(documented — `SECURITY.md`)*
- **XA Transaction scope lives across connections** XA Transactions are designed
  (by specification) to be resumed or modified across client connections, provided
  each connection is authenticated and authorized appropriately. XA Transaction
  Ids are similar to a web session id and are designed to be secret between
  unrelated clients, hard to guess, and short-lived.

**Well-known attack classes left to the caller/operator:** Java deserialization
gadget-chain RCE (bounded, not eliminated, by the allow-list); SSRF via
client-controlled URIs (`BlobMessage`, and any operator-configured outbound
fetch); XXE/entity attacks in any XML the operator feeds the broker;
credential-stuffing/brute-force against enabled auth (rate limiting is the
operator's); amplification/DoS from unbounded connections or subscriptions when
limits are unset. *(confirmed except where cited above — see §14 Q10)*

---

## §10 Downstream (operator) responsibilities

The broker's §8 properties hold only if the **operator/deployer** does the
following. This is a contract, not a how-to.

1. **Enable authentication** (JAAS or `SimpleAuthenticationPlugin`) before
   exposing any connector beyond localhost. *(documented)*
2. **Enable authorization** with `authorizationEntry` rules scoped to least
   privilege, including correct `ActiveMQ.Advisory.>` grants. *(documented)*
3. **Set resource bounds:** `maxUncommittedCount`, `maxDestinations`,
   `wireFormat.maxFrameSize`, `maxInflatedDataSize`, `maximumConnections`,
   memory/store usage limits, and producer flow control.
   Unset bounds are your DoS exposure, not the broker's bug. *(documented)*
4. **Keep `SERIALIZABLE_PACKAGES` as narrow as possible**; never `=*` in
   production; never `setTrustAllPackages(true)` outside testing. Only
   allow-list packages you trust to be gadget-free. *(documented)*
5. **Patch promptly** — especially the OpenWire marshaller (CVE-2023-46604
   class) and client library; run a line listed as supported in
   [`SECURITY.md`](./SECURITY.md#active-versions).
6. **Use TLS** (`ssl://` / `nio+ssl://`) for any connector carrying credentials
   or sensitive payloads; the default plain OpenWire connector is not
   encrypted. *(documented)*
7. **Lock down the management plane:** change the `admin/admin` web-console
   credentials, enable console authentication, do not expose Jolokia/JMX to
   untrusted networks, and prefer binding the console to a management
   interface. *(documented — web-console docs; §14 Q4 for exact defaults)*
8. **Enable only the connectors you need** — AMQP/STOMP/MQTT/WS are off by
   default; each you enable is a new untrusted surface to authenticate and
   bound. *(documented — default config)*
9. **Protect storage and credential files:** restrict OS permissions on the
   KahaDB directory, keystores, JAAS property files, and `activemq.xml`; the
   broker assumes exclusive, trusted storage. Set `reload=true` if you need
   live credential revocation. *(documented for reload; §14 Q5 for storage)*
10. **Authenticate and scope network-of-brokers links**; treat a peer broker as
    adversarial. *(confirmed — see §14 Q9)*
11. **Restrict connector IP access**; on 6.4.0 and later, enable the broker's
    IP allow/deny lists as recommended in `SECURITY.md`.
12. **Authorize connections** on 6.4.0 and later; use connection authorization
    to restrict which users can establish network connections or use a given
    `ClientId`.
13. **Use multicast discovery and plain HTTP only on trusted networks and with
    caution.** Isolate them from untrusted participants; restrict access to
    proxy ports and outbound destinations. Prefer explicit peer addresses and
    TLS transports with two-way authentication where supported. Broker
    authentication does not authenticate multicast discovery.
    *(documented — `SECURITY.md`)*
14. **Close connections to revoke read access for existing consumers.** Once
    a runtime read ACL change takes effect, close all connections carrying
    affected consumers to stop delivery. Account for other sessions sharing
    those connections. *(documented — `SECURITY.md`)*
---

## §11 Known misuse patterns

- **Running the sample/default broker in production** with auth/authz disabled
  and sample credentials — treating the developer-convenience defaults as a
  deployment posture. *(documented — defaults are for testing)*
- **Exposing the OpenWire (or any) connector directly to the public internet**
  without authentication or TLS. *(confirmed — see §14 Q3)*
- **Widening the deserialization allow-list** (`SERIALIZABLE_PACKAGES=*` or
  `setTrustAllPackages(true)`) to "make `ObjectMessage` work", re-opening RCE.
  *(documented)*
- **Treating JMS selectors or `ClientId` as security controls** — using a
  selector to "hide" messages or a `ClientId` as authentication. *(documented)*
- **Leaving the web console / Jolokia / JMX reachable** on an untrusted network
  with default or no authentication. *(confirmed — see §14 Q4)*
- **Not setting resource bounds** and then treating the resulting OOM as a
  broker vulnerability. *(documented)*
- **Fetching `BlobMessage` URIs without client-side validation**, enabling
  SSRF/arbitrary-fetch from the consumer. *(documented)*

## §11a Known non-findings (recurring false positives)

These recurring reports are not security findings under the conditions listed.
Do not extend the examples to independent security-control failures.

- **"Authentication/authorization can be bypassed on the default broker."**
  Access allowed only because the relevant control is disabled is
  `OUT-OF-MODEL: insecure-configuration` per §3 and `SECURITY.md`.
- **"Default web-console credentials `admin/admin`."** Use of the unchanged
  sample password is `OUT-OF-MODEL: insecure-configuration` per §3.
  *(documented — `SECURITY.md`; §14 Q1)*
- **"Unbounded memory / OOM on large or compressed messages."** If it occurs
  only because the relevant bound was omitted, this is
  `OUT-OF-MODEL: insecure-configuration` per §3. A bypass of a configured bound
  is `VALID`. *(documented — `SECURITY.md`)*
- **"Java deserialization RCE via `ObjectMessage`."** If the class is outside a
  reasonable `SERIALIZABLE_PACKAGES` list, the allow-list already blocks it —
  `KNOWN-NON-FINDING` unless a genuine allow-list *bypass* is shown (then
  `VALID`). If the operator set `SERIALIZABLE_PACKAGES=*`, it is
  `OUT-OF-MODEL: insecure-configuration`. *(documented)*
- **"Plaintext credentials/traffic on the OpenWire connector."** The default
  connector is plain TCP by documented design; using TLS is the operator's
  choice — `BY-DESIGN` per §9 unless a *configured* TLS connector fails to
  encrypt (then `VALID`). *(documented)*
- **"A message selector returned a message I filtered on"** / **"`ClientId`
  reuse"** / **"durable subscriber saw messages"** on an authorized
  destination — `BY-DESIGN` only if the behavior is documented and does not
  defeat applicable destination or connection authorization rules.
  *(documented — `SECURITY.md`)*
- **"`BlobMessage` SSRF."** URI validation is the client's job; `BY-DESIGN` per
  §3/§9. *(documented)*
- **"Forged multicast announcements cause SSRF, embedded broker creation, or
  resource exhaustion."** Multicast discovery trusts announcement senders and
  advertised URIs, including for network connectors, discovery clients, and
  multicast-backed proxies. Untrusted access violates the trusted-network
  requirement: `OUT-OF-MODEL: trusted-input` per §3/§6. Plain HTTP traffic
  interception or injection likewise violates the trusted-network requirement
  and concerns a property disclaimed in §9. Independent authentication or
  authorization bypasses and failures of configured security controls remain
  eligible for `VALID`. *(documented — `SECURITY.md`)*
- **Findings in `examples/` or bundled demos.** `OUT-OF-MODEL:
  unsupported-component` per §3. *(inferred — see §14 Q1)*
- **Reports against unsupported lines.** Check whether supported lines are
  affected; unsupported lines are not fix-eligible. *(documented —
  `SECURITY.md` supported versions)*

## §12 Conditions that would change this model

- A **new transport protocol** or wire-format command, or a change to OpenWire
  unmarshalling.
- A change to the **default posture** — e.g. shipping auth/authz enabled, or
  changing which connectors or resource bounds default on. (This would move
  several §11a items from out-of-model toward `VALID`.)
- A change to the **deserialization allow-list** default set or mechanism.
- A **new management surface** or a change to web-console / Jolokia / JMX
  default authentication.
- A change to the **supported-version** set in `SECURITY.md`.
- **Model-incompleteness evidence:** an apparent security impact not covered
  by the current properties or exclusions is a `MODEL-GAP`. Review privately
  and update §8 or §9 when the project settles the boundary.

## §13 Triage dispositions

Classify each claimed impact separately. Identify the actor's granted
permissions, the relevant deployment settings, and the affected property or
trust boundary. Apply §3, including the two authenticated-user clauses in
[`SECURITY.md`](./SECURITY.md#non-security-issues), before assigning `VALID` or
`MODEL-GAP`. For availability reports not excluded by §3, distinguish ordinary
contention from a broker defect that blocks other users' delivery; assess the
scope and persistence of the disruption and any configured controls it defeats.

| Disposition | Meaning | Licensed by |
| --- | --- | --- |
| `VALID` | Violates a §8 property through an in-scope adversary or input when the prerequisites for that property are met and no §3 exclusion applies. Security triage eligibility is not a CVE decision. | §3, §6, §7, §8 |
| `VALID-HARDENING` | No §8 property broken, but the API/config makes a §11 misuse easy enough to warrant hardening. Fixed at maintainer discretion; typically no CVE. | §11 |
| `BUG` | A broker defect that remains excluded under one of the authenticated-user clauses in §3, or with no demonstrated security-control failure or other plausible security impact. Fix through the normal bug process once triaged. | §3, §8, §9 |
| `OUT-OF-MODEL: trusted-input` | Requires control of an input the model marks trusted (KahaDB/JDBC store, JAAS back-end data, `activemq.xml`, multicast discovery announcements and advertised URIs). | §3, §6 |
| `OUT-OF-MODEL: adversary-not-in-scope` | Requires operator/admin access or local filesystem access. | §7 |
| `OUT-OF-MODEL: unsupported-component` | Lands in `examples/`, demos, or sample `conf/`. | §3 |
| `OUT-OF-MODEL: insecure-configuration` | The impact depends on the operator omitting or intentionally relaxing a relevant protection (e.g. auth/authz disabled, the applicable resource bound unset, or the deserialization allow-list widened). A supported non-default setting is not sufficient for this disposition. | §3, §5a, §9 |
| `BY-DESIGN: property-disclaimed` | The impact is an intended behavior or concerns a property §9 explicitly does not provide (e.g. selector-as-ACL or `BlobMessage` URI validation). | §9 |
| `KNOWN-NON-FINDING` | Matches a §11a recurring false positive. | §11a |
| `MODEL-GAP` | Plausible security impact not covered by a current property or exclusion. Review privately; this disposition is neither a rejection nor a CVE decision. | §12 |

## §14 Open questions for the maintainers

Each question states a **proposed answer** for the PMC to confirm, correct, or
strike, and names where the answer lands. Grouped in waves.

**Wave 1 — scope & the insecure-default boundary (reshapes §3, §5a, §11a, §13):**

1. *(→ §3, §11a)* We treat the bundled `examples/`, demos, sample
   `activemq.xml`, and the `admin/admin` web-console credential /
   `credentials.properties` placeholders as **out of model** (developer
   convenience, not a production posture), so findings there are
   `OUT-OF-MODEL`. Is the `admin/admin` credential specifically in that bucket,
   or do you consider a shipped default credential a `VALID-HARDENING` item?

   > Users are expected to reset password. The use of admin/admin default
   > credentials is to provide a working out-of-the-box developer and 
   > administrator experience.

2. *(→ §3)* We put third-party JAAS back-ends, LDAP/JDBC servers, and the
   JVM/TLS stack **out of model** (our *use* of them stays in). Correct?

   > Correct, ActiveMQ is a consumer of those systems. 
  
3. *(→ §4, §7, §11)* We state the primary trust boundary is the transport
   connector and the primary adversary is a network client reaching an
   **enabled** connector on an **auth-configured** broker (plus a
   path-plaintext attacker where TLS was not chosen). Confirm this is the right
   framing and that "exposing a connector to the internet unauthenticated" is a
   §11 misuse, not a broker defect.

   > Correct.

**Wave 2 — management plane & storage (reshapes §4, §5, §8, §9):**

4. *(→ §4, §8, §9)* We model the web console (Jetty, `:8161`), Jolokia, and JMX
   as an **operator-only management plane** whose access control is separate
   from JMS `authorizationEntry` permissions, and we're unsure of the exact
   shipped defaults (does the console ship with `authenticate=true`? does it
   bind to `0.0.0.0` or localhost? is Jolokia exposed by default?). Please
   confirm the default authentication state and bind address of the management
   surfaces.

   > Jetty and Jolokia are configured to only listen on localhost (127.0.0.1) 
   > by default and are configured to require authentication and authorization.

5. *(→ §4, §5, §7, §8)* We assume the KahaDB directory, JDBC store, keystores,
   and credential files are **trusted storage** with the broker as exclusive
   writer, and that a local-filesystem attacker is out of scope. Confirm; and
   confirm that message durability/integrity (§8 #7) is a correctness — not a
   confidentiality/authz — guarantee.

   > Correct. 

6. *(→ §5)* We assume a conformant JVM, correct system clock, and correctly
   configured TLS trust store as environmental preconditions. Anything else
   load-bearing (specific JDK floor per line, RMI/JMX assumptions)?
   
   > Non-localhost network access to RMI/JMX must be secured as an 
   > environmental pre-condition. ActiveMQ does not have the ability to 
   > control IP filtering, rate limiting or request limits of RMI/JMX
   > operations.

7. *(→ §5)* Our "what the broker does to the host" inventory says it opens
   listening + outbound sockets, owns its KahaDB dir, reads `ACTIVEMQ_OPTS`,
   and starts JMX/Jetty when enabled — and makes **no** no-side-effects
   promise. Is that inventory complete and correct?

   > Yes. Administrators are responsible to ensure proper system sizing and
   > configuration to meet the expected workload. Running out of file descriptors,
   > using too much memory due to high thread counts or running out of disk 
   > space through normal broker operations is not a DoS, but a misconfiguration
   > of system sizing to the workload.

**Wave 3 — resource bounds, peers, deserialization edges (reshapes §6, §8, §9):**

8. *(→ §5a, §6)* Is the resource-bound set we list (`maxUncommittedCount`,
   `maxDestinations`, `maxFrameSize`, `maxInflatedDataSize`, `maximumConnections`,
   memory/store limits, producer flow control) the **complete** set an operator
   must set to make DoS in-model, or are there others (per-destination limits,
   connection-rate limits)? And is "breach of a *configured* bound" the correct
   line for `VALID` vs `BY-DESIGN`?

   > Add 'maximumProducersAllowedPerConnection' and
   > 'maximumConsumersAllowedPerConnection'. Per-destination limits are needed  
   > for a shared, multi-tenant, or for traffic shaping to settle down noisy
   > neighbors. Valid application traffic causing noisy-neighbor disruption
   > to other applications is not a valid security report for degrading service.

9. *(→ §2, §7, §8, §10)* We model a network-of-brokers peer as
   **authenticated-but-adversarial** and expect operators to authenticate/scope
   the link. Do you provide any safety guarantee across a broker link (e.g.
   forwarded-message authorization), or is a compromised/malicious peer wholly
   the operator's trust decision?

   > Yes, compromised/malicious peer is the operator's trust decision.   
   >   
   > Peer connections are authenticated and authorized with two-way TLS being 
   > the recommended security method. Messages cannot be forwarded unless the 
   > peer is authenticated and authorized to the destinations.
     
10. *(→ §9)* We frame `SERIALIZABLE_PACKAGES` as a **package-level gate, not a
    gadget-chain guarantee** — an allow-listed package containing a gadget is
    the operator's risk, and only an allow-list *bypass* (a class outside the
    list getting deserialized) is `VALID`. Confirm this is the right line, and
    confirm the default trusted-package list is considered gadget-safe by the
    project.
  
   > Correct
---

*End of v0 draft. Provenance counts and every §14 answer should be folded back
in as the PMC reviews; promote *(inferred)* → *(maintainer)* and retire the
matching question as each is resolved.*
