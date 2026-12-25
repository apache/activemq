# How we would like reports written

Reports are read by volunteers of the ActiveMQ project. Scope and severity are
in `threat_model.md` next to this file, and in `/src/THREAT_MODEL.md` and
`/src/SECURITY.md`.

## Layout and length

One or two pages, with these sections in this order:

1. Summary. Two or three sentences: who the attacker is and what they gain.
2. Attacker and preconditions.
3. Affected code.
4. Check against the threat model.
5. Reproduction.
6. Impact and severity.
7. Suggested fix.
8. Other versions.

## What every report should state

Attacker and preconditions:

- The position the attacker starts from: no login, a login with which
  permissions on which destinations, a peer broker, or an administrator.
- The connector and protocol that reach the faulty code (for example
  `tcp` OpenWire, `nio+ssl`, STOMP, MQTT, AMQP, WebSocket, the web console).
  If more than one reaches it, list them all.
- Every broker or client setting the attack needs, and for each one whether it
  is the default, a documented production setting, or unusual.
- Whether a victim has to do something, for example consume a message.

Affected code:

- Module, class, method, and file and line on the scanned commit. Name the
  commit.

Check against the threat model:

- The security property of section 8 of `/src/THREAT_MODEL.md` that is broken.
- The exclusions that were considered ("Non-Security issues" in
  `/src/SECURITY.md`, sections 3, 9 and 11a of the threat model) and why each
  one does not apply. If one does apply, say so at the top of the report.

Reproduction:

- A JUnit 4 test class for the module that holds the faulty code, or for
  `activemq-unit-tests` when it needs a broker. It starts its own broker in the
  test JVM on port 0, with authentication and authorization configured when the
  report depends on them. Give the Maven command that runs it.
- Or a short Java program against the broker in `/opt/activemq`, with the
  broker configuration it needs.
- What happens, and what should happen. Include the relevant lines of the
  broker log or the stack trace.
- Say what was run and what was only read in the code. Do not present a step
  as tested when it was not run.

Impact and severity:

- What the attacker can do afterwards that they could not do before, and who
  is affected: one connection, one destination, all clients, the broker.
- For availability: whether the effect ends when the attacker disconnects, and
  whether a configured limit should have prevented it.
- The severity by the levels in `threat_model.md`, with one sentence of reason.

Other versions:

- Whether the same code is on the supported branches named in
  `/src/SECURITY.md`, as far as the git history in `/src` shows it, and since
  which release the defect exists when that can be found.

## Style

- One root cause in one report. The same defect in several OpenWire versions
  or behind several connectors is one report.
- Start the title with the module, for example
  "activemq-broker: a consumer can ...".
- Plain language. Say what happens, not how bad it sounds.
- No guesses about exploit chains that were not built.
- Markdown is fine. Put code, commands and log lines in code blocks.
