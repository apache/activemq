# How we would like patches made

A patch is a proposal for the maintainers. It is reviewed, tested and often
changed before it is merged.

## Size and scope of a fix

- As narrow as possible. Fix the root cause in the place where the check
  belongs, and nothing else. No refactoring, no renaming, no reformatting of
  lines the fix does not need.
- One root cause in one patch. When the same check is missing at several call
  sites, fix all of them in the same patch.
- No new dependencies and no dependency upgrades.
- Keep what users rely on: public and protected API, the wire formats
  (OpenWire versions 1 to 12 and the other protocols), the format of the KahaDB
  and JDBC stores, the names and defaults of configuration options, and JMX
  attribute names. If the fix cannot keep one of these, do not patch around it.
  Say so in the report.
- A check that refuses input from the network refuses it early, before state is
  changed, and ends the connection or fails the request the way the code near
  it already does. Use the exception types already in use there.
- Keep error messages and log lines short and functional. Do not copy input of
  the sender into them without a bound on its length.
- The OpenWire marshallers are generated code, one package for each protocol
  version: versions 1 and 9 to 12 in `activemq-client`, versions 2 to 8 in
  `activemq-openwire-legacy`. Make a change in every version that has the
  defect, and in `activemq-openwire-generator` when the generated code itself
  has to change.

## Code style

- Follow the file being changed: four spaces, no tabs, the import order and
  brace style already there.
- Main code compiles at the Java level of the root `pom.xml`. Code for a newer
  Java version exists only in the versioned source directories
  (`src/main/java21`, `src/main/java24`); change those only when the defect is
  in them.
- Few comments. Comment only what the code does not show, in plain words.
- New files start with the Apache license header that the other files have.
  No author tags.

## Tests

- Every patch comes with a regression test that fails without the fix and
  passes with it.
- JUnit 4, as the rest of the tests. Put it in `src/test/java` of the module
  that holds the fix, or in `activemq-unit-tests` when it needs a broker
  together with a client.
- A test starts its own broker in the test JVM, without persistence unless the
  defect is in a store, and with connectors on port 0. No fixed ports, no
  fixed sleeps: wait for a condition with a time limit.
- Test through the network path an attacker would use, not only the method
  that was changed. Where several connector types reach the code (`tcp`, `nio`,
  `ssl`, `auto`), cover them.
- Run the existing tests of the changed class and its package, and name in the
  report what was run.

## Branch and commit message

- Against the `main` branch.
- One commit. The subject line says in plain words what the code does after
  the change. The body says why, and what a user will notice.
- Describe the behavior, not the attack. Fixes are prepared before a
  vulnerability is disclosed, so the commit message has no severity and no
  steps to reproduce.
- Say in the report whether the patch applies to the supported branches named
  in `/src/SECURITY.md`. The 5.19.x branch uses `javax.jms` where `main` uses
  `jakarta.jms`.
