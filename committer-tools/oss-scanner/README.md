# Files for the Anthropic OSS Scanner

Apache ActiveMQ is enrolled in the [OSS Scanner](https://github.com/anthropics/oss-scanner),
a service of Anthropic that scans open source projects for security
vulnerabilities and sends its reports to the security contact of the project.

The enrollment itself is one file in the repository of the scanner,
`projects/activemq/project.yaml`. It names the branch that is scanned, the
address the reports go to, and the four files in this directory:

| File | What the scanner does with it |
|---|---|
| `Dockerfile` | Builds ActiveMQ into the image the scan runs in. The scan has no network, so everything it needs is fetched here. |
| `threat_model.md` | Read before the scan. Points to `THREAT_MODEL.md` and `SECURITY.md` at the root of this repository, and adds how to run tests and a broker in the image and how to rate severity. |
| `report_guidelines.md` | How a report should be laid out and what it has to state. |
| `patch_guidelines.md` | How a proposed patch should be made. |

The scanner reads these files from the `main` branch each time it runs, so a
change here takes effect without a change in the repository of the scanner.
Anthropic looks at a changed `Dockerfile` before the next scan.
Scope and severity belong in `threat_model.md`. The two guideline files change
only how reports and patches are written.

## Trying the image

From the root of the checkout:

    docker build -f committer-tools/oss-scanner/Dockerfile -t activemq-oss-scanner .
    docker run --rm -it --network none activemq-oss-scanner bash

The second command gives a shell in `/src` without a network, as in a scan.
Tests have to pass there:

    mvn -pl activemq-unit-tests test -Dtest=SimpleAuthenticationPluginTest

The repository of the scanner has `tools/check`, which builds the image the
same way the scanner does.

## When to change the Dockerfile

- The JDK that a release build needs changes. The image uses the same JDK, so
  the versioned sources of the multi-release jars are compiled.
- A module is added that has its own kind of tests. The Dockerfile runs one
  quick test class of each main module while the network is available, so
  Maven has what it needs to run tests offline.
