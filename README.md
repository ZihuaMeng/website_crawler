# CIS 5550 Crawler Core Baseline

This repository contains the frozen Person A Phase 1 crawler baseline for the CIS 5550 final project.

The goal of this baseline is not to redesign the full search engine. It is to provide a stable crawler-core handoff point that downstream teammates can build around.

## Current Status

- Phase 1 is frozen.
- HW8 crawl behavior is intentionally preserved as the baseline.
- Phase 1 added targeted hardening around:
  - durable fetch diagnostics
  - crawl-delay hot-loop cleanup
  - narrow URL normalization fixes

## What This Crawler Owns

Crawler-core responsibilities in this repo:

- URL normalization and extraction guardrails
- robots fetch and robots allow/deny decisions
- `HEAD`-first request flow
- redirects
- crawl-delay handling
- duplicate-content canonical recording
- broken-page diagnostics

## What Stayed Intentionally Unchanged

The following baseline behaviors were intentionally preserved during Phase 1:

- `HEAD`-first page fetch flow
- current HW8 robots decision semantics
- current overall Flame frontier loop shape
- current lightweight URL parser design
- current HTML extraction approach

Deferred behavior extensions are documented in [PERSON_A_HANDOFF.md](/Users/zedekiah/Desktop/555_Final/project_crawler/PERSON_A_HANDOFF.md#L135).

## Repository Layout

- [`src/cis5550/jobs/Crawler.java`](/Users/zedekiah/Desktop/555_Final/project_crawler/src/cis5550/jobs/Crawler.java): crawler implementation
- [`src/cis5550/tools/URLParser.java`](/Users/zedekiah/Desktop/555_Final/project_crawler/src/cis5550/tools/URLParser.java): baseline URL splitting helper
- [`src/cis5550/test/HW8Test.java`](/Users/zedekiah/Desktop/555_Final/project_crawler/src/cis5550/test/HW8Test.java): original HW8 test harness
- [`src/cis5550/test/Phase1RegressionHarness.java`](/Users/zedekiah/Desktop/555_Final/project_crawler/src/cis5550/test/Phase1RegressionHarness.java): local regression harness for frozen crawler-core semantics
- [`PHASE1_FREEZE.md`](/Users/zedekiah/Desktop/555_Final/project_crawler/PHASE1_FREEZE.md): freeze summary and current caveats
- [`PERSON_A_HANDOFF.md`](/Users/zedekiah/Desktop/555_Final/project_crawler/PERSON_A_HANDOFF.md): integration contract for Person B
- [`run_phase1_regression.sh`](/Users/zedekiah/Desktop/555_Final/project_crawler/run_phase1_regression.sh): one-command local regression runner

## Quick Start

Compile and package:

```sh
javac -cp lib/flame.jar:lib/kvs.jar:lib/webserver.jar -d build/classes $(find src -name '*.java')
jar cf crawler.jar -C build/classes .
```

Run the local Phase 1 regression harness:

```sh
sh ./run_phase1_regression.sh
```

Run a local Flame submission manually after packaging:

```sh
java -cp lib/kvs.jar:lib/webserver.jar cis5550.kvs.Coordinator 8000
rm -rf worker1 && java -cp lib/kvs.jar:lib/webserver.jar cis5550.kvs.Worker 8001 worker1 localhost:8000
java -cp lib/kvs.jar:lib/webserver.jar:lib/flame.jar cis5550.flame.Coordinator 9000 localhost:8000
java -cp lib/kvs.jar:lib/webserver.jar:lib/flame.jar cis5550.flame.Worker 9001 localhost:9000
java -cp lib/flame.jar cis5550.flame.FlameSubmit localhost:9000 crawler.jar cis5550.jobs.Crawler http://simple.crawltest.cis5550.net
```

## Runtime Outputs

The crawler writes the following main tables:

- `pt-crawl`: primary crawl output contract
- `pt-content`: duplicate-content canonical mapping
- `pt-hosts`: host-level crawler state and observability metadata
- `pt-fetch-errors`: durable request-failure diagnostics
- `pt-pending-anchors`: internal anchor staging

Contract details and advisory vs stable fields are documented in [PERSON_A_HANDOFF.md](/Users/zedekiah/Desktop/555_Final/project_crawler/PERSON_A_HANDOFF.md#L28).

## Validation

Phase 1 validation currently includes:

- compile and packaging checks
- HW8 `simple` smoke run
- HW8 `advanced` smoke run
- local regression coverage for:
  - `HEAD`-first behavior
  - robots decisions
  - redirects
  - crawl-delay timing
  - durable fetch diagnostics
  - normalization edge cases
- EC2 Smoke Test for Fetching
  
## Notes

- Treat `pt-crawl` as the main downstream contract.
- Treat `pt-hosts` as crawler-core state plus operational metadata.
- Treat `nextAllowedAt` as advisory only, not as a distributed scheduling guarantee.
- Treat `pt-fetch-errors` as diagnostics, not as a complete dropped-URL ledger.

## Recommended Reading Order

1. [`README.md`](/Users/zedekiah/Desktop/555_Final/project_crawler/README.md)
2. [`PHASE1_FREEZE.md`](/Users/zedekiah/Desktop/555_Final/project_crawler/PHASE1_FREEZE.md)
3. [`PERSON_A_HANDOFF.md`](/Users/zedekiah/Desktop/555_Final/project_crawler/PERSON_A_HANDOFF.md)
4. [`src/cis5550/jobs/Crawler.java`](/Users/zedekiah/Desktop/555_Final/project_crawler/src/cis5550/jobs/Crawler.java)
