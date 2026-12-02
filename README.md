# EdgeSim

**A reproducible evaluation system for NEDB shadow writing beside PostgreSQL.**

EdgeSim runs a simulated 24-device edge fleet whose application records live in
PostgreSQL. Every application mutation to the shadowed tables is also written,
through a transactional outbox, into a native NEDB journal. An evaluator can
then change PostgreSQL directly — outside the application — and use
verification and reconciliation to determine what changed, which record and
field were affected, and what the sealed record says the value was.

Tested on Linux and Windows, Mac yet to be confirmed.
Feedback welcome. Issues welcome. Sloppy PR's not welcome.

## Quick-Start 

```sh
export NEDB_PORTAL_READS=1
export NITRO_NEDB_HYDRATION=true
export NEDB_FAST_FSYNC=1

python -m venv .venv
source .venv/bin/activate or source .venv/Scripts/activate on Windows
python -m pip install -r requirements-local.txt
python -m demo
```

This README is written for independent evaluation. It separates:

- what the system **claims**;
- how each claim is **tested**;
- what the recorded evidence **shows**; and
- what the system **does not claim**.

> **Evaluation status at this revision**
>
> | Item | Recorded value |
> |---|---|
> | Acceptance result | **12 of 12 criteria passed (A1–A12)** |
> | Evidence | [`docs/review/README.md`](docs/review/README.md) · [`docs/review/acceptance.json`](docs/review/acceptance.json) |
> | Environment for the recorded run | Linux, Python 3.12.16, PostgreSQL 16.2, native `nedb-engine` 30.10.90 |
> | Recorded run started | 2026-12-02T21:35:54.441697+00:00; duration 5.372 seconds |
> | Runtime and runner SHA-256 (recorded run) | `769a3411d6221d27d10b4e49f0f462fd848167be3b58aa1d7b81a8525da84ab5` |
> | Deployment form | Single-node, local demonstration; loopback only |
> | Data | Synthetic only. No personal, customer, or production data |
> | Native Windows execution | **Unverified** for this build — see [Limitations](#10-scope-limitations-and-non-claims) |
>
> Record identifiers, sequence numbers other than those cited in the evidence,
> timestamps, and snapshot hashes are run-specific and will differ on a fresh
> run. The criteria and the method do not change.

Open **What happened while Remote was offline?** to inspect the arrival-time and recovered source-time views of R-5. **Reconstruct this moment** holds the cutoff fixed. **Run on fresh stores** replaces the live demo's history. In the default local launcher, confirm the replacement to stop the fleet and both stores, clear the dedicated journal and PostgreSQL data directories, and start a new fleet with 24 sealed device registrations. Each step remains visible in the panel with its outcome. **Evaluator review** runs A9 and the other acceptance checks on separate stores. **Compare a live timestamp** and **Rewind the live fleet** query the presenter's journal. NEDB hydration makes objects available by ID. When the console opens, EdgeSim starts reading journal pages in the background, checking their sequence and previous-hash links, and recording arrival and source times in memory. The Time Travel panel shows the last prepared sequence. Compare reuses those pages and reads any remaining history through the sealed tip it captured when you selected the timestamp. This includes readings taken before the cutoff that reached the journal later. A9 independently exercises the native temporal queries. **Stop server** is available inside the timestamp dialog.

Rewind accepts an exact committed sequence. Select **View fleet at sequence** while it loads and the console opens that snapshot when it is ready. Both replay views show measured operations per second, remaining-time estimates and elapsed time. Rewind reads forward in pages of up to 256 operations and stops at the selected sequence. Completed pages can be opened while a longer replay continues. On warm stores with gaps in the native changefeed index, EdgeSim uses outbox sequence IDs to locate records in NEDB and checks each returned identity and journal link. Timestamp comparison examines the sealed tip so it can include late arrivals.

A Linux rehearsal reopened a checkpoint with 87,633 journal operations and requested sequence 1,668. The previous reader took 2.921 s to reconstruct the snapshot. The paged reader took 0.112 s for its first request and 0.226 ms to reconstruct it again from memory. Both matched native AS OF. These are backend timings on one machine.

The launcher owns the console and supervises the fleet worker. After Stop, the console shows checkpoint and database shutdown progress and declines further mutations. A responsive worker requests a hydration checkpoint and waits for its published sequence and head. If a worker stays unresponsive for six seconds before checkpointing, the launcher ends that worker and checks the journal in a separate process. An interrupted append or reset is recovered at the next start. Checkpoint confirmation has a separate three-minute budget. The shutdown rehearsal suspends a real worker and verifies both stores after restart.

During **Evaluator review**, the check list, custody bar, pressure comparison and SQL comparison fill from that run’s measurements. Select a recovery checkpoint to inspect events awaiting delivery or sealing at its journal sequence. Select a chart to inspect the evidence and raw JSON for its acceptance ID. [View a measured evaluator session](docs/evaluator-session.png).

![R-5 reconstructed at the same incident cutoff](docs/time-travel.png)

---

## Contents

1. [Purpose and evaluation question](#1-purpose-and-evaluation-question)
2. [Executive summary for evaluators](#2-executive-summary-for-evaluators)
3. [System under evaluation](#3-system-under-evaluation)
4. [Claims register](#4-claims-register)
5. [Architecture and data flow](#5-architecture-and-data-flow)
6. [Trust and threat model](#6-trust-and-threat-model)
7. [Verification method](#7-verification-method)
8. [Acceptance evidence](#8-acceptance-evidence)
9. [How to run and evaluate the system](#9-how-to-run-and-evaluate-the-system)
10. [Scope, limitations, and non-claims](#10-scope-limitations-and-non-claims)
11. [Security and data-handling notes](#11-security-and-data-handling-notes)
12. [Reproducibility](#12-reproducibility)
13. [Testing beyond the acceptance run](#13-testing-beyond-the-acceptance-run)
14. [Dependencies and licensing](#14-dependencies-and-licensing)
15. [Repository map](#15-repository-map)
16. [Glossary](#16-glossary)

---

## 1. Purpose and evaluation question

The question EdgeSim is built to answer is narrow and testable:

> If application records in PostgreSQL are changed outside the application,
> can a separately sealed NEDB journal detect the change, identify it
> precisely, and reconstruct what the records were — including for events
> that arrived late, after a network partition?

EdgeSim is **not** presented as a production fleet-management product, a
general-purpose audit platform, or evidence of compliance with any named
regulatory regime. It is a controlled demonstration and evaluation harness
for one mechanism — NEDB shadow writing with causal, bi-temporal journaling —
exercised against real PostgreSQL and the real native NEDB engine, with no
mocks for either store.

The simulated fleet exists to produce realistic conditions for that
mechanism: multiple sites, readings that breach thresholds, operator
acknowledgements, a site partition, late-arriving events, and restarts.

## 2. Executive summary for evaluators

An evaluator running this system can independently establish the following,
using only the materials in this repository:

1. **Completeness of the shadow.** Every mutation to the four shadowed
   tables has exactly one corresponding outbox row and exactly one NEDB
   journal operation, with matching identity (A1).
2. **Precise tamper detection.** A direct edit, a direct deletion, and a
   backdated timestamp in PostgreSQL are each reported as exactly one
   divergence, naming the record, the field, both values, and the journal
   sequence number of the sealed record — and all three together are
   reported as exactly three (A2–A5).
3. **No false positives.** After partitions, heals, process kills, and
   restarts, an untampered system reconciles with zero divergences (A6).
4. **The journal itself is tamper-evident.** Altering one sealed operation
   in a copy of the journal causes native chain verification of that copy
   to fail, while the original still verifies (A7).
5. **Temporal reconstruction.** The journal replays state at a past
   sequence (`AS OF`), distinguishes what was believed at a time from what
   was true at that time once late events arrive (`VALID AS OF`), and
   returns the full causal chain for an incident (`TRACE`) (A8–A10).
6. **Partition accounting.** Events generated at a partitioned site are
   neither lost nor duplicated: at every sampled point,
   generated = sealed + still held by the source, and held events seal in
   valid-time order after the link heals (A11).
7. **Repeatability.** Reset returns both stores to the same seeded state,
   and the full script produces the same results across three consecutive
   runs (A12).

What an evaluator **cannot** conclude from this system is listed explicitly
in [Section 10](#10-scope-limitations-and-non-claims). In particular, the
evidence does not establish performance at scale, multi-node behaviour,
physical sensor authenticity, or suitability for any regulated production
use.

## 3. System under evaluation

### 3.1 Components

| Component | Role | Implementation in this repository |
|---|---|---|
| Simulated fleet | 24 devices, 8 per site (Outpost, Factory, Remote), generating readings, heartbeats, and threshold incidents | `demo/fleet.py`, `demo/readings.py`, `demo/simulation.py` |
| Simulated network | Per-site latency/loss profiles, site partitions, device kill/restore, queued delivery | `demo/network.py` |
| Application store | Current application records; the system an operator would normally query | PostgreSQL; schema in `demo/schema.sql`; access via `demo/store.py` |
| Transactional outbox | Captures each mutation, its causal reference, evidence, and valid time in the same PostgreSQL transaction as the mutation itself | `shadow_outbox` table; `demo/store.py` |
| Shadow writer (drainer) | Serially appends one immutable operation per outbox row to NEDB and marks the row sealed only after NEDB flushes the batch | `demo/journal.py` |
| Sealed journal | Append-only, hash-chained record of every shadowed mutation | Native NEDB 30.10.90, embedded, default loose-object format |
| Verification | Checks journal chain integrity, then reconciles a consistent PostgreSQL snapshot against the sealed journal head | `demo/verify.py`, `demo/journal.py` |
| Temporal queries | `AS OF` (replay to a sequence), `VALID AS OF` (valid-time vs. transaction-time), `TRACE` (causal chain) | `demo/temporal.py`, native NEDB binding |
| Console | Local web UI: fleet topology, device and journal inspection, walkthrough, tamper controls, evaluator review runner | `demo/server.py`, `demo/static/` |
| Acceptance runner | Executes A1–A12 against disposable real stores and writes machine-readable evidence | `scripts/acceptance.py`, in-console via `demo/review.py` |

### 3.2 Shadowed data

Exactly four PostgreSQL tables are shadowed:

| Table | Contents |
|---|---|
| `devices` | Device identity, site, kind, status, configuration, last-seen time |
| `readings` | Device readings: metric, value, unit, valid time, received time, pipeline run |
| `alerts` | Raised alerts: device, kind, detail, raised time, state, acknowledgement |
| `operator_actions` | Operator actions: actor, action, target, time, payload |

Each outbox row records the table, record identity, operation kind
(insert / update / delete), event kind, the after-state, `caused_by`,
supporting evidence, a confidence value, and the event's valid time
(`demo/schema.sql`). Tables outside this list are not shadowed and are
outside every claim in this document.

### 3.3 Source-event signing

Simulated devices sign lineage-style pipeline runs with local Ed25519 keys
before transport. Ingress checks each signature against that device's key,
and the sealed evidence retains the source envelope, public key, and
signature (`demo/signatures.py`). These identities are generated per
simulator session. A valid signature establishes which simulation key
produced an event — nothing more; see the threat model in Section 6.

## 4. Claims register

Each claim below is stated so that it can fail. The acceptance criterion
that tests it, and the recorded outcome, are given for traceability.
Full measured evidence is in [`docs/review/`](docs/review/README.md).

| ID | Claim | Tested by | Recorded outcome |
|---|---|---|---|
| C1 | The shadow is complete: business mutations, outbox rows, and journal operations agree in count, identity, and mapping, per table. | A1 | PASS — 107 device, 96 reading, 3 alert, 8 operator-action mutations per run, agreed by an independent PostgreSQL trigger, the outbox, and NEDB |
| C2 | A direct change to a sealed record's value in PostgreSQL is detected and reported as exactly one divergence, with both values and the sealed sequence. | A2 | PASS — F-3 reading, seq 53: PostgreSQL 18 mm/s, journal 480 mm/s |
| C3 | A direct deletion in PostgreSQL is detected and reported as an unjournaled deletion, located by its last journal operation. | A3 | PASS — R-5 alert, last journal operation seq 203 |
| C4 | A backdated timestamp in PostgreSQL is detected and reported with both timestamps. | A4 | PASS — `ack_at`, seq 117 |
| C5 | Multiple independent direct edits are reported completely and without extras: three edits produce exactly three divergences. | A5 | PASS — seqs 53, 117, 203; chain verified |
| C6 | The shadow path itself creates no false divergences, including after partition/heal, kill/restore, and application restarts. | A6 | PASS — zero divergences in the clean run and in two successive application processes reopening the same stores |
| C7 | The sealed journal is tamper-evident: altering a sealed operation is detected by chain verification. | A7 | PASS — one unit changed (mm/s → cm/s) at seq 53 in a copy: copy fails verification, original passes |
| C8 | Journal replay at a past sequence reproduces the application state captured at that sequence, exactly. | A8 | PASS — replay at seq 121 (head 214) matched the captured snapshot across all four tables; identical SHA-256 |
| C9 | After late events arrive, the system can show both what was believed at a time inside the partition and what was true at that time. | A9 | PASS — believed view: 8 dark devices, R-5 at 161.31 kPa, no R-5 alert; valid-time view: 325 kPa and the alert at its source time |
| C10 | The causal chain for an incident is complete and in sequence order, from device registration to acknowledgement. | A10 | PASS — registration (11), reading (53), pipeline run (55), alert (56), operator action (116), acknowledgement (117) |
| C11 | During and after a partition, source events are accounted for at all times — generated = sealed + held — with no loss, no duplication, and valid-time order preserved on sealing. | A11 | PASS — 46 held identities matched the sealed events; invariant held at 4 named samples and at all 36 individual seal boundaries checked |
| C12 | The demonstration is repeatable: reset restores the seeded state and the full script gives identical results on consecutive runs. | A12 | PASS — three runs, each: 24 seeded devices, zero clean divergences, the same three divergence classes after the edits, chain verified |

## 5. Architecture and data flow

The write path is deliberately ordinary on the application side and strict
on the evidence side:

1. **Simulated event.** A device produces a reading, heartbeat, or incident.
   Pipeline runs are signed with the device's session Ed25519 key.
2. **Network delivery.** The simulated network applies the site's profile.
   A partitioned site's events are held by the source; they are not
   delivered, and the site's devices appear dark.
3. **Application transaction.** On delivery, the application writes the
   business row in PostgreSQL **and** an outbox row — carrying the
   after-state, `caused_by`, evidence, and valid time — in the **same
   transaction**. A mutation therefore cannot commit without its shadow
   record also committing.
4. **Sealing.** A single serialized drainer reads pending outbox rows in
   order, appends one immutable operation per outbox identity to NEDB,
   flushes the native batch, and only then marks the outbox rows with
   their journal sequence numbers. If sealing has not happened, the row
   remains visibly pending; the console exposes the current backlog.
5. **Custody accounting.** The source retains each envelope until NEDB
   seals its outbox identity. At any moment an event is in exactly one
   accounted state: awaiting delivery, delivered and awaiting seal, or
   sealed. This three-state accounting is what criterion A11 measures.
6. **Reading and verification.** Current state is read from PostgreSQL.
   Historical, valid-time, and causal views are read from the journal.
   Verification (Section 7) compares the two.

Design choices an evaluator should note:

- **Application-layer capture, not WAL capture.** The outbox is written by
  the application in the mutation's own transaction because it must carry
  `caused_by` — why the change happened. A PostgreSQL WAL stream shows
  what changed; it does not carry that causal reference.
- **Sealing is eventual by design.** There is a real, observable interval
  between a PostgreSQL commit and its NEDB seal. EdgeSim exposes that
  interval (backlog, custody counts) rather than hiding it. Claims about
  completeness are made at a drained head, or with the pending count
  explicitly accounted — never by assuming the interval is zero.
- **One writer owns the journal.** A single server process drains the
  outbox and owns the NEDB directory. This is a stated constraint of the
  demonstration, not a general property of NEDB.
- **Restart recovery uses native checkpoints.** On first start with an
  existing journal, NEDB builds
  `.edgesim/journal/checkpoints/native-live-v1.bin`; later starts load
  that checkpoint and the console reads the latest 100 journal entries
  for display. Full verification always checks the entire history.

## 6. Trust and threat model

### 6.1 What is trusted, what is checked

| Element | Treatment |
|---|---|
| PostgreSQL (application store) | **Not trusted for history.** It holds current state and can be changed directly, outside the application. Detecting exactly that is the purpose of the system. |
| NEDB journal directory | **Trust anchor of the demonstration.** A separate, single-node store on the same host. Its integrity is not assumed: chain verification checks content and continuity before any reconciliation result is reported. |
| Application / outbox path | Trusted to write the outbox row in the mutation transaction — and independently checked in evaluation: the acceptance runner installs its own PostgreSQL trigger, outside the application code, and reconciles trigger counts against outbox and journal (A1). |
| Simulated device keys | Session-local Ed25519 identities. A signature proves which simulation key produced an event. |
| Operator | In the demonstration the operator is the evaluator. Tamper controls are deliberate evaluation tools, not an attack simulation against a defended production system. |

### 6.2 Threats addressed

- Direct UPDATE, DELETE, or timestamp change to a shadowed PostgreSQL
  table, made outside the application → detected and precisely reported
  by reconciliation (A2–A5), provided the journal is intact.
- Alteration of a sealed journal operation → detected by native chain
  verification (A7).
- Loss or duplication of events during a network partition → excluded by
  custody accounting and identity matching (A11).

### 6.3 Threats **not** addressed

- **A physically false measurement.** A signed reading of 480 mm/s is
  faithfully journaled as 480 mm/s. The signature authenticates the
  simulation key, not the physical world. Verification establishes that
  the record was not changed after the fact — not that the measurement
  was ever physically possible.
- **An attacker who controls both stores and rewrites them consistently,**
  including recomputing the journal chain. EdgeSim's anchor is a separate
  directory on a single host; it does not provide external anchoring,
  replication, or witness cosigning.
- **Compromise of the host, the server process, or device session keys.**
- **Events that never reach the application.** Source queues are held in
  process memory. A partition preserves queued events; **stopping the
  process discards undelivered events.** Sealed and committed state is
  not affected, but in-flight source events are not durable in this
  demonstration.
- **Tables and systems outside the shadowed set** (Section 3.2).

## 7. Verification method

Verification produces two independent results, and the console reports
them separately. Conflating them would overstate the evidence.

1. **Hash-chain verification** — *Is the sealed history itself intact?*
   Native NEDB verification checks journal content and chain continuity
   over the entire history. If the chain fails, the comparison stops:
   a reconciliation result computed against a broken journal would not
   be evidence.
2. **PostgreSQL reconciliation** — *Does current application state match
   the sealed history?* A consistent PostgreSQL snapshot of the four
   shadowed tables is compared with the state replayed from the journal
   at its sealed head. Each divergence is reported with the table,
   record identity, kind (`changed` or `unjournaled_deletion`), the
   differing fields with both the PostgreSQL and journal values, and
   the journal sequence number of the record's last sealed operation.

Consequences an evaluator can rely on:

- A clean result requires **both** checks: chain passes **and** zero
  divergences.
- A tampered PostgreSQL with an intact journal yields: chain **PASS**,
  reconciliation **FAIL** with named divergences (A2–A5). That combination
  is the expected signature of an out-of-application edit.
- A tampered journal yields a chain **FAIL** (A7), regardless of what
  PostgreSQL contains.

The acceptance runner additionally installs an independent PostgreSQL
trigger (`review_mutations`) in its disposable database only, so that
completeness (A1) is measured by an observer that is not part of the
application under test.

## 8. Acceptance evidence

The bundled evidence was produced by `scripts/acceptance.py` against
disposable, real PostgreSQL and NEDB stores — no mocks for either store —
and is reproduced in full, with per-criterion measurements, in
[`docs/review/README.md`](docs/review/README.md) and
[`docs/review/acceptance.json`](docs/review/acceptance.json).

Summary of the recorded run (see the status box at the top of this
document for environment and provenance):

| ID | Result | One-line measured evidence |
|---|---|---|
| A1 | PASS | Independent trigger, outbox, and NEDB agreed on all mutations per run: 107 devices, 96 readings, 3 alerts, 8 operator actions; identities and outbox-to-sequence mapping matched |
| A2 | PASS | Sole divergence at seq 53: F-3 reading, PostgreSQL 18 mm/s vs. journal 480 mm/s; chain verified |
| A3 | PASS | Sole divergence: R-5 alert missing from PostgreSQL; journal record present, last operation seq 203 |
| A4 | PASS | Sole divergence at seq 117: `ack_at` backdated in PostgreSQL vs. sealed journal timestamp |
| A5 | PASS | All three edits together: exactly three divergences, at seqs 53, 117, 203; chain verified |
| A6 | PASS | Zero divergences after kill/restore and partition/heal, and in two successive application processes reopening the same stores |
| A7 | PASS | One altered unit (mm/s → cm/s) at seq 53 in a copied journal: copy fails native verification; original verifies |
| A8 | PASS | Replay at seq 121 matched the captured PostgreSQL snapshot across 24 devices, 41 readings, 1 alert, 4 actions; identical SHA-256 for both serializations |
| A9 | PASS | Believed view at the cutoff: 8 dark devices, R-5 161.31 kPa, no alert. Valid-time view after heal: 325 kPa and the alert at its source time |
| A10 | PASS | TRACE returned registration, reading, pipeline run, alert, operator action, acknowledgement — seqs 11, 53, 55, 56, 116, 117 — in order |
| A11 | PASS | Generated = sealed + held at 4 named samples and all 36 seal boundaries; all 46 held identities matched, in valid-time order |
| A12 | PASS | Three resets and full runs: identical seeded state, zero clean divergences, same three divergence classes after edits, chain verified each time |

A11 accounting in the recorded run:

| Sample | Generated | Sealed | Still held | Awaiting delivery | Delivered, awaiting seal |
|---|---:|---:|---:|---:|---:|
| Partitioned | 68 | 22 | 46 | 46 | 0 |
| Link restored | 68 | 22 | 46 | 0 | 46 |
| Partial seal | 68 | 33 | 35 | 0 | 35 |
| Fully sealed | 68 | 68 | 0 | 0 | 0 |

The Chromium browser rehearsal for the same build also passed the
isolated F-3 reveal, the 18-step walkthrough, evidence exports, and the
mobile layout. That is a user-interface rehearsal result, not an
acceptance criterion.

![Verification after the three direct database edits](docs/reconciliation.webp)

## 9. How to run and evaluate the system

### 9.1 Quick start (bundled local PostgreSQL)

Requires Python 3.11 or newer and a platform with native wheels for NEDB
and `pgserver`. Use a virtual environment. Install while connected; the
running console needs no cloud service, CDN, or outbound requests.

```sh
export NEDB_PORTAL_READS=1
export NITRO_NEDB_HYDRATION=true
export NEDB_FAST_FSYNC=1

python -m pip install -r requirements-local.txt
python -m demo
```

Open **http://127.0.0.1:8787**. The launcher creates a private local
PostgreSQL cluster, a dedicated database named `edgesim`, and an embedded
NEDB directory under `.edgesim/`. Subsequent runs reuse them.

Notes for evaluators:

- EdgeSim flushes each native batch before acknowledging it in
  PostgreSQL; the embedded writer's independent periodic flush timer is
  disabled. Keep the default exclusive, unencrypted loose-object store
  for this demonstration's recovery path.
- `NEDB_PORTAL_READS` serves sealed v3 segments and has no effect on this
  store. The `NEDBD_*` settings configure a separate daemon and are not
  part of this system.
- EdgeSim defaults `NITRO_NEDB_HYDRATION` to `true`.

### 9.2 Using an existing PostgreSQL

Create an **empty, dedicated** database named `edgesim`, install
`requirements.txt`, set `DEMO_DATABASE_URL` to its connection string, and
run:

```sh
python -m demo.server
```

Use the same database and the same journal directory across restarts —
restart and recovery behaviour is part of the evaluation. Do not point
this system at a database containing data you value. Overrides:
`--tick 2`, `--port 8787`, `--journal PATH`. NEDB 30.10.90 uses its
default loose-object format. One server process must own the journal.

### 9.3 Stopping and resetting

- Windows Git Bash: the launcher reads new stop keys from the controlling terminal and logs the source of a shutdown request. Use `python -m demo --no-terminal-keys` to use the browser Stop control and operating-system interrupts without the Windows keystroke reader.
- Foreground terminal: **Ctrl+C** or **Ctrl+Z** (Windows console sessions
  also accept **Ctrl+Break**). The terminal prints **EdgeSim stopped**
  after cleanup.
- Browser: **Stop server** on the startup screen, or
  **Control deck → Harness → Stop server** when live.
- Second terminal, same environment: `python -m demo.stop`
  (add `--port PORT` for a custom port).
- **Harness → Reset demo** erases this demonstration's history in both
  stores and reseeds them. Reset is an evaluation tool; it is expected
  to destroy the demonstration's records.

### 9.4 Suggested evaluation protocol

Budget roughly 15 minutes for the guided protocol, plus the automated
run. The [presenter runbook](RUNBOOK.md) lists the expected observation
at each step.

1. **Live reveal (isolated).** Start with **Try the live reveal**. It
   captures the F-3 vibration fault, changes PostgreSQL to 18 mm/s, and
   **Reveal the original** places the application's current 18 beside
   the sealed 480 mm/s, with the sensor's 25 mm/s limit, the journal
   sequence, and the hash. Each step runs on disposable stores separate
   from the fleet session.
2. **Clean fleet run.** Follow **Walkthrough**, or drive **Control deck**
   manually: inject the F-3 fault and acknowledge its alert; partition
   Remote, inject the R-5 pressure incident, and heal the link. Note the
   custody counts while the queue drains.
3. **Verify clean.** Run verification. Expected: chain PASS, zero
   divergences.
4. **Tamper and re-verify.** Apply the three fixed SQL edits through
   **Tamper**, then verify again. Expected: chain still PASS;
   reconciliation reports exactly the changed reading, the missing
   alert, and the backdated acknowledgement, each located by sequence.
5. **Temporal inspection.** Rewind the sequence slider through the
   incident; TRACE the F-3 incident; compare the Remote site's
   transaction-time (believed) and valid-time (true) views for a time
   inside the partition window.
6. **Independent automated run.** Open **Evaluator review → Run 12
   checks**. This executes A1–A12 on fresh real stores, distinct from
   the bundled evidence, and lets you inspect each result and export a
   printable report or the underlying JSON. State clearly in any report
   you write which evidence is the bundled run and which is your own.
7. **Your own edit (optional, strongest test).** Reset, produce a fresh
   incident, make one direct edit of your choosing to a shadowed table,
   and verify. A fresh incident is necessary because, for example, a
   deleted alert cannot be deleted twice.

## 10. Scope, limitations, and non-claims

The following are part of the evaluation record. They are stated by the
authors, not discovered by reviewers.

1. **Demonstration, not production.** EdgeSim is a single-node local
   demonstration and evaluation harness. No claim is made that it is
   suitable, without substantial further engineering and assessment, for
   production, safety-related, or regulated use.
2. **No regulatory claim.** Nothing in this repository certifies,
   asserts, or implies compliance with any law, regulation, or industry
   standard. Terms such as "sealed", "journal", and "verification" are
   used in their technical senses as defined in the
   [Glossary](#16-glossary).
3. **Synthetic data and simulated devices only.** Devices, readings,
   sites, and incidents are simulated. No real sensor, network, or fleet
   was measured.
4. **Four shadowed tables only.** Completeness and tamper-detection
   claims cover `devices`, `readings`, `alerts`, and `operator_actions`
   only.
5. **Single-node trust anchor.** The NEDB journal is a separate directory
   on the same host as PostgreSQL. There is no replication, external
   anchoring, or multi-party witnessing in this system (Section 6.3).
6. **Eventual sealing.** Shadow completeness holds at a drained head, or
   with pending custody explicitly counted. It is not a claim of
   zero-lag synchronous replication.
7. **In-memory source queues.** Undelivered source events are held in
   process memory and are discarded if the process stops. Delivered and
   sealed state survives restart and is covered by the recovery tests.
8. **Session device identities.** Ed25519 device keys last for a
   simulator session. No claim is made about device identity provisioning
   or key management in a real fleet.
9. **Measurements are not authenticated.** See Section 6.3: the system
   proves records were not changed after sealing; it does not prove a
   measurement was physically true.
10. **No performance claims.** This repository contains no benchmark of
    throughput, latency, storage overhead, or scale, and the acceptance
    evidence should not be cited as one. Fleet size (24 devices) and run
    durations are descriptive, not performance results.
11. **Platform coverage.** The recorded acceptance run is on Linux.
    Native Windows execution of this build remains unverified; a Windows
    launcher regression concerning PostgreSQL timezone handling was
    reproduced and addressed on a Linux copy of the packaged PostgreSQL
    installation, as recorded in the evidence notes.
12. **Console is a local evaluation tool.** It binds to loopback only and
    is intended for a local presenter, evaluator, or screenshare. It is
    not hardened for network exposure, multi-user access, or concurrent
    evaluators.

## 11. Security and data-handling notes

- **Network exposure:** the console binds to `127.0.0.1` only. The
  running console makes no outbound requests and uses no cloud service
  or CDN.
- **Data:** all data is synthetic and generated locally. Reset and the
  acceptance runner operate on the demonstration's own stores and on
  disposable stores they create; they do not touch other databases,
  provided `DEMO_DATABASE_URL` / `EDGESIM_TEST_DSN` are pointed only at
  dedicated databases, as instructed.
- **Credentials:** database connection strings are supplied by the
  operator through environment variables. None are stored in this
  repository. Do not commit a real connection string.
- **Store protection:** the NEDB store used here is exclusive and
  **unencrypted**. Do not reuse this configuration or directory for data
  that requires confidentiality.
- **Tamper controls** exist so an evaluator can make direct database
  edits without tooling friction. In any other context they would be a
  vulnerability; here they are the test instrument, and they operate
  only on the demonstration's dedicated database.

## 12. Reproducibility

- **Automated:** run
  `python -m scripts.acceptance --output review-results.json`, or use
  **Evaluator review → Run 12 checks** in the console. Both provision
  disposable real PostgreSQL and NEDB stores and write evidence before
  returning a non-zero status for any failed criterion.
- **What varies between runs:** record identifiers, timestamps, process
  identifiers, and therefore snapshot hashes and cited sequence numbers
  in fresh runs. Simulated source times are used in tests.
- **What must not vary:** the criteria (A1–A12), the per-criterion
  verdict logic, and the accounting identities (notably A11).
- **Evidence integrity:** the bundled `acceptance.json` is the
  machine-readable record of the cited run, including full identifiers,
  sequence numbers, timestamps, and per-round outcomes. If a number in
  this README and a number in `acceptance.json` ever disagree,
  `acceptance.json` governs for that run and the README should be
  corrected.
- **Presenter repeatability check:** `tests/test_rehearsal.py` creates a
  uniquely named database and a temporary NEDB directory, exercises
  three resets, and removes its database when it finishes. See the
  [runbook](RUNBOOK.md).

## 13. Testing beyond the acceptance run

Point `EDGESIM_TEST_DSN` to a local PostgreSQL account with permission to
create disposable databases, install `requirements.txt`, and run:

```sh
python -m unittest discover -s tests -v
```

The suite uses real PostgreSQL and native NEDB for restart recovery,
reconciliation, temporal replay, deliberate journal corruption, and three
consecutive reset-to-reveal rehearsals. Database tests report a skip when
the test DSN is absent — a skipped test is not a passed test, and test
output should be reported with its skip count.

Additional rehearsals:

- **Browser:** install the optional local launcher and Playwright,
  install its Chromium browser, then run
  `python scripts/browser_rehearsal.py`. It creates its own disposable
  stores and tests the full guided walkthrough, the isolated reveal,
  exports, mobile layout, and UI reset. Set `CHROMIUM_PATH` to use an
  existing Chromium executable.
- **Time travel at scale.** With the same browser dependencies, run
  `python -m scripts.scale_rehearsal`. It seals 150,000 synthetic R-5
  readings, restarts from the native checkpoint and times the first and
  repeat browser comparisons. At a cutoff before the readings arrived, it
  checks that R-5 has no known pressure and that its recovered pressure is
  161 kPa. It also opens the fleet at #1,668 and checks the displayed
  snapshot's reading against PostgreSQL. Use `--readings` to change the size.
  One Linux Chromium run on temporary memory-backed storage took 11.251 s
  for the first comparison, 0.531 s on repeat and 0.113 s for prepared
  rewind. [Recorded measurements](docs/review/scale-rehearsal.json).
- **Shutdown:** `python -m scripts.shutdown_rehearsal` exercises a
  blocked MANIFEST replacement, orderly shutdown, abrupt exit, and
  verified recovery on disposable stores.
- **Terminal:** install `pexpect` on Unix or `pywinpty` on Windows, then
  run `python -m scripts.terminal_rehearsal`.

## 14. Dependencies and licensing

Runtime dependencies are pinned and inventoried with their licences in
[`THIRD_PARTY.md`](THIRD_PARTY.md). In summary: `nedb-engine` 30.10.90
(NEDB Business Source License 1.1), `psycopg` 3 with its binary
distribution (LGPL-3.0-or-later), `cryptography` (Apache-2.0 or
BSD-3-Clause) for source-event signing, and PostgreSQL itself under the
PostgreSQL License. The optional local launcher adds `pgserver`, which
bundles PostgreSQL under its own distribution terms. The console uses
only built-in browser APIs and system fonts.

EdgeSim itself is licensed under [BUSL-1.1](LICENSE) with the
Interchained NEDB additional use grant and a change date of 2030-09-11,
after which the change licence (Apache License, Version 2.0, text in
`COPYING-APACHE-2.0.txt`) applies to EdgeSim's own source. The additional
use grant permits production use without a further licence only below
the annual-revenue threshold stated in `LICENSE`, and does not permit
offering EdgeSim, or a substantially similar derivative, as a managed,
hosted, or database-as-a-service offering. Evaluators should read
`LICENSE` itself; this paragraph is a summary, not the licence.

## 15. Repository map

| Path | Contents |
|---|---|
| `README.md` | This document: claims, method, evidence summary, limitations |
| `RUNBOOK.md` | Presenter runbook: step-by-step actions and expected observations |
| `docs/review/README.md` | Acceptance evidence by criterion, with measured values |
| `docs/review/acceptance.json` | Machine-readable record of the cited acceptance run |
| `demo/` | Application: simulation, network, store, journal, verification, temporal queries, console server |
| `demo/schema.sql` | PostgreSQL schema for the four shadowed tables and the outbox |
| `demo/static/` | Console front end (built-in browser APIs only; no CDN) |
| `scripts/acceptance.py` | A1–A12 acceptance runner |
| `scripts/review.py` | Review evidence helper |
| `scripts/browser_rehearsal.py` | Playwright walkthrough, reveal, export, and layout rehearsal |
| `scripts/shutdown_rehearsal.py` | Shutdown and recovery rehearsal |
| `scripts/terminal_rehearsal.py` | Terminal keyboard-input rehearsal |
| `tests/` | Unit and integration tests against real stores |
| `THIRD_PARTY.md` | Dependency and licence inventory |
| `LICENSE`, `COPYING-APACHE-2.0.txt` | BUSL-1.1 terms and the change-licence text |

## 16. Glossary

| Term | Meaning in this system |
|---|---|
| **Shadow write** | Writing, for each application mutation, a second, independent record into NEDB, in addition to the application's own PostgreSQL write. |
| **Outbox** | The PostgreSQL `shadow_outbox` table whose rows are written in the same transaction as the mutation they describe and later drained into NEDB. |
| **Sealed** | Appended to the NEDB journal, flushed, and assigned a journal sequence number, after which the outbox row is marked with that sequence. |
| **Journal / sealed history** | The append-only, hash-chained sequence of operations in NEDB, in sequence order. |
| **Chain verification** | Native NEDB checking of journal content and hash-chain continuity over the full history. |
| **Reconciliation** | Comparison of a consistent PostgreSQL snapshot of the shadowed tables with the state replayed from the journal at its sealed head. |
| **Divergence** | One reported difference from reconciliation: a `changed` record (with field-level PostgreSQL and journal values) or an `unjournaled_deletion`. |
| **Valid time** | When an event was true at its source (for example, when a reading was taken). |
| **Transaction time** | When the system learned of and recorded an event. Late events have a valid time earlier than their transaction time. |
| **`AS OF`** | Journal replay: the state as sealed up to a given sequence number. |
| **`VALID AS OF`** | Journal replay by valid time: the state that was true at a given instant, including events that arrived later. |
| **`TRACE`** | The causal chain for a record, following `caused_by` references in sequence order. |
| **`caused_by`** | The identifier of the record, run, or action that caused a given record to be written, captured in the outbox at mutation time. |
| **Custody** | The accounted location of a source event before sealing: awaiting delivery, delivered and awaiting seal, or sealed. |
| **Trust anchor** | The store whose records are treated as the reference for what was sealed — here, the separate single-node NEDB journal directory, itself checked by chain verification. |

---

*Document basis: EdgeSim source and bundled acceptance evidence at the
revision cited in the status box. Claims in Sections 4 and 8 are limited
to the recorded environment and method. Corrections to evidence should be
made in `docs/review/` first and reflected here.*
