# Backlog: a Kafka producer a Kotlin/Native service can link in

> Role of this document: the backlog. **One file per item in [`docs/backlog/`](docs/backlog/)** —
> `B-NN-<slug>.md`. What lives here is the index (generated) and everything that is not an item: the
> goal, the stages, and the decisions.
>
> New item: copy [`docs/templates/backlog-item.md`](docs/templates/backlog-item.md), take the next
> free `B-NN`, and run `make fix` after editing.

## Goal

A Kafka **producer** that a Kotlin/Native service can link into a single binary, with a JVM arm that
exists so the native arm can be proved right. The architecture and the evidence behind it are in
[docs/research/research-architecture.md](docs/research/research-architecture.md); read it before
taking an item, because the obvious thing here is wrong in at least four documented ways.

**Stages 0 to 3 are closed**: both arms produce, the differential suite runs on one broker, and
snapshots are on reposilite with a build outside this one that resolves them, links a native binary
and runs it.

Stage 4 is a different kind of question and is budgeted like one — **three working days of build,
hard stop**. What the project lacks is not a second target but a first real user, and two of its
claims had never met one: that `close` keeps its promise inside an ordered shutdown, and that a
stranger can get from the README to a running binary.

**Both are answered.**

**The first** ([B-19](docs/backlog/B-19-close-under-a-real-shutdown.md), 2026-09-17):
forty `SIGTERM`s at unplanned moments inside a real service's ordered shutdown, 221 830 accepted
events, none missing from the topic, and a positive control that loses exactly one record per
concurrent sender. It also found the half of its own sentence it could not reach — a publisher whose
`send` has already returned — which is [B-23](docs/backlog/B-23-the-sink-that-does-not-wait.md) and
is outside this budget.

**The second** ([B-20](docs/backlog/B-20-a-strangers-first-ten-minutes.md), 2026-09-17): from a
machine with a JDK, Gradle and nothing else, the README's own build file reaches a record on a topic
in 106 and 109 seconds — against ten minutes, and about 70% of that is the Kotlin/Native toolchain
downloading. It was **red first**: the README's snippet did not compile in the only kind of project
that can link the artefact, which is the missing step the item existed to find.

The third question — whether anybody outside this portfolio wants it — **is not asked**. It had one
mechanism, announcing, and nothing from this project is posted anywhere; the item that held it is
dropped with the cost of dropping it written down ([B-21](docs/backlog/B-21-does-anyone-want-this.md)).

### Stages 5 to 9: toward the clients underneath

**Opened 2026-09-24 at the owner's request** — bring kafkakn closer to what other Kafka clients do.
[D2](docs/research/research-architecture.md) is amended rather than removed: the fence becomes an
ordered roadmap, and the order is the part of it that survives.

The unusual thing about this distance is where it lies. **Both arms already are full clients** —
librdkafka and `kafka-clients` each consume, coordinate groups, run transactions, administer topics
and speak SASL ([research §1.8](docs/research/research-architecture.md), read out of the artefacts).
What kafkakn lacks is surface and tests, so every item below arrives with a differential test, and
each is a place the two arms could disagree without either noticing.

The first thing §1.8 found is not a missing feature: **the arms disagree by default on
`enable.idempotence`** — `true` on the JVM, `false` on librdkafka — which is why the stage opens with
[B-25](docs/backlog/B-25-the-arms-disagree-on-idempotence.md) at P0, ahead of anything new.

### Stages 10 to 13: what a caller reaches for next

**Opened 2026-09-25 at the owner's request**, when stages 0 to 9 had closed. They were written from
what is still missing against the two clients underneath, read out of the same artefacts as §1.8:
`rdkafka.h` of librdkafka 2.13.0 and `javap` against `kafka-clients` 4.3.1. Every call these items need
exists in both.

Stage 10 comes first because it is about the truth of what is already there. The stub producer and
the "nothing is built" sentences are read by every session that starts here.

Two of the stages reverse earlier scope: see the decisions below.

### Stage 14: promises the contracts make and no run has measured

**Opened 2026-09-25 at the owner's request**, when stages 0 to 13 had closed. Nothing new is built. Each
item is a sentence in a contract that says *not measured*, or a key the library points a caller at
without ever having set it. They are measured the way everything else here is: on both arms, against the
broker's own tools. §2a's "`onLost` is not measured" is partly stale: B-64 measured the eviction road, and
B-65 measures the other.

Left out on purpose, by the owner: the admin client's remaining options (see the decisions), and any
release beyond the reposilite snapshots.

### Stage 15: a consumer of our own

**Opened 2026-09-26 at the owner's request.** The owner decided that nothing further is built without a
consumer who needs it, and there is none outside. So the one consumer this project can have is its own: a
service in a module of this repository, run long enough and roughly enough for the library to be found
wrong by something other than a test written around one promise.

### Stage 16: a deadline on `send`

**Opened 2026-09-26 at the owner's request.** The second consumer is [mostik](https://github.com/youndie/mostik), an HTTP → Kafka bridge built on
keel and developed as this library's consumer on purpose, under the rule of stage 15: nothing further is built
here without a consumer who needs it. Its response waits for the broker's acknowledgement under a deadline.
While it was still being designed, it found a question this repository never asked. `send` can be cancelled on both arms, and the contract does not
say what a cancelled `send` means for its record. [B-73](docs/backlog/B-73-a-cancelled-send.md) writes that
down and measures it. [B-74](docs/backlog/B-74-a-cut-wait-says-whether-the-record-was-queued.md) lets a caller
whose wait was cut tell "never queued" from "queued, outcome unknown". The bridge's honest answers, `429` for
the first and `504` for the second, depend on that split.

**Reopened 2026-09-27.** mostik measured the half of B-74's promise that B-74 did not measure. When a
topic's metadata does not arrive, the JVM arm refuses the record and the native arm queues it.
[B-76](docs/backlog/B-76-enqueue-without-metadata.md) makes the native arm keep the promise; the owner chose
that over correcting the promise to the measurement.
It does since 2026-09-27: the native `enqueue` waits for the topic's metadata, up to `max.block.ms`, as the Java
client does, and both arms refuse alike. Stage 16 is closed again.

### Stage 17: numbered publishes

**Opened 2026-09-27 at the owner's request.** Six builds had gone out as `0.1.0-SNAPSHOT`. mostik could
name the one carrying `enqueue` only by its timestamp, and the next publish would have replaced it without
mostik noticing. [B-75](docs/backlog/B-75-every-publish-gets-its-own-number.md) gives every
publish a number of its own, the way `sborka` numbers its own publishes: the head from `gradle.properties`,
the run number on the tail.

### Stage 18: what the consumer and the harness found

**Opened 2026-09-27 at the owner's request.** [mostik](https://github.com/youndie/mostik) found that with the broker
stopped and a topic already known, the JVM refuses the record and native queues it
([B-77](docs/backlog/B-77-a-stopped-broker-and-a-known-topic.md)). This is measured first and decided after, since
why the Java client refuses was not known. It was Kafka 4's `rebootstrap` default forgetting the topic. The owner
chose native following the oracle, and [B-80](docs/backlog/B-80-native-forgets-topics-when-every-broker-is-down.md)
did it. The day's whole-suite runs found two harness defects. A fixture
topic in the wrong shape was kept silently ([B-78](docs/backlog/B-78-fixture-topics-keep-their-shape.md)). A fill
that expires its records on a loaded machine ([B-79](docs/backlog/B-79-poll-after-rebalance-under-load.md)) is also
measured before it is touched. It was not load. The Java client's idempotent producer gets a burst into a freshly created
topic stuck, and the Java client alone reproduces it. The fill now acknowledges one record per partition first.
Stage 18 closed on 2026-09-28.

### Stage 19: the suite in CI

**Opened 2026-09-28 at the owner's request.** Every check until now ran on a build box by hand, and "merge on
green" read a workflow that ran documents and the formatter. [B-81](docs/backlog/B-81-the-suite-in-ci.md) runs the
whole suite, on both arms, against the fixture broker, on GitHub's runners.

### Stage 20: what waited for a caller

**Opened 2026-09-28 at the owner's request: "fill the backlog with what we put off".** Two sentences in the
contracts that still said *not measured* ([B-82](docs/backlog/B-82-a-commit-of-a-partition-not-held-under-a-subscription.md),
[B-83](docs/backlog/B-83-close-with-records-queued-and-the-broker-gone.md)). The admin client's five remaining options
([B-84](docs/backlog/B-84-list-offsets-for-the-max-timestamp.md) to
[B-88](docs/backlog/B-88-delete-records-to-the-high-watermark.md)), which waited for a caller. The soak on the KIP-848
protocol ([B-89](docs/backlog/B-89-the-soak-on-the-kip-848-protocol.md)). linuxArm64 was asked about the same day and
stays as decided on 2026-09-25: not published, not in CI.
By 2026-09-28 the stage was done. For B-83 the owner chose `close(timeout)`, built in [B-91](docs/backlog/B-91-close-with-a-timeout.md).

### Stage 21: Schema Registry

**Opened 2026-09-28 at the owner's request, for an elegant solution through kotlinx.serialization.** It reverses the
decision that kept Schema Registry out. [B-92](docs/backlog/B-92-schema-registry-what-is-real.md) measures first:
which formats are real on both targets, the wire format, the registry's own serializers as the oracle, and HTTP on
native. Then [B-93](docs/backlog/B-93-a-registry-client.md) builds the client,
[B-94](docs/backlog/B-94-json-schema-serde.md) JSON Schema, [B-95](docs/backlog/B-95-protobuf-serde.md) Protobuf, and
[B-96](docs/backlog/B-96-an-incompatible-schema-is-refused.md) handles evolution. It all lives in a module of its own,
so `kafkakn-core` gains no HTTP client.

### Kill criteria for stage 4

They are written down before the work so that a bad result is a result rather than a
disappointment:

1. **RQ-A red** — a record accepted by the publisher and missing from the topic. Stop, fix the
   contract, publish the negative result. Nothing is announced about a library that can lose a
   record on shutdown.
2. **RQ-C red twice** — the artefact is not shippable. Nobody is being invited to try it either way,
   which makes this a correctness stop rather than a reputational one.
3. **Day three ends with RQ-A unmeasured** — the integration is too big for the budget; fall back to
   a smaller publisher and re-plan rather than extending.

The expected outcome is written down too, so that it cannot be claimed afterwards: **RQ-A green,
and demand unknown** — correct, and nobody asked. That is a fine place to leave a repository; what
it is not is evidence either way, and the backlog says so rather than letting silence read as a
verdict.

## Stages

| Stage id | Stage | What it is |
|---|---|---|
| `stage-0-it-builds` | It builds, and a test can fail | Targets, the `expect` surface, the C bundle, the broker, and the differential harness — before any producer exists. |
| `stage-1-produce` | It produces, and loses nothing | Both actuals, backpressure, and the accounting that catches the defect this project is shaped around. |
| `stage-2-real-use` | Usable against a real deployment | Headers and TLS. |
| `stage-3-usable-by-others` | Someone else can use it | Snapshots, and a build outside this repository that proves it. |
| `stage-4-a-real-user` | Somebody actually runs it | A publisher in a deployment no test harness controls, a stranger's first ten minutes, and whether anyone outside the portfolio wants it. |
| `stage-5-producer-parity` | The producer other clients have | What already ships and was never measured, then explicit partition, timestamp, topic metadata and transactions. |
| `stage-6-real-deployments` | It connects where it is deployed | Client certificates, SASL, and the metrics an operator reads. |
| `stage-7-admin` | It can manage what it writes to | Topics and the cluster, created and described through the same two arms. |
| `stage-8-consume` | It reads — designed before it is built | The consumer, in the order that keeps group coordination last: a design, assign-and-poll, groups, exactly-once. |
| `stage-9-targets` | Where it runs | `linuxArm64`, and macOS so a contributor can run the native arm locally. |
| `stage-10-housekeeping` | The tree says what exists | Sentences and code that still describe the repository before its first item, and feature documents for what stages 5 to 9 built. |
| `stage-11-everyday-gaps` | What a caller reaches for next | Tombstones; explicit commits and reading positions back; a rebalance listener, seek in a group, pause and resume; consumer lag; a `Flow` over `poll`. |
| `stage-12-group-protocols` | Groups as they are run now | Cooperative rebalancing, static membership, and the KIP-848 consumer protocol. |
| `stage-13-admin` | Administering what it reads and writes | Consumer groups (describe, offsets, reset, delete), topic configuration, adding partitions, deleting records. |
| `stage-14-unmeasured-promises` | What the contracts promise and no run measured | `onLost` on session expiry, a fenced static member's commit, and `group.remote.assignor`. |
| `stage-15-a-consumer-of-our-own` | A service that uses it, for an hour | `kafkakn-soak`: an exactly-once service on both arms, killed and frozen at random, with its output and memory measured. |
| `stage-16-a-deadline-on-send` | A caller can bound `send` and know what it left behind | What a cancelled `send` means for its record, measured on both arms, and a way to tell "never queued" from "queued, outcome unknown". |
| `stage-17-numbered-publishes` | A consumer can name the build it depends on | Every publish gets a version of its own, is never overwritten, and is tagged at the commit it was built from. |
| `stage-18-what-the-consumer-and-the-harness-found` | What mostik and a day of whole-suite runs turned up | The arms disagreeing on a stopped broker, measured before it is decided; a fixture that can no longer be in the wrong shape silently; a flaky fill under load, measured before it is touched. |
| `stage-19-the-suite-in-ci` | Green means the tests ran | The whole suite, both arms, against the fixture broker, on every pull request and every push to main. |
| `stage-20-what-waited-for-a-caller` | What was put off, taken up | Two measurements the contracts left open (a commit outside the assignment under a subscription, `close` with the broker gone), the admin client's remaining options, and the soak on KIP-848. |
| `stage-21-schema-registry` | A `@Serializable` type in, bytes the registry's other clients read out | What is real on both targets first, then a registry client, JSON Schema and Protobuf held against the registry's official deserializers, and schema evolution. |

## Marks

`[ ]` open · `[~]` in progress · `[x]` done · `[?]` open question · `[-]` dropped

<!-- BEGIN INDEX -->

## Open (1)

| Task | | Priority | Size | Blocked by |
|---|---|---|---|---|
| [B-106](docs/backlog/B-106-mutation-survivors.md) `[ ]` | Run kaputt over the admin fixes against the fixture broker, and pin what survives | P3 | S | - |

## Closed (105)

**It builds, and a test can fail**

- [B-01](docs/backlog/B-01-gradle-skeleton.md) `[x]` - Gradle skeleton: jvm and linuxX64 targets, pinned catalogue
- [B-02](docs/backlog/B-02-expect-surface.md) `[x]` - The expect surface, compiling and throwing
- [B-03](docs/backlog/B-03-c-bundle-old-glibc.md) `[x]` - The C bundle, built against glibc 2.17, consumed by cinterop
- [B-04](docs/backlog/B-04-broker-fixture.md) `[x]` - The broker fixture: KRaft, three partitions, auto-create off
- [B-05](docs/backlog/B-05-differential-harness.md) `[x]` - The differential harness: one suite, both actuals, one broker
- [B-14](docs/backlog/B-14-ci-workflow.md) `[x]` - CI: make check on every pull request

**It produces, and loses nothing**

- [B-06](docs/backlog/B-06-jvm-actual.md) `[x]` - The JVM actual over kafka-clients
- [B-07](docs/backlog/B-07-native-actual.md) `[x]` - The native actual: produce and delivery reports across the callback seam
- [B-08](docs/backlog/B-08-suspend-on-backpressure.md) `[x]` - Suspend on backpressure instead of failing
- [B-09](docs/backlog/B-09-accounting.md) `[x]` - Account for every record the caller handed in
- [B-24](docs/backlog/B-24-the-central-guard-times-out.md) `[x]` - The central guard's red pointed at coroutines, because a default named a topic nothing creates

**Usable against a real deployment**

- [B-10](docs/backlog/B-10-record-headers.md) `[x]` - Record headers without rd_kafka_producev
- [B-11](docs/backlog/B-11-tls.md) `[x]` - TLS on both arms
- [B-18](docs/backlog/B-18-verification-cannot-be-turned-off.md) `[x]` - Certificate verification: the README and the contract disagree
- [B-22](docs/backlog/B-22-a-dead-patch-must-say-so.md) `[x]` - A bump that makes the patch dead must say so, not merely fail

**Someone else can use it**

- [B-12](docs/backlog/B-12-publish-snapshots.md) `[x]` - Publish snapshots to reposilite
- [B-13](docs/backlog/B-13-external-downstream-acceptance.md) `[x]` - Acceptance from outside: a downstream project that uses the published artefact
- [B-15](docs/backlog/B-15-native-klib-carries-no-c.md) `[x]` - The published native klib does not carry its C dependency
- [B-16](docs/backlog/B-16-readme-says-what-was-measured.md) `[x]` - The README says what was measured, not what sounded right
- [B-17](docs/backlog/B-17-consumer-is-the-wrong-word-here.md) `[x]` - `ci/downstream` is the wrong word in a Kafka repository

**Somebody actually runs it**

- [B-19](docs/backlog/B-19-close-under-a-real-shutdown.md) `[x]` - RQ-A: does close() keep its promise inside a real ordered shutdown?
- [B-20](docs/backlog/B-20-a-strangers-first-ten-minutes.md) `[x]` - RQ-C: does the artefact resolve and link on a machine that has never seen this repository?
- [B-21](docs/backlog/B-21-does-anyone-want-this.md) `[-]` - RQ-B: does anyone outside this portfolio want it?
- [B-23](docs/backlog/B-23-the-sink-that-does-not-wait.md) `[x]` - The publish that returns before the acknowledgement — the shape RQ-A could not reach

**The producer other clients have**

- [B-25](docs/backlog/B-25-the-arms-disagree-on-idempotence.md) `[x]` - The arms disagree on idempotence by default — a retried record can be written twice by one and once by the other
- [B-26](docs/backlog/B-26-compression-was-never-measured.md) `[x]` - compression.type is named portable in the contract and no test has ever set it
- [B-27](docs/backlog/B-27-a-record-can-name-its-partition.md) `[x]` - A record can name its partition, as it can in every other client
- [B-28](docs/backlog/B-28-a-record-carries-its-timestamp.md) `[x]` - A record carries its timestamp, and the metadata says which time the broker kept
- [B-29](docs/backlog/B-29-topic-metadata.md) `[x]` - partitionsFor: what a topic looks like, from the producer that writes to it
- [B-30](docs/backlog/B-30-transactions.md) `[x]` - Transactions: records that become visible together, or not at all
- [B-43](docs/backlog/B-43-native-flush-may-hold-the-callers-thread.md) `[x]` - The native flush calls a blocking rd_kafka_flush on the caller's thread

**It connects where it is deployed**

- [B-31](docs/backlog/B-31-client-certificates.md) `[x]` - Client certificates: a broker that asks who is connecting gets an answer
- [B-32](docs/backlog/B-32-sasl-plain-and-scram.md) `[x]` - SASL PLAIN and SCRAM: most managed Kafka will not talk to a client without them
- [B-33](docs/backlog/B-33-sasl-oauthbearer.md) `[x]` - SASL OAUTHBEARER with a token the caller supplies
- [B-41](docs/backlog/B-41-metrics-an-operator-can-read.md) `[x]` - Metrics an operator can read — without the library counting its own successes
- [B-42](docs/backlog/B-42-a-pkcs1-key-works-on-one-arm.md) `[x]` - A PKCS#1 client key: read in the source as working on one arm only

**It can manage what it writes to**

- [B-34](docs/backlog/B-34-a-minimal-admin.md) `[x]` - A minimal admin client: create, delete and describe topics, describe the cluster

**It reads — designed before it is built**

- [B-35](docs/backlog/B-35-the-consumer-designed-first.md) `[x]` - The consumer, designed before it is built: a contract document and the defaults it starts from
- [B-36](docs/backlog/B-36-assign-and-poll.md) `[x]` - A consumer without a group: assign partitions, seek, and read as a Flow
- [B-37](docs/backlog/B-37-consumer-groups.md) `[x]` - Consumer groups: subscribe, rebalance, commit — and a group with one consumer from each arm
- [B-38](docs/backlog/B-38-exactly-once-read-process-write.md) `[x]` - Exactly-once read-process-write: offsets committed inside the producer's transaction

**Where it runs**

- [B-39](docs/backlog/B-39-linux-arm64.md) `[x]` - linuxArm64: settle H5 — does a second native target cost a matrix row and no code?
- [B-40](docs/backlog/B-40-macos-for-contributors.md) `[x]` - macOS, so a contributor can run the native arm without the Linux box
- [B-44](docs/backlog/B-44-arm64-glibc-floor.md) `[x]` - linuxArm64 binaries need glibc 2.25 because one weak OpenSSL symbol is bound

**The tree says what exists**

- [B-45](docs/backlog/B-45-the-tree-still-says-nothing-is-built.md) `[x]` - Three places in the tree still say nothing is built, and one of them is code
- [B-46](docs/backlog/B-46-feature-documents-for-what-was-built-after-the-producer.md) `[x]` - Feature documents for consuming, exactly-once and administration

**What a caller reaches for next**

- [B-47](docs/backlog/B-47-a-producer-can-write-a-tombstone.md) `[x]` - A producer can write a tombstone: a record whose value is null
- [B-48](docs/backlog/B-48-commit-explicit-offsets.md) `[x]` - Commit named offsets, not only everything poll returned
- [B-49](docs/backlog/B-49-committed-and-position.md) `[x]` - Read back committed offsets and the current position
- [B-50](docs/backlog/B-50-a-rebalance-listener.md) `[x]` - A rebalance listener: say which partitions arrive and which leave
- [B-51](docs/backlog/B-51-seek-under-a-subscription.md) `[x]` - Seek under a subscription, within the partitions the group gave
- [B-52](docs/backlog/B-52-pause-and-resume.md) `[x]` - Pause and resume partitions without leaving the group
- [B-53](docs/backlog/B-53-consumer-lag-in-metrics.md) `[x]` - Consumer metrics, lag first
- [B-54](docs/backlog/B-54-a-flow-over-poll.md) `[x]` - A Flow of records, built on poll
- [B-64](docs/backlog/B-64-native-poll-throws-where-the-jvm-rejoins.md) `[x]` - After an eviction, the native poll throws where the JVM's rejoins

**Groups as they are run now**

- [B-55](docs/backlog/B-55-cooperative-rebalancing.md) `[x]` - Cooperative rebalancing: partitions move without stopping the whole group
- [B-56](docs/backlog/B-56-static-membership.md) `[x]` - Static membership: a member that restarts keeps its partitions
- [B-57](docs/backlog/B-57-the-kip-848-consumer-protocol.md) `[x]` - The KIP-848 consumer protocol, on both arms and in a mixed group

**Administering what it reads and writes**

- [B-58](docs/backlog/B-58-list-and-describe-consumer-groups.md) `[x]` - List and describe consumer groups
- [B-59](docs/backlog/B-59-consumer-group-offsets-and-lag.md) `[x]` - A consumer group's committed offsets and its lag, read by the admin client
- [B-60](docs/backlog/B-60-reset-and-delete-group-offsets.md) `[x]` - Reset a group's offsets, delete them, and delete a group
- [B-61](docs/backlog/B-61-topic-configs.md) `[x]` - Describe a topic's configuration and change it incrementally
- [B-62](docs/backlog/B-62-create-partitions.md) `[x]` - Add partitions to an existing topic
- [B-63](docs/backlog/B-63-delete-records.md) `[x]` - Delete records before an offset

**What the contracts promise and no run measured**

- [B-65](docs/backlog/B-65-onlost-when-the-session-expires.md) `[x]` - onLost when a member's session expires, measured on both arms
- [B-66](docs/backlog/B-66-a-fenced-static-members-commit.md) `[x]` - What a fenced static member's commit does, on both arms
- [B-67](docs/backlog/B-67-group-remote-assignor.md) `[x]` - group.remote.assignor under the KIP-848 protocol, measured
- [B-68](docs/backlog/B-68-native-poll-returns-records-of-a-revoked-partition.md) `[-]` - The native poll can return records of a partition revoked or lost during that same poll
- [B-69](docs/backlog/B-69-cooperative-member-keeps-revoked-offsets.md) `[x]` - CooperativeTest's member commits a revoked partition's stale offset

**A service that uses it, for an hour**

- [B-70](docs/backlog/B-70-kafkakn-soak.md) `[x]` - kafkakn-soak: a service built on kafkakn, run under chaos for an hour
- [B-71](docs/backlog/B-71-send-offsets-after-the-group-moved-on.md) `[x]` - sendOffsetsToTransaction after the group moved on: one exception on both arms
- [B-72](docs/backlog/B-72-a-native-instance-that-lives-the-hour.md) `[x]` - A native instance that lives the whole hour: its memory, measured

**A caller can bound `send` and know what it left behind**

- [B-73](docs/backlog/B-73-a-cancelled-send.md) `[x]` - A cancelled send: what the contract promises, measured on both arms
- [B-74](docs/backlog/B-74-a-cut-wait-says-whether-the-record-was-queued.md) `[x]` - A caller whose wait was cut can tell 'never queued' from 'queued, outcome unknown'
- [B-76](docs/backlog/B-76-enqueue-without-metadata.md) `[x]` - Native enqueue refuses a record whose topic has no metadata within max.block.ms, as the contract says

**A consumer can name the build it depends on**

- [B-75](docs/backlog/B-75-every-publish-gets-its-own-number.md) `[x]` - Every publish gets a number of its own

**What mostik and a day of whole-suite runs turned up**

- [B-100](docs/backlog/B-100-poll-drops-records-given-up-mid-drain.md) `[x]` - The native poll handed over 486 records of a partition a callback took inside that poll: drop them
- [B-101](docs/backlog/B-101-describe-right-after-create-is-an-unknown-topic.md) `[x]` - AdminPartitionsTest reads a topic it has just created and is told it is unknown (native, one suite run)
- [B-102](docs/backlog/B-102-a-jvm-poll-returned-before-its-timeout.md) `[x]` - A JVM poll(3 s) returned empty after 2.54 s by the monotonic clock (one suite run on the Linux box)
- [B-103](docs/backlog/B-103-an-unknown-topic-is-two-types.md) `[x]` - describeTopics of an unknown topic throws a different type on each arm
- [B-104](docs/backlog/B-104-every-admin-failure-is-a-common-type.md) `[x]` - An admin failure kafkakn does not name is still a platform type: KafkaAdminException on native, the Java client's on the JVM
- [B-77](docs/backlog/B-77-a-stopped-broker-and-a-known-topic.md) `[x]` - A stopped broker and a known topic: the JVM refuses the record, native queues it
- [B-78](docs/backlog/B-78-fixture-topics-keep-their-shape.md) `[x]` - A fixture topic in the wrong shape stops the harness, instead of failing the suite for the wrong reason
- [B-79](docs/backlog/B-79-poll-after-rebalance-under-load.md) `[x]` - PollAfterRebalanceTest's JVM fill expires its records: the Java client's burst into a fresh topic
- [B-80](docs/backlog/B-80-native-forgets-topics-when-every-broker-is-down.md) `[x]` - Native forgets the topics it described when every broker is down, as the Java client's rebootstrap does

**Green means the tests ran**

- [B-105](docs/backlog/B-105-fault-tests-on-their-own-broker.md) `[x]` - The fault tests run in the suite on linuxX64, each on a broker of its own
- [B-81](docs/backlog/B-81-the-suite-in-ci.md) `[x]` - CI runs the whole suite on both arms against the fixture broker

**What was put off, taken up**

- [B-82](docs/backlog/B-82-a-commit-of-a-partition-not-held-under-a-subscription.md) `[x]` - A commit of a partition the member does not hold, under a subscription
- [B-83](docs/backlog/B-83-close-with-records-queued-and-the-broker-gone.md) `[x]` - How long close takes with records queued and the broker gone, on both arms
- [B-84](docs/backlog/B-84-list-offsets-for-the-max-timestamp.md) `[x]` - listOffsets answers OffsetSpec.MaxTimestamp on both arms
- [B-85](docs/backlog/B-85-list-offsets-read-committed.md) `[x]` - listOffsets takes an isolation level
- [B-86](docs/backlog/B-86-append-and-subtract-topic-configs.md) `[x]` - alterTopicConfigs appends to and subtracts from list-valued keys
- [B-87](docs/backlog/B-87-create-partitions-with-a-replica-assignment.md) `[x]` - createPartitions takes a replica assignment for the new partitions
- [B-88](docs/backlog/B-88-delete-records-to-the-high-watermark.md) `[x]` - deleteRecords to the high watermark, without reading it first
- [B-89](docs/backlog/B-89-the-soak-on-the-kip-848-protocol.md) `[x]` - kafkakn-soak for an hour on the KIP-848 consumer protocol
- [B-90](docs/backlog/B-90-the-assignment-test-reads-before-the-growth-is-visible.md) `[x]` - B-87's test read the topic before the growth was visible, and failed once on CI
- [B-91](docs/backlog/B-91-close-with-a-timeout.md) `[x]` - close(timeout) on both arms: what is not acknowledged in time fails, and may have been written

**A `@Serializable` type in, bytes the registry's other clients read out**

- [B-92](docs/backlog/B-92-schema-registry-what-is-real.md) `[x]` - Schema Registry: what is real on both targets, measured before anything is built
- [B-93](docs/backlog/B-93-a-registry-client.md) `[x]` - A Schema Registry client on both targets: register, look up, cache
- [B-94](docs/backlog/B-94-json-schema-serde.md) `[x]` - A @Serializable type as JSON Schema, in the registry's wire format, read by its official deserializer
- [B-95](docs/backlog/B-95-protobuf-serde.md) `[x]` - A @Serializable type as Protobuf, in the registry's wire format, read by its official deserializer
- [B-96](docs/backlog/B-96-an-incompatible-schema-is-refused.md) `[x]` - A schema the subject's compatibility refuses is one typed exception, before any record is sent
- [B-97](docs/backlog/B-97-the-fixture-shares-a-compose-project-with-mostik.md) `[x]` - The fixture broker shared a Compose project with mostik's, and a fresh broker failed its own topic check
- [B-98](docs/backlog/B-98-https-to-the-registry.md) `[x]` - A registry served over HTTPS, reached from both arms (Curl on native)
- [B-99](docs/backlog/B-99-publish-the-schema-registry-module.md) `[x]` - Publish kafkakn-schema-registry beside kafkakn-core

<!-- END INDEX -->

## Decisions worth not re-litigating

**The JVM arm is the oracle, and it is built first.** The only published Kafka client for
Kotlin/Native has no JVM variant, so it can only check itself against its own understanding of the
protocol. Here the same `commonTest` suite runs on both arms against one broker, and the native arm
is correct when it agrees with `org.apache.kafka:kafka-clients`. That is why
[B-05](docs/backlog/B-05-differential-harness.md) is in stage 0 and not at the end.

**First a test from the specification, then the code; the test passing is the gate.** A test cites a
place in [the producer contract](docs/api/producer-contract.md) or in Kafka's own documentation.
A test written from common sense is not accepted — the common sense here says a produce call that
returns has sent something, and on the native side that is false.

**Producer first, and the consumer last.** Until 2026-09-24 this read *producer only*: no consumer,
no group coordination, no transactions, no Admin API, no SASL, and "the fence moves when somebody
asks". Somebody asked — the owner, to bring kafkakn closer to the clients underneath it — and the
fence became an order rather than a wall ([D2](docs/research/research-architecture.md), amended).
What it kept is the reason: group coordination is where most of a Kafka client's difficulty lives, so
the consumer comes after everything else, and its first item is a design document rather than code.
A thin consumer shipped for symmetry is still the worse outcome; it is now avoided by sequencing.

**A record that was never queued yields no delivery report.** This is the mechanism behind a measured
loss of 264 826 records in 1 000 000 with every indicator green. Everything in
[feature-backpressure-and-accounting](docs/features/feature-backpressure-and-accounting.md) follows
from it, and the reconciliation that catches it lives in the **suite**, against the broker's own
offsets — never in the library counting its own successes.

**The C bundle is built against an old glibc, not against the host.** Both routes were measured. This
one trades three `konan.properties` keys JetBrains may change at any patch release for a pinned
build image and a one-line patch this project carries — the difference being *when* the breakage
lands: on somebody else's release, or on ours.

**A native service reaches a Schema Registry over HTTP (2026-09-29, B-98).** Ktor's Curl engine, the one TLS a
native Ktor client has, carries a static OpenSSL of its own, and a binary with it and `kafkakn-core` does not link.
The owner chose HTTP on native over owning a TLS client or building libcurl into the C bundle. When a native caller
needs HTTPS, the route is kafkakn's own OpenSSL, one per binary; never `-z muldefs`, which runs one OpenSSL's code on
the other's structures.

**Reposilite, never Maven Central.** Publication to Central is a decision nobody has taken. Since
[B-75](docs/backlog/B-75-every-publish-gets-its-own-number.md) every publish is a numbered version,
`<head>.<run number>`, and is never overwritten.

**linuxArm64 is not published and does not run in CI** (the owner, 2026-09-25). It builds and runs on
request only (`-Pkafkakn.linuxArm64`, `ci/b-39/run.sh` on a Mac, whose Docker is an arm64 host). It has
been measured there down to glibc 2.17 ([B-39](docs/backlog/B-39-linux-arm64.md),
[B-44](docs/backlog/B-44-arm64-glibc-floor.md)). A public repository gets GitHub's `ubuntu-24.04-arm`
runner free, so adding it to CI costs no money; it was offered and declined. Nor is it published, which
would need that runner or an arm64 machine at publish time. What a user can rely on is the published
targets: `jvm` and `linuxX64`.

**Scope reversed on 2026-09-25, by the owner: administration beyond topics, and the modern group
protocols.** Consumer-group administration, topic configuration, adding partitions and deleting records
had been *not planned*. The KIP-848 protocol, static membership and cooperative rebalancing had been
*out of scope* for the consumer. Both are now stages 12 and 13. The order still puts the group
protocols after the rebalance listener ([B-50](docs/backlog/B-50-a-rebalance-listener.md)), which they
change, and administration after the consumer features it describes. **ACLs, OIDC token fetching,
Schema Registry and Streams stay out.** Schema Registry came in on 2026-09-28 at the owner's request (stage 21).
**ACLs were asked about the same day and stay out.** A service rarely grants its own rights; operators do, with
Kafka's tools or their platform's. Measuring them honestly would put an authorizer and `super.users` on the fixture
broker under the whole suite. They wait for a consumer that has to provision its own access.

**Reposilite is enough; Maven Central is not planned** (the owner, 2026-09-25). The question of Maven
Central was put again once the backlog closed, and answered: no. **Amended 2026-09-27, by the owner:**
a snapshot that every publish overwrote turned out to be the problem, not the absence of a release. So
publishes are numbered the way `sborka`'s are ([B-75](docs/backlog/B-75-every-publish-gets-its-own-number.md)).
That adds no release process: a publish is still one workflow run.

**The admin client's remaining options wait for a caller who needs them** (the owner, 2026-09-25):
- `OffsetSpec` max-timestamp;
- an isolation level for `listOffsets`;
- `APPEND` and `SUBTRACT` for topic configuration;
- a replica assignment for new partitions;
- deleting all records with the high-watermark marker.

Each was left out of its item (B-59, B-61, B-62, B-63) because no test here needs it. None becomes an item
until a consumer of this library asks for it. **Lifted on 2026-09-28 by the owner**, who asked for what had been put off: they are B-84 to B-88.

