---
id: B-106
title: "Run kaputt over the admin fixes against the fixture broker, and pin what survives"
status: open
priority: P3
size: S
stage: stage-19-the-suite-in-ci
---

# B-106 — kaputt over the admin fixes needs the broker

`kafkakn-core` and `kafkakn-schema-registry` now apply sborka's mutation convention: kaputt, with its
version pinned by sborka (youndie/kaputt#5). Nothing is instrumented until `mutationTest` is named.

The first run replayed #128 (`a396656`) and #129 (`5255188`) on the JVM target. #124 and #103 are
native-only, and kaputt mutates one target per run. The run had no Docker on the machine, so the
tests were narrowed to the four classes that need no broker:

```bash
./gradlew --no-configuration-cache -Pkafkakn.noKafkaC :kafkakn-core:mutationTest \
  -Pmutation.since=a396656~1 -Pmutation.targets=jvm \
  -Pmutation.tests=io.github.youndie.kafkakn.AdminUnnamedFailureTest,io.github.youndie.kafkakn.HarnessTest,io.github.youndie.kafkakn.JvmDispatcherSeamTest,io.github.youndie.kafkakn.TranslateForJavaTest
```

Result: 27 mutants, 1 killed, 26 survived, 24 never executed, 63 s. On the fixes' own lines, 1 was
killed and 24 survived.

**This is not a verdict on the suite.** Every survivor except two is on a line only a broker
reaches: the `answer(...)` wrappers in `KafkaAdmin.jvm.kt` that #129 put around each admin call.

## What a run with the broker has to look at

- **Logic.** `createPartitions` maps two broker refusals to `IllegalArgumentException`:
  `InvalidPartitionsException || InvalidReplicaAssignmentException`. `||` → `&&` survives here.
  `deleteRecords` returns `.lowWatermark()`, and replacing that return with `0` survives too.
  `AdminPartitionsTest` and `AdminDeleteRecordsTest` should kill both once the broker runs.
- **Not holes, equivalents.** The other 22 survivors on the fixes' lines are the operation names and `": "` separators
  in the messages of `KafkaAdminException` / `IllegalArgumentException`. The tests check the type on
  both arms, never the wording.

- AC: the same command without `-Pmutation.tests`, with the fixture broker up (CI's compose step, or
  the box), and the logic mutants are killed or named here.
- Anchors: `kafkakn-core/src/jvmMain/kotlin/io/github/youndie/kafkakn/KafkaAdmin.jvm.kt`.
