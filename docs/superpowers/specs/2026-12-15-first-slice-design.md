# Break My Pipeline: first slice (design)

## Intent
A small, local version of the pipeline that can go on a resume early and teaches
change data capture, Kafka and failure handling. It does not need to be production grade.

## Goals
- Live Wikipedia edits are searchable in OpenSearch within a few seconds.
- A test kills the indexer mid-stream, restarts it, and shows 0 lost and 0 duplicated documents.
- A bad message goes to a dead-letter topic and can be replayed after a fix.
- One command starts everything (`docker compose up`).
- A README with a diagram, the measured results and how to reproduce them.

## Non-goals (later milestones)
Kubernetes, Terraform, Grafana/OpenTelemetry, public web page, chaos buttons,
leaderboard, killing the Kafka broker, the separate stress-tester project.

## Anti-goals
- A "zero loss" claim that no test could have failed.
- Code Uday cannot explain in an interview.

## Approaches considered
| Approach | Trade-off |
|---|---|
| **A. Debezium (chosen by Uday)** | Industry standard, quickest; capture is mostly configuration |
| B. Own Go logical-replication reader | Deeper learning, much more time and subtle bugs |
| C. Go loop polling an outbox table | Simplest, but not real change data capture |

## Flow
```
Wikimedia SSE -> Go ingester -> Postgres (pages + outbox, one transaction)
  -> Debezium (outbox event router) -> Kafka
  -> Go indexer -> OpenSearch
                \-> dead-letter topic -> replay command
```

## Parts
**Ingester.** Reads `https://stream.wikimedia.org/v2/stream/recentchange`, sends a
descriptive User-Agent. In one transaction it upserts `pages`, inserts into `outbox`
and saves the stream position (`Last-Event-ID`). The event's `meta.id` is unique, so
a reconnect cannot insert it twice. It can also read a fixed file of events, for tests.

**Debezium.** Watches only `outbox`. Message key is wiki + page title, so all changes
to one page land in the same partition, in order.

**Indexer.** Writes two indexes:
- `changes`: one document per event, `_id` = event id. Redelivery overwrites, so no duplicates.
- `pages`: latest state per page, using the outbox id as an external version, so an
  older change cannot overwrite a newer one.

It commits the Kafka offset only after OpenSearch confirms the write. Automatic offset
commits are off. A version conflict on `pages` means the document is already there, so it
counts as success: no retry, no dead-letter. A lost reply is handled by writing again.

**Failures.** OpenSearch unavailable: retry with backoff and do not commit.
A message that can never succeed: send to the dead-letter topic with the reason,
then commit. `replay` puts dead-letter messages back on the main topic.

## The proof
1. Load a fixed set of events (size set by the builder, large enough that the kill lands mid-stream).
2. Kill the indexer with no warning, then restart it.
3. Wait for consumer lag to reach 0.
4. Compare event ids in Postgres with `_id`s in `changes`: report missing and extra.
   Check each `pages` document holds the newest version.
5. Report recovery time and how many messages were redelivered.

A run only counts if the kill happened while work was in progress. As a sanity check,
committing offsets before writing must make the test fail.

Counting starts at the Postgres write. Gaps in the Wikipedia feed are outside the guarantee.

## Build order
1. Ingester and Postgres.
2. Debezium and Kafka.
3. Indexer and search.
4. Kill test (the first point worth showing).
5. Dead-letter topic and replay.
6. README.

## Constraints
- Runs on Uday's Windows laptop with Docker Desktop. Go must be installed.
- Single Kafka broker.
- Follow Wikimedia usage guidelines and attribute the data.

## Left to the builder
Go libraries, table columns, partition count, batch size, container versions.
