# Break My Pipeline

A small, local change-data-capture (CDC) pipeline that streams live Wikipedia
edits into a search index, plus a test that **kills the indexer mid-stream and
proves nothing was lost**. The test is also run against a deliberately broken
indexer, which it must (and does) catch.

This is a learning project, not production software.

## How it works

```
Wikimedia edit stream (SSE)
        |
        v
   ingester (Go) ---- one transaction ---->  Postgres
                                              |- pages   (latest state of each page)
                                              |- outbox  (every change, never edited)
                                              '- stream_position (where we are in the feed)
                                                   |
                                                   | Debezium reads the Postgres log
                                                   v
                                                 Kafka  topic page-changes (3 partitions)
                                                   |
                                                   v
   indexer (Go): write to OpenSearch, THEN commit the Kafka offset
        |                         '--- cannot ever succeed ---> topic page-changes.dlq
        v                                                              |
   OpenSearch                                           replay (Go) puts them back
     |- changes  one document per edit (id = event id)
     '- pages    latest state per page (older versions rejected)
```

- **No double write.** The ingester writes only to Postgres. The page update and
  the outbox row are one transaction, so they cannot disagree. Debezium turns
  committed outbox rows into Kafka messages.
- **Safe to repeat.** Writing a change twice gives the same result: `changes`
  overwrites by event id, and `pages` uses the outbox id as an external version,
  so an older change can never replace a newer one.
- **Commit after the write.** The indexer commits a Kafka offset only after
  OpenSearch confirmed the write. A crash means the batch is delivered again, and
  repeating it is harmless.
- **Failures.** OpenSearch down: retry with backoff, no commit, nothing
  dead-lettered. A message that can never succeed (invalid JSON, a document the
  mapping rejects): sent to `page-changes.dlq` with a `reason` header, then
  committed.

## Run it

Needs Docker Desktop and Go. Ports 5432, 8083, 9092 and 9200 must be free.
Commands work in PowerShell or Git Bash. In Git Bash, put `MSYS_NO_PATHCONV=1`
in front of any `docker compose exec` command that contains a `/path`.

```
docker compose up -d --build
```

This starts everything, including the live ingester and the indexer. After about
a minute:

```
curl.exe localhost:9200/pages/_count
curl.exe "localhost:9200/pages/_search?size=3&pretty"
```

The count should be above 0 and keep growing. Stop everything and delete all data:

```
docker compose down -v
```

## The kill test

```
go run ./cmd/killtest
```

It takes a few minutes. It rebuilds the stack from scratch (`down -v`), loads
10000 generated events into Postgres, starts the indexer with a 100 ms pause per
batch so it is slow enough to catch, and sends it `SIGKILL` once between 1000 and
9000 documents are indexed. Then it restarts the indexer, waits for consumer lag
0, and compares Postgres (the source of truth) with OpenSearch. A run only counts
if the kill landed inside that window; otherwise it reports `INVALID RUN`.

Results from real runs, one run each, on a Windows laptop with Docker Desktop:

| | Correct indexer | `-sabotage` (offset committed BEFORE writing) |
|---|---|---|
| Events in Postgres | 10000 | 10000 |
| Documents in `changes` | 10000 | 9900 |
| Killed at about | 1000 documents | 1100 documents |
| Missing | **0** | **100** |
| Extra | 0 | 0 |
| Stale pages | 0 | 0 |
| Redelivered (written twice, absorbed) | 100 | 0 |
| Restart to lag 0 | 26.4 s | 17.3 s |
| Result | **PASS** | **FAIL** (as it must) |

```
go run ./cmd/killtest -sabotage
```

The sabotage run is the point. A test that has only ever passed proves little.
With the commit and write swapped, the same kill loses the one batch that was in
flight (100 events), and the test names the missing ids. So the PASS above could
have been a FAIL.

The indexer pauses (`INDEX_DELAY`) both before the write and between the write
and the commit. The second pause is what makes the "written but not yet
committed" case happen, which is why the correct run shows 100 redelivered
documents: Kafka sent them again, and OpenSearch absorbed them without creating
duplicates.

## Dead letters and replay

Publish a message that is not valid JSON:

```
echo 'badkey|{not json' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic page-changes --property parse.key=true --property "key.separator=|"
```

Indexing carries on, and the message appears on the dead-letter topic with the
reason:

```
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic page-changes.dlq --from-beginning --timeout-ms 5000 --property print.key=true --property print.headers=true
```

After you fix whatever made messages fail, move them back to the main topic:

```
go run ./cmd/replay
```

`replay` reads only up to where the dead-letter topic ended when it started, so a
message that fails again cannot make it loop. A message that was replayed
successfully is not replayed again by a second run. Replaying does not fix the
cause: the invalid JSON above fails again, the indexer dead-letters it again, and
each `replay` run then moves that fresh copy once more. Fix the cause first.

## Tests

```
go test ./...                          # unit tests, no containers

# Integration tests: start only the infrastructure, NOT the ingester or indexer.
# The tests empty and rewrite the same tables and indexes those two use.
docker compose up -d postgres kafka topics connect connector-setup opensearch
go test -tags integration ./...
```

If you already ran `docker compose up -d --build`, first run
`docker compose stop ingester indexer`.

## Limits

- **Counting starts at the Postgres write.** If the Wikimedia feed has a gap, for
  example the ingester is down longer than Wikimedia keeps history for
  `Last-Event-ID`, those edits are never seen. No claim is made about them.
- **One Kafka broker and one OpenSearch node.** Nothing here survives losing
  either one. The kill test only kills the indexer.
- **The kill is timed, not exact.** A short pause makes it very likely to land
  mid-batch, and an invalid run is reported when it misses. Each result above is
  a single run.
- **Skipped feed events** (log entries, categorizations) are not stored and do
  not advance the saved stream position, so after a reconnect a few may be read
  and skipped again. That is wasted work, not wrong data.
- **The `at` field is mapped as `date_nanos`** (years 1970 to 2262). A change
  outside that range is rejected by OpenSearch and dead-lettered.
- **No restart policy.** If the indexer exits on an error, it stays down until
  you start it again. Messages wait safely in Kafka.
- **Local defaults.** Passwords are `postgres`, OpenSearch security is off, and
  the ports are open on localhost. Do not expose this to a network.

## Data and attribution

Edit events come from Wikimedia EventStreams
(https://stream.wikimedia.org/v2/stream/recentchange), which is Wikimedia
Foundation data from Wikipedia and its sister projects. The ingester sends a
descriptive `User-Agent` as Wikimedia's usage guidelines ask. This project is not
affiliated with or endorsed by the Wikimedia Foundation.
