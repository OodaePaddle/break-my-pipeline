# Break My Pipeline: First Slice Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A local CDC pipeline from live Wikipedia edits to OpenSearch that provably loses and duplicates nothing when the indexer is killed.

**Architecture:** A Go ingester writes to Postgres with an outbox table. Debezium publishes the outbox to Kafka. A Go indexer writes to OpenSearch and commits offsets only afterwards.

**Tech Stack:** Go (current stable), `jackc/pgx/v5`, `twmb/franz-go`, OpenSearch over `net/http`, Docker Compose (Postgres, Kafka in KRaft mode, Debezium Connect, OpenSearch).

**Spec:** `docs/superpowers/specs/2026-12-15-first-slice-design.md`

## Global Constraints
- Runs on Windows with Docker Desktop: no shell scripts; tooling is Go or `docker compose`.
- Single Kafka broker. Pin every container image version.
- Module name `break-my-pipeline`. Topics `page-changes` (3 partitions) and `page-changes.dlq` (1). Indexes `changes` and `pages`. Consumer group `indexer`.
- Automatic offset commits are off.
- Counting starts at the Postgres write.
- Send a descriptive User-Agent to Wikimedia and attribute the data. No personal email in code.
- Tests needing containers use the build tag `integration`.

## Review Focus
1. Stream events that are not edits (log, categorize, `canary` domain): skipped, not stored (Task 1).
2. Very long stream lines (over 64 KB): read in full, no crash (Task 3).
3. Stream disconnect: reconnect from the saved position, no duplicates (Task 3).
4. OpenSearch down: retry, no commit, nothing dead-lettered (Task 6).
5. Running `replay` twice: same final state (Task 8).

---

### Task 1: Skeleton and event parsing
**Files:** Create `go.mod`, `.gitignore`, `internal/event/event.go`, `internal/event/event_test.go`

**Produces:**
- `type Change struct { EventID, PageKey, Wiki, Title, Editor, Comment string; Version int64; At time.Time }` with snake_case JSON tags
- `var ErrSkip error`
- `func ParseWiki(data []byte) (Change, error)`: `EventID` = `meta.id`, `PageKey` = `wiki + ":" + title`
- `func Generate(n int) []Change`: deterministic, ids `test-000001` upward, spread over 200 pages

- [x] Check `go version` works (install with `winget install GoLang.Go` if not); run `git init` and `go mod init break-my-pipeline`.
- [x] Write failing tests:
  - `TestParseEdit`: a sample `edit` event gives `PageKey == "enwiki:Boston"` and the expected id, editor and comment.
  - `TestParseSkips`: `type` `log`, `categorize`, and `meta.domain == "canary"` each give `ErrSkip`.
  - `TestParseBadJSON`: an error that is not `ErrSkip`.
  - `TestGenerate`: two calls are equal, 10000 unique ids, 200 distinct pages.
- [x] Run `go test ./internal/event/` and see it fail.
- [x] Implement; accept types `edit` and `new`.
- [x] Run tests (pass); commit `feat: parse Wikipedia change events`.

### Task 2: Postgres store
**Files:** Create `db/schema.sql`, `docker-compose.yml`, `internal/store/store.go`, `internal/store/store_test.go`

**Consumes:** `event.Change`

**Produces:**
- `func New(ctx context.Context, dsn string) (*Store, error)`
- `func (s *Store) Save(ctx context.Context, c event.Change, lastEventID string) (inserted bool, err error)`
- `func (s *Store) LastEventID(ctx context.Context) (string, error)`
- `func (s *Store) AllChanges(ctx context.Context) ([]event.Change, error)`

Schema: `pages(page_key pk, wiki, title, editor, comment, version bigint, updated_at)`; `outbox(id bigint pk, event_id text unique, aggregatetype text default 'page', aggregateid text, type text default 'edit', payload jsonb)` with sequence `outbox_id_seq`; `stream_position(id int pk, last_event_id text)`.

- [x] Add a `postgres` service with `wal_level=logical`, port 5432, schema mounted as an init script.
- [x] Write failing integration tests:
  - `TestSaveWritesBoth`: one `Save` gives one outbox row and one page row with the same version; the payload's `version` equals `outbox.id`.
  - `TestSaveDuplicate`: the same `EventID` twice returns `inserted == false` and adds nothing.
  - `TestPositionSaved`: `LastEventID` returns the value passed to `Save`.
- [x] Run `docker compose up -d postgres`, then `go test -tags integration ./internal/store/`; see it fail.
- [x] Implement `Save` as one transaction: take `nextval`, set `Version`, insert outbox `ON CONFLICT (event_id) DO NOTHING`, upsert `pages` only if inserted, save the position.
- [x] Tests pass; commit `feat: transactional outbox store`.

### Task 3: Ingester
**Files:** Create `cmd/ingester/main.go`, `internal/stream/sse.go`, `internal/stream/sse_test.go`

**Consumes:** `event.ParseWiki`, `event.Generate`, `store.Store`

**Produces:**
- `func Read(ctx context.Context, url, lastEventID string, handle func(id string, data []byte) error) error`
- `ingester` flags: `-generate N` (save N generated events and exit); default is live. Env `DATABASE_URL`.

- [x] Write failing tests against an `httptest` server:
  - `TestReadEvents`: two events arrive with their ids and data.
  - `TestReadSendsLastEventID`: the request carries `Last-Event-ID` and `User-Agent`.
  - `TestReadLongLine`: a 200 KB data line arrives intact.
- [x] Run `go test ./internal/stream/`; see it fail.
- [x] Implement with `bufio.Reader`. `main` reconnects with backoff (1s doubling to 30s) from `LastEventID`, and skips `ErrSkip`.
- [x] Tests pass. Run the ingester for 30 seconds; `SELECT count(*) FROM outbox` is above 0.
- [x] Commit `feat: ingest live edits`.

### Task 4: Debezium and Kafka
**Files:** Modify `docker-compose.yml`; create `deploy/debezium.json`

**Produces:** messages on `page-changes`, key = page key, value = `event.Change` JSON.

- [x] Add `kafka` (host port 9092), a one-shot service creating both topics, `connect` (port 8083), and a one-shot service that registers the connector with `PUT /connectors/outbox/config`, so re-running is safe.
- [x] Configure: `plugin.name=pgoutput`, `table.include.list=public.outbox`, the outbox `EventRouter` transform with key `aggregateid`, route to `page-changes`, expanded JSON payload, schemas off.
- [x] Verify: `docker compose up -d`, run `ingester -generate 5`, consume the topic with the Kafka console consumer printing keys. Expected: 5 messages, plain JSON matching `event.Change`, page keys as keys.
- [x] Run `docker compose up -d` again; the connector status is still `RUNNING`.
- [x] Commit `feat: publish outbox to Kafka`.

### Task 5: OpenSearch sink
**Files:** Modify `docker-compose.yml`; create `internal/search/search.go`, `internal/search/search_test.go`

**Consumes:** `event.Change`

**Produces:**
- `func New(baseURL string) *Client`
- `func (c *Client) EnsureIndexes(ctx context.Context) error`
- `func (c *Client) Write(ctx context.Context, changes []event.Change) (itemErrs []error, err error)`: `itemErrs` lines up with `changes`
- `var ErrPermanent error`
- `func (c *Client) ChangeVersions(ctx context.Context) (map[string]int, error)`: id to `_version`
- `func (c *Client) PageVersions(ctx context.Context) (map[string]int64, error)`: page key to `version`

- [ ] Add `opensearch` (single node, security off, port 9200).
- [ ] Write failing integration tests:
  - `TestWriteTwice`: same change twice, no errors, one `changes` document with `_version` 2.
  - `TestOlderDoesNotOverwrite`: version 103 then 102 for one page; `pages` holds 103 and the second call reports no error.
  - `TestMappingRejection`: a change the mapping rejects (a year beyond the date field's range) wraps `ErrPermanent`, and the good item beside it succeeds.
- [ ] Run `go test -tags integration ./internal/search/`; see it fail.
- [ ] Implement with `_bulk`; `pages` uses `version_type=external`; 409 on `pages` is success; 429 and 5xx are transient; other 4xx items are permanent. Both reads use scroll.
- [ ] Tests pass; commit `feat: idempotent OpenSearch writes`.

### Task 6: Indexer
**Files:** Create `internal/index/index.go`, `internal/index/index_test.go`, `cmd/indexer/main.go`, `Dockerfile`; modify `docker-compose.yml`

**Consumes:** `search.Client.Write`, `search.ErrPermanent`

**Produces:**
- `type Record struct { Key, Value []byte }`
- `type Sink interface { Write(context.Context, []event.Change) ([]error, error) }`
- `type DeadLetter interface { Send(ctx context.Context, r Record, reason string) error }`
- `func Process(ctx context.Context, sink Sink, dlq DeadLetter, batch []Record) error`: nil only when every record is written or dead-lettered
- Env: `INDEX_DELAY` (pause before each write), `COMMIT_BEFORE_WRITE=1` (deliberately wrong order, for the sanity check)

- [ ] Write failing tests with fakes:
  - `TestAllWritten`: returns nil, DLQ empty.
  - `TestBadJSONDeadLettered`: the bad record goes to the DLQ, the others are written.
  - `TestPermanentDeadLettered`: an `ErrPermanent` item goes to the DLQ with its reason.
  - `TestTransientRetried`: two failures then success; written once the sink recovers, DLQ empty.
  - `TestCancelledWhileDown`: sink always failing and context cancelled returns an error.
  - `TestDLQFailure`: a `Send` error makes `Process` return an error.
- [ ] Run `go test ./internal/index/`; see it fail.
- [ ] Implement `Process` (backoff 1s doubling to 30s). In `main`: franz-go with `DisableAutoCommit`, batches of 100, commit after `Process` returns nil, exit on error, session timeout 10s.
- [ ] Add the `indexer` and `ingester` compose services. `docker compose up -d --build`; within a minute `curl localhost:9200/pages/_count` is above 0.
- [ ] Commit `feat: index changes from Kafka`.

### Task 7: The kill test
**Files:** Create `internal/verify/verify.go`, `internal/verify/verify_test.go`, `cmd/killtest/main.go`

**Consumes:** `store.AllChanges`, `search.ChangeVersions`, `search.PageVersions`

**Produces:**
- `type Report struct { Missing, Extra, StalePages []string; Redelivered int }`
- `func Compare(want []event.Change, changes map[string]int, pages map[string]int64) Report`
- `func (r Report) Passed() bool`: no missing, extra or stale
- `killtest` flag `-sabotage`

- [ ] Write failing tests: `TestClean` passes; `TestMissing`, `TestExtra`, `TestStalePage` each fail and name the item; `TestRedelivered` counts `_version > 1` and still passes.
- [ ] Run `go test ./internal/verify/`; see it fail; implement; tests pass.
- [ ] Implement `killtest`: `docker compose down -v`; start everything except `ingester` and `indexer`; run `ingester -generate 10000`; start `indexer` with `INDEX_DELAY=100ms`; when `changes` holds 1000 to 9000 documents, `docker compose kill indexer`; restart it; wait for group lag 0 (timeout 5 minutes); compare. Exit 1 on failure. Report the run as invalid if the kill missed that window. Print missing, extra, stale, redelivered and seconds from restart to lag 0.
- [ ] Run `go run ./cmd/killtest`. Expected: PASS, 0 missing, 0 extra.
- [ ] Run `go run ./cmd/killtest -sabotage` (sets `COMMIT_BEFORE_WRITE=1`). Expected: FAIL with missing events. If redelivered is 0 or nothing is missing, lengthen `INDEX_DELAY` and repeat; record the real numbers.
- [ ] Commit `test: prove no loss when the indexer is killed`.

### Task 8: Dead-letter replay
**Files:** Modify `cmd/indexer/main.go`; create `cmd/replay/main.go`, `cmd/replay/replay_test.go`

**Consumes:** `index.DeadLetter`, `index.Record`

**Produces:** DLQ messages keep the original key and value, with header `reason`. `replay` republishes them to `page-changes` and commits under group `replay`.

- [ ] Write failing integration test `TestReplay`: publish a record to the DLQ, run replay, it appears on `page-changes` with the same key and value; a second run moves nothing.
- [ ] Run `go test -tags integration ./cmd/replay/`; see it fail; implement, stopping at the end offsets read at startup so a re-failing message cannot loop.
- [ ] Tests pass. Publish invalid JSON to `page-changes`; it lands in the DLQ and indexing continues.
- [ ] Commit `feat: replay dead-lettered messages`.

### Task 9: README
**Files:** Create `README.md`

- [ ] Write: one-paragraph summary, diagram, how to run, kill-test results copied from real runs (including the sabotage run), limits (single broker, feed gaps not covered), Wikimedia attribution.
- [ ] Follow it from a fresh `docker compose down -v`; every command works.
- [ ] Commit `docs: README with measured results`.
