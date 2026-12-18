// Command killtest proves the pipeline loses nothing when the indexer is killed.
//
// It rebuilds the whole stack from scratch, loads a fixed set of events, kills
// the indexer with SIGKILL while it is mid-stream, restarts it, waits for it to
// catch up, and then compares Postgres (the source of truth) with OpenSearch.
//
// With -sabotage the indexer commits offsets BEFORE writing. The test must then
// FAIL; if it did not, the test could not catch the bug it claims to rule out.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"break-my-pipeline/internal/search"
	"break-my-pipeline/internal/store"
	"break-my-pipeline/internal/verify"
)

const (
	dsn        = "postgres://postgres:postgres@localhost:5432/bmp"
	opensearch = "http://localhost:9200"
	connectURL = "http://localhost:8083"
	broker     = "localhost:9092"
)

func main() {
	sabotage := flag.Bool("sabotage", false, "indexer commits offsets before writing (the test must then fail)")
	total := flag.Int("n", 10000, "number of events to load")
	delay := flag.String("delay", "100ms", "INDEX_DELAY for the indexer (slows it so the kill lands mid-stream)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	idxEnv := []string{"INDEX_DELAY=" + *delay}
	if *sabotage {
		idxEnv = append(idxEnv, "COMMIT_BEFORE_WRITE=1")
	}
	lo, hi := *total/10, *total*9/10 // kill when "changes" holds between 10% and 90%

	step("tear down and rebuild")
	must(compose(ctx, nil, "down", "-v", "--remove-orphans"))
	must(compose(ctx, nil, "build", "ingester", "indexer"))
	must(compose(ctx, nil, "up", "-d", "postgres", "kafka", "topics", "connect", "connector-setup", "opensearch"))
	must(waitFor(ctx, "connector RUNNING", 5*time.Minute, connectorRunning))
	must(waitFor(ctx, "opensearch", 2*time.Minute, func() (bool, error) { return httpOK(opensearch + "/_cluster/health") }))

	step(fmt.Sprintf("load %d events into Postgres", *total))
	must(compose(ctx, nil, "run", "--rm", "ingester", "-generate", fmt.Sprint(*total)))

	step("start indexer (" + strings.Join(idxEnv, " ") + ")")
	must(compose(ctx, idxEnv, "up", "-d", "indexer"))

	step(fmt.Sprintf("wait until 'changes' holds %d-%d documents", lo, hi))
	var atKill int
	deadline := time.Now().Add(3 * time.Minute)
	for {
		n, err := countChanges(ctx)
		if err == nil && n >= hi {
			invalid(fmt.Sprintf("indexer already had %d documents; the kill would miss the window. Try a larger -delay", n))
		}
		if err == nil && n >= lo {
			atKill = n
			break
		}
		if time.Now().After(deadline) {
			invalid("indexer made no progress within 3 minutes")
		}
		sleep(ctx, 200*time.Millisecond)
	}
	must(compose(ctx, nil, "kill", "indexer"))
	fmt.Printf("killed indexer (SIGKILL) with about %d of %d documents indexed\n", atKill, *total)

	step("restart indexer")
	must(compose(ctx, nil, "start", "indexer"))
	restartedAt := time.Now()
	must(waitFor(ctx, "consumer lag 0", 5*time.Minute, func() (bool, error) { return caughtUp(ctx, *total) }))
	recovery := time.Since(restartedAt)

	step("compare Postgres with OpenSearch")
	st, err := store.New(ctx, dsn)
	must(err)
	defer st.Close()
	want, err := st.AllChanges(ctx)
	must(err)
	sc := search.New(opensearch)
	changes, err := sc.ChangeVersions(ctx)
	must(err)
	pages, err := sc.PageVersions(ctx)
	must(err)
	r := verify.Compare(want, changes, pages)

	fmt.Println()
	fmt.Printf("events in Postgres:    %d\n", len(want))
	fmt.Printf("documents in changes:  %d\n", len(changes))
	fmt.Printf("killed at about:       %d documents\n", atKill)
	fmt.Printf("missing:               %d %s\n", len(r.Missing), sample(r.Missing))
	fmt.Printf("extra:                 %d %s\n", len(r.Extra), sample(r.Extra))
	fmt.Printf("stale pages:           %d %s\n", len(r.StalePages), sample(r.StalePages))
	fmt.Printf("redelivered:           %d\n", r.Redelivered)
	fmt.Printf("restart to lag 0:      %.1fs\n", recovery.Seconds())
	if len(want) != *total {
		invalid(fmt.Sprintf("Postgres holds %d events, expected %d", len(want), *total))
	}
	if r.Passed() {
		fmt.Println("RESULT: PASS")
		return
	}
	fmt.Println("RESULT: FAIL")
	os.Exit(1)
}

// ---- helpers ----

func step(s string) { fmt.Printf("\n== %s\n", s) }

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "killtest error:", err)
		os.Exit(2)
	}
}

func invalid(why string) {
	fmt.Println("RESULT: INVALID RUN:", why)
	os.Exit(2)
}

func sample(ids []string) string {
	if len(ids) == 0 {
		return ""
	}
	if len(ids) > 3 {
		ids = append(ids[:3:3], "...")
	}
	return "(" + strings.Join(ids, ", ") + ")"
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// compose runs `docker compose <args>`; env adds variables the compose file substitutes.
func compose(ctx context.Context, env []string, args ...string) error {
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	cmd.Env = append(os.Environ(), env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker compose %s: %w\n%s", strings.Join(args, " "), err, out.String())
	}
	return nil
}

func waitFor(ctx context.Context, what string, timeout time.Duration, ok func() (bool, error)) error {
	fmt.Printf("waiting for %s ...\n", what)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if done, err := ok(); err == nil && done {
			return nil
		}
		sleep(ctx, time.Second)
	}
	return fmt.Errorf("timed out waiting for %s", what)
}

func httpGet(url string) (int, []byte, error) {
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(url)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

func httpOK(url string) (bool, error) {
	s, _, err := httpGet(url)
	return s == 200, err
}

func connectorRunning() (bool, error) {
	s, b, err := httpGet(connectURL + "/connectors/outbox/status")
	if err != nil || s != 200 {
		return false, err
	}
	var st struct {
		Tasks []struct{ State string } `json:"tasks"`
	}
	if err := json.Unmarshal(b, &st); err != nil {
		return false, err
	}
	return len(st.Tasks) > 0 && st.Tasks[0].State == "RUNNING", nil
}

func countChanges(ctx context.Context) (int, error) {
	post := func(path string) (*http.Response, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, opensearch+path, nil)
		return http.DefaultClient.Do(req)
	}
	if resp, err := post("/changes/_refresh"); err != nil {
		return 0, err
	} else {
		resp.Body.Close()
	}
	s, b, err := httpGet(opensearch + "/changes/_count")
	if err != nil || s != 200 {
		return 0, fmt.Errorf("count: %d %v", s, err)
	}
	var c struct{ Count int }
	return c.Count, json.Unmarshal(b, &c)
}

// caughtUp is true when group "indexer" has committed every message on
// page-changes, and that is all total messages (so lag 0 is not just "Debezium is behind").
func caughtUp(ctx context.Context, total int) (bool, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return false, err
	}
	defer cl.Close()
	lags, err := kadm.NewClient(cl).Lag(ctx, "indexer")
	if err != nil {
		return false, err
	}
	g, ok := lags["indexer"]
	if !ok || g.Error() != nil {
		return false, nil
	}
	var end, lag int64
	for _, p := range g.Lag["page-changes"] {
		if p.Err != nil {
			return false, nil
		}
		end += p.End.Offset
		lag += p.Lag
	}
	return len(g.Lag["page-changes"]) == 3 && end == int64(total) && lag == 0, nil
}
