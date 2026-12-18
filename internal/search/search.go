// Package search writes changes to OpenSearch so that repeating a write is harmless.
package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"break-my-pipeline/internal/event"
)

// ErrPermanent marks a failure that retrying can never fix (e.g. the mapping
// rejects the document). Such messages go to the dead-letter topic.
var ErrPermanent = errors.New("permanent indexing failure")

type Client struct {
	base string
	http *http.Client
}

func New(baseURL string) *Client {
	return &Client{base: strings.TrimRight(baseURL, "/"), http: &http.Client{Timeout: 60 * time.Second}}
}

// do sends a request and returns the status and body.
func (c *Client) do(ctx context.Context, method, path, contentType string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

// "at" is date_nanos on purpose: it only holds years 1970-2262, so an absurd
// date is rejected by the mapping, which gives us a real "permanent" failure.
const mapping = `{"mappings":{"properties":{
  "event_id":{"type":"keyword"},"page_key":{"type":"keyword"},"wiki":{"type":"keyword"},
  "title":{"type":"text"},"editor":{"type":"keyword"},"comment":{"type":"text"},
  "version":{"type":"long"},"at":{"type":"date_nanos"}}}}`

// EnsureIndexes creates the changes and pages indexes if they do not exist.
func (c *Client) EnsureIndexes(ctx context.Context) error {
	for _, idx := range []string{"changes", "pages"} {
		status, body, err := c.do(ctx, http.MethodPut, "/"+idx, "application/json", []byte(mapping))
		if err != nil {
			return err
		}
		if status >= 300 && !bytes.Contains(body, []byte("resource_already_exists_exception")) {
			return fmt.Errorf("create index %s: %d %s", idx, status, body)
		}
	}
	return nil
}

type bulkResponse struct {
	Items []map[string]struct {
		Status int `json:"status"`
		Error  *struct {
			Type   string `json:"type"`
			Reason string `json:"reason"`
		} `json:"error"`
	} `json:"items"`
}

// Write indexes every change into both indexes with one _bulk request.
//   - changes: _id = event id. Writing again overwrites, so no duplicates.
//   - pages:   _id = page key, external version = Change.Version. An older or
//     equal version gets 409, which means "already have it": success.
//
// itemErrs lines up with changes. nil = written. An error wrapping
// ErrPermanent can never succeed; any other error is transient (retry).
// err is set when the whole request failed.
func (c *Client) Write(ctx context.Context, changes []event.Change) (itemErrs []error, err error) {
	itemErrs = make([]error, len(changes))
	if len(changes) == 0 {
		return itemErrs, nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, ch := range changes {
		for _, action := range []map[string]any{
			{"index": map[string]any{"_index": "changes", "_id": ch.EventID}},
			{"index": map[string]any{"_index": "pages", "_id": ch.PageKey,
				"version": ch.Version, "version_type": "external"}},
		} {
			if err := enc.Encode(action); err != nil {
				return nil, err
			}
			if err := enc.Encode(ch); err != nil {
				return nil, err
			}
		}
	}
	status, body, err := c.do(ctx, http.MethodPost, "/_bulk", "application/x-ndjson", buf.Bytes())
	if err != nil {
		return nil, err
	}
	if status == http.StatusBadRequest {
		// OpenSearch rejected the WHOLE request, which happens when one record
		// is invalid in a way it checks up front (e.g. an _id over 512 bytes).
		// Retrying cannot help. A single record is therefore permanent; a
		// bigger batch is split so the bad record is found and the good ones
		// still get written. (Rare, so the extra requests do not matter.)
		if len(changes) == 1 {
			itemErrs[0] = fmt.Errorf("%w: bulk rejected: status %d: %.200s", ErrPermanent, status, body)
			return itemErrs, nil
		}
		for i := range changes {
			one, err := c.Write(ctx, changes[i:i+1])
			if err != nil {
				return nil, err
			}
			itemErrs[i] = one[0]
		}
		return itemErrs, nil
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("bulk: status %d: %.200s", status, body)
	}
	var resp bulkResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("bulk response: %w", err)
	}
	if len(resp.Items) != 2*len(changes) {
		return nil, fmt.Errorf("bulk: got %d results for %d actions", len(resp.Items), 2*len(changes))
	}
	for i := range changes {
		var transient, permanent error
		for k := 0; k < 2; k++ { // k=0 changes, k=1 pages
			for _, item := range resp.Items[2*i+k] {
				ok := item.Status == 200 || item.Status == 201 || (k == 1 && item.Status == 409)
				if ok {
					continue
				}
				reason := fmt.Sprintf("status %d", item.Status)
				if item.Error != nil {
					reason = fmt.Sprintf("status %d: %s: %s", item.Status, item.Error.Type, item.Error.Reason)
				}
				if item.Status == 429 || item.Status >= 500 {
					transient = fmt.Errorf("transient: %s", reason)
				} else {
					permanent = fmt.Errorf("%w: %s", ErrPermanent, reason)
				}
			}
		}
		// Retry first: if the transient part later succeeds, a permanent
		// failure (if real) shows up again on the retry.
		if transient != nil {
			itemErrs[i] = transient
		} else {
			itemErrs[i] = permanent
		}
	}
	return itemErrs, nil
}

// ChangeVersions returns every document id in "changes" with its _version
// (1 = written once, 2+ = written again, i.e. redelivered).
func (c *Client) ChangeVersions(ctx context.Context) (map[string]int, error) {
	m, err := c.scrollVersions(ctx, "changes")
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = int(v)
	}
	return out, nil
}

// PageVersions returns each page key with the version stored in "pages".
// That index uses the change's version as its external _version.
func (c *Client) PageVersions(ctx context.Context) (map[string]int64, error) {
	return c.scrollVersions(ctx, "pages")
}

func (c *Client) scrollVersions(ctx context.Context, index string) (map[string]int64, error) {
	if status, body, err := c.do(ctx, http.MethodPost, "/"+index+"/_refresh", "", nil); err != nil {
		return nil, err
	} else if status != http.StatusOK {
		return nil, fmt.Errorf("refresh %s: %d %.200s", index, status, body)
	}
	type page struct {
		ScrollID string `json:"_scroll_id"`
		Hits     struct {
			Hits []struct {
				ID      string `json:"_id"`
				Version int64  `json:"_version"`
			} `json:"hits"`
		} `json:"hits"`
	}
	out := map[string]int64{}
	status, body, err := c.do(ctx, http.MethodPost, "/"+index+"/_search?scroll=1m", "application/json",
		[]byte(`{"size":1000,"version":true,"_source":false,"query":{"match_all":{}}}`))
	for {
		if err != nil {
			return nil, err
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("search %s: %d %.200s", index, status, body)
		}
		var p page
		if err := json.Unmarshal(body, &p); err != nil {
			return nil, err
		}
		if len(p.Hits.Hits) == 0 {
			c.do(ctx, http.MethodDelete, "/_search/scroll", "application/json",
				[]byte(fmt.Sprintf(`{"scroll_id":%q}`, p.ScrollID)))
			return out, nil
		}
		for _, h := range p.Hits.Hits {
			out[h.ID] = h.Version
		}
		status, body, err = c.do(ctx, http.MethodPost, "/_search/scroll", "application/json",
			[]byte(fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, p.ScrollID)))
	}
}
