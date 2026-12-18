// Package stream reads a Server-Sent Events (SSE) feed such as Wikimedia's.
package stream

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// UserAgent identifies this client to Wikimedia (their policy asks for this).
// It deliberately contains no personal contact details.
const UserAgent = "break-my-pipeline/0.1 (local learning project; CDC demo)"

// Read connects to url and calls handle for every event until the stream
// ends, ctx is cancelled, or handle returns an error. If lastEventID is not
// empty it asks the server to resume after that event. A stream that ends
// cleanly returns nil, so callers should reconnect.
func Read(ctx context.Context, url, lastEventID string, handle func(id string, data []byte) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("User-Agent", UserAgent)
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req) // no overall timeout: the stream is endless
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stream: unexpected status %s", resp.Status)
	}

	// bufio.Reader.ReadBytes grows as needed, so lines of any length are read
	// in full (bufio.Scanner would fail on lines over 64 KB).
	r := bufio.NewReader(resp.Body)
	var id string
	var data []byte
	haveData := false
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			line = bytes.TrimRight(line, "\r\n")
			switch {
			case len(line) == 0: // blank line ends one event
				if haveData {
					if herr := handle(id, data); herr != nil {
						return herr
					}
				}
				data, haveData = nil, false
			case line[0] == ':': // comment / keep-alive
			default:
				field, value, _ := strings.Cut(string(line), ":")
				value = strings.TrimPrefix(value, " ")
				switch field {
				case "id":
					id = value
				case "data":
					if haveData {
						data = append(data, '\n')
					}
					data = append(data, value...)
					haveData = true
				}
			}
		}
		if err != nil {
			if err == io.EOF || ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}
