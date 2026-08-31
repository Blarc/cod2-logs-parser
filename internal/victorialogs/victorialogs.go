package victorialogs

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const defaultLimit = 5000

// Entry pairs a nanosecond timestamp with a log line.
type Entry struct {
	Timestamp int64
	Line      string
}

// FetchLines calls the VictoriaLogs log querying API and returns all matching
// log lines sorted oldest-first by nanosecond wall-clock timestamp.
//
// VictoriaLogs returns newline-delimited JSON records. Each record is expected
// to contain the standard _time and _msg fields. Pagination uses the API's
// limit/offset parameters, which return the newest records first; the results
// are sorted before being returned so callers can process them chronologically.
func FetchLines(ctx context.Context, cfg Config) ([]Entry, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("victoria logs URL is required")
	}
	if cfg.Query == "" {
		return nil, fmt.Errorf("victoria logs query is required")
	}

	start := cfg.Start
	if start == "" {
		start = time.Now().Add(-1 * time.Hour).UTC().Format(time.RFC3339)
	}
	end := cfg.End
	if end == "" {
		end = time.Now().UTC().Format(time.RFC3339)
	}

	endpoint := strings.TrimRight(cfg.URL, "/") + "/select/logsql/query"
	client := &http.Client{Timeout: 30 * time.Second}
	var entries []Entry

	for offset := 0; ; offset += defaultLimit {
		form := url.Values{}
		form.Set("query", cfg.Query)
		form.Set("start", start)
		form.Set("end", end)
		form.Set("limit", strconv.Itoa(defaultLimit))
		form.Set("offset", strconv.Itoa(offset))

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			return nil, fmt.Errorf("build victoria logs request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if cfg.Username != "" {
			req.SetBasicAuth(cfg.Username, cfg.Password)
		}

		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("victoria logs request: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			body, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr != nil {
				return nil, fmt.Errorf("read victoria logs error response: %w", readErr)
			}
			return nil, fmt.Errorf("victoria logs returned %d: %s", resp.StatusCode, body)
		}

		batchSize := 0
		err = func() error {
			defer resp.Body.Close()
			decoder := json.NewDecoder(bufio.NewReader(resp.Body))
			for {
				var record struct {
					Timestamp string `json:"_time"`
					Line      string `json:"_msg"`
				}
				if err := decoder.Decode(&record); err != nil {
					if err == io.EOF {
						return nil
					}
					return fmt.Errorf("decode response: %w", err)
				}
				batchSize++

				ts, err := parseTimestamp(record.Timestamp)
				if err != nil {
					continue
				}
				entries = append(entries, Entry{Timestamp: ts, Line: record.Line})
			}
		}()
		if err != nil {
			return nil, fmt.Errorf("parse victoria logs response: %w", err)
		}

		if batchSize < defaultLimit {
			break
		}
	}

	sort.SliceStable(entries, func(i, j int) bool {
		return entries[i].Timestamp < entries[j].Timestamp
	})
	return entries, nil
}

func parseTimestamp(value string) (int64, error) {
	if ns, err := strconv.ParseInt(value, 10, 64); err == nil {
		return ns, nil
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return 0, err
	}
	return t.UnixNano(), nil
}
