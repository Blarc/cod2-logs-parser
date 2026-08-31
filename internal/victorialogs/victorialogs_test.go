package victorialogs

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestFetchLines(t *testing.T) {
	var gotMethod, gotPath string
	var gotForm url.Values
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		gotForm = r.Form
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(
			`{"_time":"2026-08-31T08:00:02.000000001Z","_msg":"00:02 K;victim;1;axis;Bob;killer;2;allies;Alice;mp40;10;MOD;body"}` + "\n" +
				`{"_time":"2026-08-31T08:00:01Z","_msg":"00:01 InitGame: \\mapname\\mp_carentan"}` + "\n"))
	}))
	defer server.Close()

	entries, err := FetchLines(context.Background(), Config{
		URL:      server.URL + "/",
		Query:    `app:cod2`,
		Username: "user",
		Password: "pass",
		Start:    "2026-08-31T08:00:00Z",
		End:      "2026-08-31T08:01:00Z",
	})
	if err != nil {
		t.Fatalf("FetchLines: %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/select/logsql/query" {
		t.Errorf("path = %q, want /select/logsql/query", gotPath)
	}
	if gotForm.Get("query") != "app:cod2" || gotForm.Get("start") != "2026-08-31T08:00:00Z" || gotForm.Get("end") != "2026-08-31T08:01:00Z" {
		t.Errorf("unexpected form values: %v", gotForm)
	}
	if gotForm.Get("limit") != "5000" || gotForm.Get("offset") != "0" {
		t.Errorf("unexpected pagination values: %v", gotForm)
	}

	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(entries))
	}
	if entries[0].Line[:5] != "00:01" || entries[1].Line[:5] != "00:02" {
		t.Errorf("entries are not oldest-first: %#v", entries)
	}
	if entries[0].Timestamp >= entries[1].Timestamp {
		t.Errorf("timestamps are not ordered: %#v", entries)
	}
}

func TestFetchLinesRequiresQueryAndURL(t *testing.T) {
	if _, err := FetchLines(context.Background(), Config{}); err == nil {
		t.Fatal("FetchLines should reject an empty URL")
	}
	if _, err := FetchLines(context.Background(), Config{URL: "http://example.test"}); err == nil {
		t.Fatal("FetchLines should reject an empty query")
	}
}
