package langserver

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	bq "cloud.google.com/go/bigquery"
	"github.com/kitagry/bqls/langserver/internal/bigquery"
	"github.com/kitagry/bqls/langserver/internal/lsp"
	"github.com/kitagry/bqls/langserver/internal/source"
	"github.com/sirupsen/logrus"
	"google.golang.org/api/option"
)

func TestJobLocation(t *testing.T) {
	const query = "SELECT n FROM `my-project.sample.numbers`"
	for _, tt := range []struct {
		name, sql, location, resolved string
		dryRun, conflict              bool
	}{
		{name: "regional table", sql: query, resolved: "asia-northeast1"},
		{name: "explicit", sql: query, location: "EU", resolved: "EU"},
		{name: "no table", sql: "SELECT 1 AS n", resolved: "US"},
		{name: "dry run", sql: query, resolved: "asia-northeast1", dryRun: true},
		{name: "mixed locations", sql: query + " UNION ALL SELECT n FROM `my-project.other.numbers`", conflict: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var inserts, polls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				state := "DONE"
				if r.Method == http.MethodGet && r.URL.Query().Get("location") != tt.resolved {
					t.Errorf("GET %s missing location %q", r.URL, tt.resolved)
				}
				switch r.Method + " " + r.URL.Path {
				case "POST /projects/my-project/jobs":
					inserts.Add(1)
					var req struct {
						JobReference  map[string]string
						Configuration struct {
							DryRun bool
							Query  struct {
								Query          string
								DefaultDataset json.RawMessage
							}
						}
					}
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
						return
					}
					if loc, present := req.JobReference["location"]; loc != tt.location || present != (tt.location != "") {
						t.Errorf("jobReference.location = %q (present %t), configured %q", loc, present, tt.location)
					}
					if c := req.Configuration; c.DryRun != tt.dryRun || c.Query.Query != tt.sql || c.Query.DefaultDataset != nil {
						t.Errorf("unexpected configuration: %+v", c)
					}
					if tt.conflict {
						w.WriteHeader(http.StatusBadRequest)
						fmt.Fprint(w, `{"error":{"code":400,"message":"Conflicting dataset locations"}}`)
						return
					}
				case "GET /projects/my-project/jobs/test-job":
					if polls.Add(1) == 1 {
						state = "RUNNING"
					}
				case "GET /projects/my-project/queries/test-job":
					fmt.Fprint(w, `{"jobComplete":true,"schema":{"fields":[{"name":"n","type":"INTEGER"}]},"totalRows":"1","rows":[{"f":[{"v":"1"}]}]}`)
					return
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					http.NotFound(w, r)
					return
				}
				fmt.Fprintf(w, `{"jobReference":{"projectId":"my-project","jobId":"test-job","location":%q},"configuration":{"query":{"query":%q}},"status":{"state":%q},"statistics":{"query":{}}}`, tt.resolved, tt.sql, state)
			}))
			defer server.Close()
			ctx := t.Context()
			logger := logrus.New()
			client, err := bigquery.New(ctx, "my-project", tt.location, false, logger, nil, option.WithEndpoint(server.URL+"/"), option.WithoutAuthentication())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			h := newHandler(logger, "")
			h.project = source.NewProjectWithBQClient("", client, logger)
			const uri = "file:///query.sql"
			if err := h.project.UpdateFile(uri, tt.sql, 1); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if inserts.Load() != 1 {
					t.Errorf("got %d inserts, want 1", inserts.Load())
				}
			}()
			if tt.dryRun {
				if _, err := h.project.Dryrun(ctx, uri); err != nil {
					t.Fatal(err)
				}
				return
			}
			result, err := h.commandExecuteQuery(ctx, lsp.ExecuteCommandParams{Arguments: []any{uri}})
			if tt.conflict {
				if err == nil || !strings.Contains(err.Error(), "Conflicting dataset locations") {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			info, err := result.TextDocument.URI.VirtualTextDocumentInfo()
			if err != nil || info.Location != tt.resolved {
				t.Fatalf("job URI: %s, error: %v", result.TextDocument.URI, err)
			}
			_, rows, err := h.project.GetJobInfo(ctx, info.ProjectID, info.JobID, info.Location)
			if err != nil || rows == nil || polls.Load() < 2 {
				t.Fatalf("polls: %d, rows: %v, error: %v", polls.Load(), rows, err)
			}
			var row []bq.Value
			if err := rows.Next(&row); err != nil {
				t.Fatal(err)
			}
		})
	}
}
