package langserver

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	bq "cloud.google.com/go/bigquery"
	"github.com/golang/mock/gomock"
	"github.com/kitagry/bqls/langserver/internal/bigquery/mock_bigquery"
	"github.com/kitagry/bqls/langserver/internal/lsp"
	"github.com/kitagry/bqls/langserver/internal/source"
	"github.com/sirupsen/logrus"
	"github.com/sourcegraph/jsonrpc2"
)

func TestHandler_didSave_RefreshesDiagnosticsAfterTransientTableFetchFailure(t *testing.T) {
	const uri lsp.DocumentURI = "file:///a.sql"
	ctrl := gomock.NewController(t)
	bqClient := mock_bigquery.NewMockClient(ctrl)
	bqClient.EXPECT().GetDefaultProject().Return("p").AnyTimes()
	gomock.InOrder(
		bqClient.EXPECT().GetTableMetadata(gomock.Any(), "p", "d", "t").
			Return(nil, fmt.Errorf("transient network error")),
		bqClient.EXPECT().GetTableMetadata(gomock.Any(), "p", "d", "t").
			Return(&bq.TableMetadata{
				Type:   bq.RegularTable,
				Schema: bq.Schema{{Name: "x", Type: bq.IntegerFieldType}},
			}, nil).AnyTimes(),
	)
	p := source.NewProjectWithBQClient("/", bqClient, logrus.New())
	if err := p.UpdateFile(uri, "SELECT x FROM p.d.t", 1); err != nil {
		t.Fatal(err)
	}
	h := &Handler{
		project:           p,
		logger:            logrus.New(),
		diagnosticRequest: make(chan lsp.DocumentURI, 1),
		dryrunRequest:     make(chan lsp.DocumentURI, 1),
	}
	if failed, _ := h.diagnose(t.Context(), uri); len(failed[uri]) == 0 {
		t.Fatal("diagnose() reported nothing, want the failed table fetch to surface as a diagnostic")
	}

	raw := json.RawMessage(fmt.Sprintf(`{"textDocument":{"uri":%q}}`, uri))
	if _, err := h.handleTextDocumentDidSave(t.Context(), nil, &jsonrpc2.Request{Params: &raw}); err != nil {
		t.Fatalf("handleTextDocumentDidSave() error = %v", err)
	}
	got, _ := h.diagnose(t.Context(), uri)

	if len(got[uri]) != 0 {
		t.Errorf("diagnose() after didSave reported %+v, want no diagnostics once the table fetch succeeds", got[uri])
	}
}

func TestHandler_didChange(t *testing.T) {
	const uri lsp.DocumentURI = "file:///a.sql"
	tests := map[string]struct {
		changes  string
		wantText string
		wantDiag bool
	}{
		// A notification without changes has nothing to apply, so the
		// document stays as it is.
		"no content changes": {
			changes:  `[]`,
			wantText: "SELECT 1",
		},
		// With full document sync, each change holds the whole text, and
		// the last one is the latest.
		"several content changes": {
			changes:  `[{"text":"SELECT 2"},{"text":"SELECT 3"}]`,
			wantText: "SELECT 3",
			wantDiag: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newTestHandlerWithFile(t, uri, "SELECT 1")
			h.diagnosticRequest = make(chan lsp.DocumentURI, 1)

			raw := json.RawMessage(fmt.Sprintf(`{"textDocument":{"uri":%q,"version":2},"contentChanges":%s}`, uri, tt.changes))
			if _, err := h.handleTextDocumentDidChange(t.Context(), nil, &jsonrpc2.Request{Params: &raw}); err != nil {
				t.Fatalf("handleTextDocumentDidChange() error = %v", err)
			}

			if got, _ := h.project.GetFile(uri); got != tt.wantText {
				t.Errorf("text after didChange = %q, want %q", got, tt.wantText)
			}
			if gotDiag := len(h.diagnosticRequest) == 1; gotDiag != tt.wantDiag {
				t.Errorf("diagnostics requested = %t, want %t", gotDiag, tt.wantDiag)
			}
		})
	}
}

func newClosableTestHandler(t *testing.T, uri lsp.DocumentURI) *Handler {
	t.Helper()
	bqClient := mock_bigquery.NewMockClient(gomock.NewController(t))
	bqClient.EXPECT().Close().Return(nil).AnyTimes()
	p := source.NewProjectWithBQClient("/", bqClient, logrus.New())
	if err := p.UpdateFile(uri, "SELECT 1", 1); err != nil {
		t.Fatal(err)
	}
	// No scheduler consumes diagnosticRequest.
	h := newHandler(logrus.New(), "test")
	h.project = p
	return h
}

func documentSyncNotifications(uri lsp.DocumentURI) map[string]func(h *Handler, ctx context.Context) error {
	return map[string]func(h *Handler, ctx context.Context) error{
		"didOpen": func(h *Handler, ctx context.Context) error {
			raw := json.RawMessage(fmt.Sprintf(`{"textDocument":{"uri":%q,"version":2,"text":"SELECT 2"}}`, uri))
			_, err := h.handleTextDocumentDidOpen(ctx, nil, &jsonrpc2.Request{Params: &raw})
			return err
		},
		"didChange": func(h *Handler, ctx context.Context) error {
			raw := json.RawMessage(fmt.Sprintf(`{"textDocument":{"uri":%q,"version":2},"contentChanges":[{"text":"SELECT 2"}]}`, uri))
			_, err := h.handleTextDocumentDidChange(ctx, nil, &jsonrpc2.Request{Params: &raw})
			return err
		},
		"didSave": func(h *Handler, ctx context.Context) error {
			raw := json.RawMessage(fmt.Sprintf(`{"textDocument":{"uri":%q}}`, uri))
			_, err := h.handleTextDocumentDidSave(ctx, nil, &jsonrpc2.Request{Params: &raw})
			return err
		},
	}
}

func TestHandler_documentSync_AfterClose(t *testing.T) {
	const uri lsp.DocumentURI = "file:///a.sql"
	for name, send := range documentSyncNotifications(uri) {
		t.Run(name, func(t *testing.T) {
			h := newClosableTestHandler(t, uri)
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}

			// A send on a request channel Close has closed would panic here.
			if err := send(h, t.Context()); err != nil {
				t.Fatalf("%s after Close error = %v", name, err)
			}
		})
	}
}
