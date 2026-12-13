package langserver

import (
	"encoding/json"
	"errors"
	"flag"
	"go/ast"
	"go/parser"
	"go/token"
	"hash/fnv"
	"io"
	"io/fs"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/golang/mock/gomock"
	"github.com/kitagry/bqls/langserver/internal/bigquery/mock_bigquery"
	"github.com/kitagry/bqls/langserver/internal/lsp"
	"github.com/kitagry/bqls/langserver/internal/source"
	"github.com/kitagry/bqls/langserver/internal/source/helper"
	"github.com/sirupsen/logrus"
	"github.com/sourcegraph/jsonrpc2"
	"google.golang.org/api/cloudresourcemanager/v1"
)

// FuzzHandlers checks that the requests made at a cursor do not panic,
// whatever the text and the position are. The seeds are the SQL of the
// existing tests, also cut at the cursor and with a part removed, as the text
// is while the user is typing.
func FuzzHandlers(f *testing.F) {
	// Every seed takes tens of milliseconds, so a plain go test runs only a
	// sample of them to stay fast. Fuzzing starts from all of them.
	fuzzing := flag.Lookup("test.fuzz").Value.String() != ""
	for _, s := range sqlSeeds(f) {
		if fuzzing || s.sampled() {
			f.Add(s.src, s.pos.Line, s.pos.Character)
		}
	}

	var runs atomic.Int64
	f.Fuzz(func(t *testing.T, src string, line, character int) {
		// The wasm memory of go-googlesql is freed only by finalizers, and it
		// fills up within a few thousand runs without a GC.
		// https://github.com/kitagry/bqls/issues/805
		if runs.Add(1)%gcInterval == 0 {
			runtime.GC()
		}

		const uri lsp.DocumentURI = "file:///fuzz.sql"
		h := newFuzzHandler(t, uri, src)
		ctx := t.Context()
		pos := lsp.Position{Line: line, Character: character}
		docPos := lsp.TextDocumentPositionParams{TextDocument: lsp.TextDocumentIdentifier{URI: uri}, Position: pos}

		items, _ := h.handleTextDocumentCompletion(ctx, nil, fuzzRequest(t, docPos))
		if items, ok := items.([]lsp.CompletionItem); ok {
			for _, item := range items {
				_, _ = h.handleCompletionItemResolve(ctx, nil, fuzzRequest(t, item))
			}
		}
		_, _ = h.handleTextDocumentHover(ctx, nil, fuzzRequest(t, docPos))
		_, _ = h.handleTextDocumentDefinition(ctx, nil, fuzzRequest(t, docPos))
		_, _ = h.handleTextDocumentCodeAction(ctx, nil, fuzzRequest(t, lsp.CodeActionParams{
			TextDocument: lsp.TextDocumentIdentifier{URI: uri},
			Range:        lsp.Range{Start: pos, End: pos},
		}))
		_, _ = h.handleTextDocumentFormatting(ctx, nil, fuzzRequest(t, lsp.DocumentFormattingParams{
			TextDocument: lsp.TextDocumentIdentifier{URI: uri},
		}))
	})
}

const (
	seedSampleRate = 25
	gcInterval     = 200
)

func newFuzzHandler(t *testing.T, uri lsp.DocumentURI, src string) *Handler {
	t.Helper()
	ctrl := gomock.NewController(t)
	c := mock_bigquery.NewMockClient(ctrl)
	errNotFound := errors.New("not found")
	c.EXPECT().GetDefaultProject().Return("my-project").AnyTimes()
	c.EXPECT().ListProjects(gomock.Any()).Return([]*cloudresourcemanager.Project{{ProjectId: "my-project"}}, nil).AnyTimes()
	c.EXPECT().ListDatasets(gomock.Any(), gomock.Any()).Return([]*bigquery.Dataset{{ProjectID: "my-project", DatasetID: "dataset"}}, nil).AnyTimes()
	c.EXPECT().ListTables(gomock.Any(), gomock.Any(), gomock.Any()).Return([]*bigquery.Table{{ProjectID: "my-project", DatasetID: "dataset", TableID: "table"}}, nil).AnyTimes()
	c.EXPECT().GetDatasetMetadata(gomock.Any(), gomock.Any(), gomock.Any()).Return(&bigquery.DatasetMetadata{}, nil).AnyTimes()
	c.EXPECT().GetTableMetadata(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&bigquery.TableMetadata{
		Schema: bigquery.Schema{
			{Name: "id", Type: bigquery.IntegerFieldType},
			{Name: "name", Type: bigquery.StringFieldType},
			{Name: "created_at", Type: bigquery.TimestampFieldType},
			{Name: "tags", Type: bigquery.StringFieldType, Repeated: true},
			{Name: "record", Type: bigquery.RecordFieldType, Schema: bigquery.Schema{
				{Name: "x", Type: bigquery.IntegerFieldType},
				{Name: "items", Type: bigquery.RecordFieldType, Repeated: true, Schema: bigquery.Schema{
					{Name: "y", Type: bigquery.StringFieldType},
				}},
			}},
		},
	}, nil).AnyTimes()
	c.EXPECT().GetRoutineMetadata(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errNotFound).AnyTimes()
	c.EXPECT().DryRunSchema(gomock.Any(), gomock.Any()).Return(nil, errNotFound).AnyTimes()

	logger := logrus.New()
	logger.SetOutput(io.Discard)
	p := source.NewProjectWithBQClient("/", c, logger)
	if err := p.UpdateFile(uri, src, 1); err != nil {
		t.Fatal(err)
	}
	h := &Handler{project: p, logger: logger}
	h.initializeParams.Capabilities.TextDocument.CodeAction.CodeActionLiteralSupport.CodeActionKind.ValueSet = []lsp.CodeActionKind{lsp.CAKQuickFix}
	h.initializeParams.Capabilities.TextDocument.Completion.CompletionItem.SnippetSupport = true
	return h
}

func fuzzRequest(t *testing.T, params any) *jsonrpc2.Request {
	t.Helper()
	b, err := json.Marshal(params)
	if err != nil {
		t.Fatal(err)
	}
	raw := json.RawMessage(b)
	return &jsonrpc2.Request{Params: &raw}
}

type sqlSeed struct {
	src string
	pos lsp.Position
}

func (s sqlSeed) key() string {
	return s.src + "\x00" + s.pos.String()
}

// sampled picks the seed by its content rather than its index, so adding a
// test elsewhere does not change which of the existing seeds go test runs.
func (s sqlSeed) sampled() bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s.key()))
	return h.Sum32()%seedSampleRate == 0
}

var sqlLike = regexp.MustCompile(`(?i)\b(SELECT|FROM|WITH|DECLARE|CREATE|INSERT|UPDATE|DELETE|MERGE)\b|\|>`)

// sqlSeeds collects the SQL string literals of the tests under this
// directory. A "|" that is not the pipe operator marks the cursor, as in
// helper.GetLspPosition.
func sqlSeeds(tb testing.TB) []sqlSeed {
	tb.Helper()
	seen := make(map[string]bool)
	var seeds []sqlSeed
	add := func(src string, pos lsp.Position) {
		s := sqlSeed{src: src, pos: pos}
		if !seen[s.key()] {
			seen[s.key()] = true
			seeds = append(seeds, s)
		}
	}

	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			s, err := strconv.Unquote(lit.Value)
			if err != nil || !sqlLike.MatchString(s) {
				return true
			}
			files, _, cursor, err := helper.GetUTF16LspPosition(map[lsp.DocumentURI]string{"a.sql": s})
			if err != nil {
				files, cursor = map[lsp.DocumentURI]string{"a.sql": s}, helper.BytePositionToUTF16Position(s, helper.IndexToPosition(s, len(s)))
			}
			src := files["a.sql"]
			add(src, cursor)
			// The text while it is being typed: cut at the cursor, and with
			// the middle third removed.
			add(src[:utf16ByteOffset(src, cursor)], cursor)
			third := len(src) / 3
			add(src[:third]+src[2*third:], cursor)
			return true
		})
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	return seeds
}

// utf16ByteOffset returns the byte offset of a UTF-16 position on a line of
// src.
func utf16ByteOffset(src string, pos lsp.Position) int {
	lines := strings.Split(src, "\n")
	off := 0
	for _, l := range lines[:pos.Line] {
		off += len(l) + 1
	}
	return off + helper.UTF16PositionToBytePosition(src, pos).Character
}
