package langserver

import (
	"context"
	"encoding/json"

	"github.com/kitagry/bqls/langserver/internal/lsp"
	"github.com/sourcegraph/jsonrpc2"
)

func (h *Handler) handleTextDocumentDidOpen(ctx context.Context, conn *jsonrpc2.Conn, req *jsonrpc2.Request) (result any, err error) {
	if req.Params == nil {
		return nil, &jsonrpc2.Error{Code: jsonrpc2.CodeInvalidParams}
	}

	var params lsp.DidOpenTextDocumentParams
	if err := json.Unmarshal(*req.Params, &params); err != nil {
		return nil, err
	}

	h.updateDocument(ctx, params.TextDocument.URI, params.TextDocument.Text, params.TextDocument.Version)

	return nil, nil
}

func (h *Handler) handleTextDocumentDidChange(ctx context.Context, conn *jsonrpc2.Conn, req *jsonrpc2.Request) (result any, err error) {
	if req.Params == nil {
		return nil, &jsonrpc2.Error{Code: jsonrpc2.CodeInvalidParams}
	}

	var params lsp.DidChangeTextDocumentParams
	if err := json.Unmarshal(*req.Params, &params); err != nil {
		return nil, err
	}

	if len(params.ContentChanges) == 0 {
		return nil, nil
	}
	// The server asks for full document sync, so the last change holds the
	// latest whole text.
	last := params.ContentChanges[len(params.ContentChanges)-1]
	h.updateDocument(ctx, params.TextDocument.URI, last.Text, params.TextDocument.Version)

	return nil, nil
}

func (h *Handler) handleTextDocumentDidClose(ctx context.Context, conn *jsonrpc2.Conn, req *jsonrpc2.Request) (result any, err error) {
	if req.Params == nil {
		return nil, &jsonrpc2.Error{Code: jsonrpc2.CodeInvalidParams}
	}

	var params lsp.DidCloseTextDocumentParams
	if err := json.Unmarshal(*req.Params, &params); err != nil {
		return nil, err
	}

	h.project.DeleteFile(params.TextDocument.URI)

	return nil, nil
}

func (h *Handler) handleTextDocumentDidSave(ctx context.Context, conn *jsonrpc2.Conn, req *jsonrpc2.Request) (result any, err error) {
	if req.Params == nil {
		return nil, &jsonrpc2.Error{Code: jsonrpc2.CodeInvalidParams}
	}

	var params lsp.DidSaveTextDocumentParams
	if err := json.Unmarshal(*req.Params, &params); err != nil {
		return nil, err
	}

	h.project.InvalidateDiagnostics(params.TextDocument.URI)
	h.requestDiagnostics(ctx, params.TextDocument.URI)
	h.requestDryRun(ctx, params.TextDocument.URI)

	return nil, nil
}

func (h *Handler) updateDocument(ctx context.Context, uri lsp.DocumentURI, text string, version int) {
	h.project.UpdateFile(uri, text, version)
	h.requestDiagnostics(ctx, uri)
}
