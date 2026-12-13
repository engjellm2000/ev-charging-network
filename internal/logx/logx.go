// Package logx adds request-scoped fields to log lines. Middleware puts a
// request ID into the context; any slog call made with that context (the
// *Context variants, such as slog.InfoContext) then carries request_id, so
// every line one request produced can be found together.
package logx

import (
	"context"
	"io"
	"log/slog"
)

type key struct{}

// WithRequestID returns ctx carrying id.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, key{}, id)
}

// RequestID returns the ID stored by WithRequestID, or "".
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(key{}).(string)
	return id
}

type handler struct{ slog.Handler }

func (h handler) Handle(ctx context.Context, r slog.Record) error {
	if id := RequestID(ctx); id != "" {
		r.AddAttrs(slog.String("request_id", id))
	}
	return h.Handler.Handle(ctx, r)
}

func (h handler) WithAttrs(as []slog.Attr) slog.Handler { return handler{h.Handler.WithAttrs(as)} }
func (h handler) WithGroup(g string) slog.Handler       { return handler{h.Handler.WithGroup(g)} }

// Setup installs the default logger: text for people, JSON for log
// collectors. Both add request_id from the context.
func Setup(w io.Writer, json bool, level slog.Level) {
	opts := &slog.HandlerOptions{Level: level}
	var h slog.Handler = slog.NewTextHandler(w, opts)
	if json {
		h = slog.NewJSONHandler(w, opts)
	}
	slog.SetDefault(slog.New(handler{h}))
}
