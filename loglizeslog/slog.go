// Package loglizeslog is a log/slog handler: records go to Loglize Logs (with EnableLogs), records at or above
// EventLevel become events, the rest become breadcrumbs. It can wrap another handler so logs still reach stdout.
package loglizeslog

import (
	"context"
	"log/slog"

	"github.com/qoolize-tech/loglize-go"
)

// Options configure the handler.
type Options struct {
	Level      slog.Leveler // lowest level handled (default Info)
	EventLevel slog.Leveler // lowest level sent as an event (default Error); nil keeps Error
	Next       slog.Handler // optional handler that also receives every record
}

type handler struct {
	opts   Options
	attrs  []slog.Attr
	groups []string
}

// NewHandler returns the handler.
func NewHandler(opts Options) slog.Handler {
	if opts.Level == nil {
		opts.Level = slog.LevelInfo
	}
	if opts.EventLevel == nil {
		opts.EventLevel = slog.LevelError
	}
	return &handler{opts: opts}
}

func (h *handler) Enabled(ctx context.Context, l slog.Level) bool {
	if h.opts.Next != nil && h.opts.Next.Enabled(ctx, l) {
		return true
	}
	return l >= h.opts.Level.Level()
}

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	if h.opts.Next != nil {
		if err := h.opts.Next.Handle(ctx, r); err != nil {
			return err
		}
	}
	if r.Level < h.opts.Level.Level() {
		return nil
	}
	attrs := map[string]any{}
	var errAttr error
	add := func(a slog.Attr) bool {
		key := a.Key
		for i := len(h.groups) - 1; i >= 0; i-- {
			key = h.groups[i] + "." + key
		}
		v := a.Value.Resolve().Any()
		if e, ok := v.(error); ok && errAttr == nil {
			errAttr = e
		}
		attrs[key] = v
		return true
	}
	for _, a := range h.attrs {
		add(a)
	}
	r.Attrs(add)
	hub := loglize.GetHubFromContext(ctx)
	if hub == nil {
		hub = loglize.CurrentHub()
	}
	attrs["logger.name"] = "slog"
	logger := loglize.LoggerFor(loglize.SetHubOnContext(ctx, hub))
	switch {
	case r.Level >= slog.LevelError:
		logger.Errorw(r.Message, attrs)
	case r.Level >= slog.LevelWarn:
		logger.Warnw(r.Message, attrs)
	case r.Level >= slog.LevelInfo:
		logger.Infow(r.Message, attrs)
	default:
		logger.Debugw(r.Message, attrs)
	}
	if r.Level >= h.opts.EventLevel.Level() {
		e := &loglize.Event{Level: level(r.Level), Logger: "slog", Extra: attrs}
		if errAttr != nil {
			hub.WithScope(func(s *loglize.Scope) {
				for k, v := range attrs {
					s.SetExtra(k, v)
				}
				s.SetLevel(level(r.Level))
				hub.CaptureException(errAttr)
			})
			return nil
		}
		e.MessageText = r.Message
		hub.CaptureEvent(e)
		return nil
	}
	data := map[string]any{}
	for k, v := range attrs {
		data[k] = v
	}
	hub.AddBreadcrumb(loglize.Breadcrumb{Type: "log", Category: "slog", Level: level(r.Level), Message: r.Message, Data: data})
	return nil
}

func level(l slog.Level) loglize.Level {
	switch {
	case l >= slog.LevelError:
		return loglize.LevelError
	case l >= slog.LevelWarn:
		return loglize.LevelWarning
	case l >= slog.LevelInfo:
		return loglize.LevelInfo
	default:
		return loglize.LevelDebug
	}
}

func (h *handler) WithAttrs(as []slog.Attr) slog.Handler {
	c := *h
	c.attrs = append(append([]slog.Attr(nil), h.attrs...), as...)
	if h.opts.Next != nil {
		c.opts.Next = h.opts.Next.WithAttrs(as)
	}
	return &c
}

func (h *handler) WithGroup(name string) slog.Handler {
	c := *h
	c.groups = append(append([]string(nil), h.groups...), name)
	if h.opts.Next != nil {
		c.opts.Next = h.opts.Next.WithGroup(name)
	}
	return &c
}
