// Package loglizehttp connects net/http to Loglize: a middleware that gives each request its own hub, continues the
// caller's trace, records a transaction and reports panics; and a RoundTripper for outgoing requests.
package loglizehttp

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"regexp"
	"strings"

	"github.com/qoolize-tech/loglize-go"
)

// Options configure the middleware.
type Options struct {
	// Repanic re-raises a recovered panic after reporting it (set it when another middleware handles panics).
	// Otherwise the middleware answers 500.
	Repanic bool
	// IgnorePaths are not traced (health checks). Default: /health, /healthz, /ready, /readyz, /livez, /metrics.
	IgnorePaths []string
}

var defaultIgnore = []string{"/health", "/healthz", "/ready", "/readyz", "/livez", "/ping", "/metrics", "/favicon.ico"}

// Handler wraps h.
func Handler(h http.Handler, opts ...Options) http.Handler {
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.IgnorePaths == nil {
		o.IgnorePaths = defaultIgnore
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub := loglize.CurrentHub().Clone()
		client := hub.Client()
		if client == nil {
			h.ServeHTTP(w, r)
			return
		}
		scope := hub.Scope()
		scope.SetRequest(requestData(r, client.Options().SendDefaultPII))
		scope.SetPropagation(r.Header.Get("traceparent"), r.Header.Get("baggage"))
		startSession(scope)
		ctx := loglize.SetHubOnContext(r.Context(), hub)

		var span *loglize.Span
		if !ignored(r.URL.Path, o.IgnorePaths) {
			name := r.Method + " " + r.URL.Path
			if r.Pattern != "" { // Go 1.22+ ServeMux route
				name = routeName(r.Method, r.Pattern)
			}
			span = loglize.StartSpan(ctx, "http.server",
				loglize.WithName(name),
				loglize.WithTransactionSource(loglize.SourceURL),
				loglize.ContinueFromHeaders(r.Header.Get("traceparent"), r.Header.Get("baggage")),
				loglize.WithAttributes(map[string]any{"http.request.method": r.Method, "url.path": r.URL.Path,
					"loglize.origin": "net/http"}))
			ctx = span.Context()
		}
		scope.SetTransaction(r.Method + " " + r.URL.Path)
		rw := &statusWriter{ResponseWriter: w}
		r = r.WithContext(ctx)

		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				hub.Recover(rec)
				if span != nil {
					span.SetStatus(loglize.SpanStatusInternalError)
				}
				if o.Repanic {
					finish(hub, span, r, 500)
					panic(rec)
				}
				if !rw.wrote {
					rw.WriteHeader(http.StatusInternalServerError)
				}
			}
			finish(hub, span, r, rw.status())
		}()
		h.ServeHTTP(rw, r)
	})
}

func finish(hub *loglize.Hub, span *loglize.Span, r *http.Request, status int) {
	if span != nil {
		if r.Pattern != "" {
			name := routeName(r.Method, r.Pattern)
			span.SetName(name, loglize.SourceRoute)
			span.SetData("http.route", strings.TrimPrefix(name, r.Method+" "))
		}
		if span.Status == "" || span.Status == loglize.SpanStatusOK {
			span.SetHTTPStatus(status)
		} else {
			span.SetData("http.response.status_code", status)
		}
		span.Finish()
	}
	endSession(hub, status >= 500)
}

var methodPrefix = regexp.MustCompile(`^[A-Z]+\s+`)

func routeName(method, pattern string) string {
	p := methodPrefix.ReplaceAllString(pattern, "")
	if i := strings.Index(p, "/"); i > 0 { // host-specific pattern "example.com/x"
		p = p[i:]
	}
	return method + " " + p
}

func ignored(path string, list []string) bool {
	for _, p := range list {
		if path == p {
			return true
		}
	}
	return false
}

func requestData(r *http.Request, pii bool) *loglize.Request {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	headers := map[string]string{}
	for k, v := range r.Header {
		headers[k] = strings.Join(v, ", ")
	}
	req := &loglize.Request{Method: r.Method, URL: scheme + "://" + r.Host + r.URL.Path, QueryString: r.URL.RawQuery,
		Headers: headers}
	if pii {
		req.Cookies = r.Header.Get("Cookie")
		if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
			req.Env = map[string]string{"REMOTE_ADDR": host}
		}
	}
	return req
}

type statusWriter struct {
	http.ResponseWriter
	code  int
	wrote bool
}

func (w *statusWriter) WriteHeader(code int) {
	if !w.wrote {
		w.code, w.wrote = code, true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if !w.wrote {
		w.code, w.wrote = http.StatusOK, true
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) status() int {
	if w.code == 0 {
		return http.StatusOK
	}
	return w.code
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := w.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, errors.New("loglizehttp: response writer does not support hijacking")
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Transport wraps an http.RoundTripper (nil = http.DefaultTransport): each outgoing request gets a span when the
// request's context has one, a breadcrumb, and the traceparent / baggage headers.
func Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return roundTripper{base: base}
}

type roundTripper struct{ base http.RoundTripper }

func (t roundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Header.Get("X-Loglize-Sdk-Request") != "" {
		return t.base.RoundTrip(r)
	}
	ctx := r.Context()
	hub := loglize.GetHubFromContext(ctx)
	if hub == nil {
		hub = loglize.CurrentHub()
	}
	if hub.Client() == nil {
		return t.base.RoundTrip(r)
	}
	url := r.URL.Scheme + "://" + r.URL.Host + r.URL.Path
	var span *loglize.Span
	if loglize.SpanFromContext(ctx) != nil {
		span = loglize.StartSpan(ctx, "http.client", loglize.WithName(r.Method+" "+url),
			loglize.WithAttributes(map[string]any{"http.request.method": r.Method, "url.full": url,
				"server.address": r.URL.Hostname()}))
		ctx = span.Context()
	}
	if propagate(hub, url) {
		r = r.Clone(ctx)
		for k, v := range loglize.TraceHeaders(ctx) {
			if r.Header.Get(k) == "" {
				r.Header.Set(k, v)
			}
		}
	}
	resp, err := t.base.RoundTrip(r)
	data := map[string]any{"method": r.Method, "url": url}
	level := loglize.LevelInfo
	if err != nil {
		if span != nil {
			span.SetStatus(loglize.SpanStatusInternalError)
		}
		level = loglize.LevelError
	} else {
		data["status_code"] = resp.StatusCode
		if span != nil {
			span.SetHTTPStatus(resp.StatusCode)
		}
		if resp.StatusCode >= 400 {
			level = loglize.LevelWarning
		}
	}
	if span != nil {
		span.Finish()
	}
	hub.AddBreadcrumb(loglize.Breadcrumb{Type: "http", Category: "http", Level: level, Data: data})
	return resp, err
}

func propagate(hub *loglize.Hub, url string) bool {
	targets := hub.Client().Options().TracePropagationTargets
	if len(targets) == 0 {
		return true
	}
	for _, t := range targets {
		if strings.Contains(url, t) {
			return true
		}
		if re, err := regexp.Compile(t); err == nil && re.MatchString(url) {
			return true
		}
	}
	return false
}
