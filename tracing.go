package loglize

import (
	"context"
	"math/rand"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SpanStatus values follow OpenTelemetry/gRPC status names.
const (
	SpanStatusOK                = "ok"
	SpanStatusInternalError     = "internal_error"
	SpanStatusNotFound          = "not_found"
	SpanStatusUnauthenticated   = "unauthenticated"
	SpanStatusPermissionDenied  = "permission_denied"
	SpanStatusInvalidArgument   = "invalid_argument"
	SpanStatusUnavailable       = "unavailable"
	SpanStatusDeadlineExceeded  = "deadline_exceeded"
	SpanStatusResourceExhausted = "resource_exhausted"
)

// TransactionSource says how the transaction name was chosen.
type TransactionSource string

const (
	SourceCustom    TransactionSource = "custom"
	SourceURL       TransactionSource = "url"
	SourceRoute     TransactionSource = "route"
	SourceTask      TransactionSource = "task"
	SourceComponent TransactionSource = "component"
)

// SamplingContext is what TracesSampler decides on.
type SamplingContext struct {
	Name          string
	Op            string
	ParentSampled *bool
	Attributes    map[string]any
}

const maxSpans = 1000

// Span is one timed operation. The first span of a trace in this process (the root) is sent as a transaction
// with its children when it finishes.
type Span struct {
	Name         string
	Op           string
	TraceID      string
	SpanID       string
	ParentSpanID string
	Status       string
	Data         map[string]any
	Tags         map[string]string
	StartTime    time.Time
	EndTime      time.Time
	Source       TransactionSource
	Sampled      bool

	root          *Span
	mu            sync.Mutex
	children      []*Span
	dsc           map[string]string
	client        *Client
	scope         *Scope
	prevSpan      *Span
	measurements  map[string]map[string]any
	ctx           context.Context
	finished      bool
	parentSampled *bool
	continued     bool
}

// SpanOption configures StartSpan.
type SpanOption func(*Span)

// WithName names the span (shown as its description; the transaction name for a root span).
func WithName(name string) SpanOption { return func(s *Span) { s.Name = name } }

// WithDescription is WithName.
func WithDescription(d string) SpanOption { return WithName(d) }

// WithTransactionSource sets how the name was chosen.
func WithTransactionSource(src TransactionSource) SpanOption { return func(s *Span) { s.Source = src } }

// WithAttributes adds data to the span.
func WithAttributes(attrs map[string]any) SpanOption {
	return func(s *Span) {
		for k, v := range attrs {
			s.Data[k] = v
		}
	}
}

// ContinueFromHeaders continues the trace of an incoming request (W3C traceparent and baggage).
func ContinueFromHeaders(traceparent, baggage string) SpanOption {
	return func(s *Span) {
		p := continueTrace(traceparent, baggage)
		s.TraceID, s.ParentSpanID = p.traceID, p.parentSpanID
		s.dsc = p.dsc
		s.root = nil
		s.parentSampled = p.sampled
		s.continued = true
	}
}

type spanKey struct{}

// SpanFromContext returns the active span, or nil.
func SpanFromContext(ctx context.Context) *Span {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(spanKey{}).(*Span)
	return s
}

// StartSpan starts a child of the context's span, or a new transaction when there is none.
// Finish it with span.Finish(); pass span.Context() down so children and events attach to it.
func StartSpan(ctx context.Context, op string, opts ...SpanOption) *Span {
	if ctx == nil {
		ctx = context.Background()
	}
	parent := SpanFromContext(ctx)
	s := &Span{Op: op, Data: map[string]any{}, Tags: map[string]string{}, StartTime: time.Now(),
		SpanID: newID(8), Source: SourceCustom}
	if parent != nil {
		s.TraceID, s.ParentSpanID, s.Sampled, s.root = parent.TraceID, parent.SpanID, parent.Sampled, parent.root
		s.client = parent.client
	}
	for _, o := range opts {
		o(s)
	}
	hub := hubFor(ctx)
	if s.root == nil {
		s.root = s
		s.client = hub.Client()
		s.scope = hub.Scope()
		if s.TraceID == "" {
			if p := s.scope.propagationContext(); p != nil && !s.continued {
				s.TraceID, s.ParentSpanID, s.dsc, s.parentSampled = p.traceID, p.parentSpanID, p.dsc, p.sampled
			} else {
				s.TraceID = newID(16)
			}
		}
		s.sample()
		s.prevSpan = s.scope.Span()
		s.scope.setSpan(s)
	}
	s.ctx = context.WithValue(ctx, spanKey{}, s)
	return s
}

// StartTransaction starts a new root span named name, even inside another span's context.
func StartTransaction(ctx context.Context, name string, opts ...SpanOption) *Span {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, spanKey{}, (*Span)(nil))
	return StartSpan(ctx, "", append([]SpanOption{WithName(name)}, opts...)...)
}

func (s *Span) sample() {
	c := s.client
	var rate float64
	switch {
	case c == nil || !c.tracingEnabled():
		s.Sampled = false
	case c.options.TracesSampler != nil:
		rate = c.options.TracesSampler(SamplingContext{Name: s.Name, Op: s.Op, ParentSampled: s.parentSampled, Attributes: s.Data})
		s.Sampled = rand.Float64() < rate
	case s.parentSampled != nil:
		s.Sampled = *s.parentSampled
	default:
		rate = c.options.TracesSampleRate
		if c.options.EnableTracing && rate == 0 {
			rate = 1
		}
		s.Sampled = rand.Float64() < rate
	}
	if rate > 0 {
		s.Data["loglize.sample_rate"] = rate
	}
	if s.dsc == nil && c != nil {
		sampled := s.Sampled
		s.dsc = c.dsc(s.TraceID, &sampled, rate, s.Name)
	}
}

// Context returns a context carrying the span.
func (s *Span) Context() context.Context { return s.ctx }

// SetData sets an attribute.
func (s *Span) SetData(key string, value any) { s.mu.Lock(); s.Data[key] = value; s.mu.Unlock() }

// SetTag sets a tag.
func (s *Span) SetTag(key, value string) { s.mu.Lock(); s.Tags[key] = value; s.mu.Unlock() }

// SetStatus sets the status.
func (s *Span) SetStatus(status string) { s.mu.Lock(); s.Status = status; s.mu.Unlock() }

// SetHTTPStatus records the response status code and the matching span status.
func (s *Span) SetHTTPStatus(code int) {
	s.SetData("http.response.status_code", code)
	s.SetStatus(StatusFromHTTP(code))
}

// SetName renames the span.
func (s *Span) SetName(name string, source TransactionSource) {
	s.mu.Lock()
	s.Name, s.Source = name, source
	s.mu.Unlock()
}

// SetMeasurement records a measurement on the transaction (e.g. "ttfb", 120, "millisecond").
func (s *Span) SetMeasurement(name string, value float64, unit string) {
	r := s.root
	r.mu.Lock()
	if r.measurements == nil {
		r.measurements = map[string]map[string]any{}
	}
	r.measurements[name] = map[string]any{"value": value, "unit": unit}
	r.mu.Unlock()
}

// IsTransaction reports whether the span is a root span.
func (s *Span) IsTransaction() bool { return s.root == s }

// Root returns the transaction the span belongs to.
func (s *Span) Root() *Span { return s.root }

// ToTraceparent is the W3C traceparent header value.
func (s *Span) ToTraceparent() string {
	flag := "00"
	if s.Sampled {
		flag = "01"
	}
	return "00-" + s.TraceID + "-" + s.SpanID + "-" + flag
}

// ToBaggage is the baggage header value carrying the trace's sampling context.
func (s *Span) ToBaggage() string { return dscToBaggage(s.root.dsc) }

// Finish ends the span. Finishing the root sends the transaction.
func (s *Span) Finish() {
	s.mu.Lock()
	if s.finished {
		s.mu.Unlock()
		return
	}
	s.finished = true
	s.EndTime = time.Now()
	if s.Status == "" {
		s.Status = SpanStatusOK
	}
	s.mu.Unlock()
	if s.root == s {
		if s.scope != nil && s.scope.Span() == s {
			s.scope.setSpan(s.prevSpan)
		}
		if s.Sampled && s.client != nil {
			s.client.captureTransaction(s)
		}
		return
	}
	if !s.Sampled {
		return
	}
	r := s.root
	r.mu.Lock()
	if !r.finished && len(r.children) < maxSpans {
		r.children = append(r.children, s)
	}
	r.mu.Unlock()
}

// End is Finish.
func (s *Span) End() { s.Finish() }

func (s *Span) collected() []*Span {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*Span(nil), s.children...)
}

func (s *Span) traceContext(withData bool) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[string]any{"trace_id": s.TraceID, "span_id": s.SpanID}
	if s.ParentSpanID != "" {
		m["parent_span_id"] = s.ParentSpanID
	}
	if s.Op != "" {
		m["op"] = s.Op
	}
	if s.Status != "" && withData {
		m["status"] = s.Status
	}
	if withData && len(s.Data) > 0 {
		d := make(map[string]any, len(s.Data))
		for k, v := range s.Data {
			d[k] = v
		}
		m["data"] = d
	}
	return m
}

// MarshalJSON writes the span as a child span of a transaction.
func (s *Span) MarshalJSON() ([]byte, error) {
	s.mu.Lock()
	m := map[string]any{"trace_id": s.TraceID, "span_id": s.SpanID, "description": s.Name,
		"start_timestamp": unixSeconds(s.StartTime), "timestamp": unixSeconds(s.EndTime)}
	if s.ParentSpanID != "" {
		m["parent_span_id"] = s.ParentSpanID
	}
	if s.Op != "" {
		m["op"] = s.Op
	}
	if s.Status != "" {
		m["status"] = s.Status
	}
	if len(s.Data) > 0 {
		m["data"] = s.Data
	}
	if len(s.Tags) > 0 {
		m["tags"] = s.Tags
	}
	s.mu.Unlock()
	return jsonMarshal(m)
}

// StatusFromHTTP maps an HTTP status code to a span status.
func StatusFromHTTP(code int) string {
	switch {
	case code < 400:
		return SpanStatusOK
	case code == 401:
		return SpanStatusUnauthenticated
	case code == 403:
		return SpanStatusPermissionDenied
	case code == 404:
		return SpanStatusNotFound
	case code == 409:
		return "already_exists"
	case code == 429:
		return SpanStatusResourceExhausted
	case code == 499:
		return "cancelled"
	case code == 501:
		return "unimplemented"
	case code == 503:
		return SpanStatusUnavailable
	case code == 504:
		return SpanStatusDeadlineExceeded
	case code < 500:
		return SpanStatusInvalidArgument
	default:
		return SpanStatusInternalError
	}
}

// propagation -------------------------------------------------------------------------------------------------

type propagationContext struct {
	traceID      string
	spanID       string
	parentSpanID string
	sampled      *bool
	dsc          map[string]string
}

var traceparentRE = regexp.MustCompile(`^\s*([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})\s*$`)

// ParseTraceparent returns the trace id, parent span id and sampled flag of a W3C traceparent value.
func ParseTraceparent(v string) (traceID, spanID string, sampled bool, ok bool) {
	m := traceparentRE.FindStringSubmatch(strings.ToLower(v))
	if m == nil || m[1] == "ff" || m[2] == strings.Repeat("0", 32) || m[3] == strings.Repeat("0", 16) {
		return "", "", false, false
	}
	flags, _ := strconv.ParseUint(m[4], 16, 8)
	return m[2], m[3], flags&1 == 1, true
}

func parseBaggage(v string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(v, ",") {
		k, val, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || !strings.HasPrefix(k, "loglize-") {
			continue
		}
		if i := strings.Index(val, ";"); i >= 0 {
			val = val[:i]
		}
		if u, err := url.QueryUnescape(strings.TrimSpace(val)); err == nil {
			out[strings.TrimPrefix(k, "loglize-")] = u
		}
	}
	return out
}

func dscToBaggage(d map[string]string) string {
	if len(d) == 0 {
		return ""
	}
	keys := []string{"trace_id", "public_key", "release", "environment", "transaction", "sample_rate", "sampled"}
	var parts []string
	for _, k := range keys {
		if v, ok := d[k]; ok && v != "" {
			parts = append(parts, "loglize-"+k+"="+url.QueryEscape(v))
		}
	}
	return strings.Join(parts, ",")
}

// continueTrace applies the rule every Loglize SDK shares: flag 01 means sampled; flag 00 means "not sampled"
// only when baggage carries loglize-sampled=false, otherwise this service decides for itself.
func continueTrace(traceparent, baggage string) *propagationContext {
	tid, parent, flag, ok := ParseTraceparent(traceparent)
	if !ok {
		return &propagationContext{traceID: newID(16), spanID: newID(8)}
	}
	dsc := parseBaggage(baggage)
	p := &propagationContext{traceID: tid, spanID: newID(8), parentSpanID: parent}
	if flag {
		p.sampled = boolPtr(true)
	} else if dsc["sampled"] == "false" {
		p.sampled = boolPtr(false)
	}
	if len(dsc) > 0 {
		p.dsc = dsc
	}
	return p
}

func (s *Scope) propagationContext() *propagationContext {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.propagation
}

// SetPropagation continues an incoming trace on this scope without starting a transaction, so events and
// outgoing requests carry the caller's trace id.
func (s *Scope) SetPropagation(traceparent, baggage string) {
	p := continueTrace(traceparent, baggage)
	s.mu.Lock()
	s.propagation = p
	s.mu.Unlock()
}

// TraceHeaders returns the traceparent and baggage headers to send with an outgoing request.
func TraceHeaders(ctx context.Context) map[string]string {
	out := map[string]string{}
	if s := SpanFromContext(ctx); s != nil {
		out["traceparent"] = s.ToTraceparent()
		if b := s.ToBaggage(); b != "" {
			out["baggage"] = b
		}
		return out
	}
	hub := hubFor(ctx)
	if s := hub.Scope().Span(); s != nil {
		out["traceparent"] = s.ToTraceparent()
		if b := s.ToBaggage(); b != "" {
			out["baggage"] = b
		}
		return out
	}
	if p := hub.Scope().propagationContext(); p != nil {
		flag := "00"
		if p.sampled != nil && *p.sampled {
			flag = "01"
		}
		out["traceparent"] = "00-" + p.traceID + "-" + p.spanID + "-" + flag
		d := p.dsc
		if d == nil && hub.Client() != nil {
			d = hub.Client().dsc(p.traceID, nil, 0, "")
		}
		if b := dscToBaggage(d); b != "" {
			out["baggage"] = b
		}
	}
	return out
}
