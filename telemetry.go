package loglize

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// LogItem is one structured log line (PROTOCOL.md section 7).
type LogItem struct {
	Timestamp  float64                   `json:"timestamp"`
	TraceID    string                    `json:"trace_id,omitempty"`
	SpanID     string                    `json:"span_id,omitempty"`
	Level      string                    `json:"level"`
	Body       string                    `json:"body"`
	Attributes map[string]map[string]any `json:"attributes,omitempty"`
}

type metricItem struct {
	Timestamp  float64                   `json:"timestamp"`
	TraceID    string                    `json:"trace_id,omitempty"`
	SpanID     string                    `json:"span_id,omitempty"`
	Name       string                    `json:"name"`
	Type       string                    `json:"type"`
	Value      float64                   `json:"value"`
	Unit       string                    `json:"unit"`
	Attributes map[string]map[string]any `json:"attributes,omitempty"`
}

type buffers struct {
	c        *Client
	mu       sync.Mutex
	logs     []*LogItem
	metrics  []*metricItem
	sessions map[string]int
	started  time.Time
	stopCh   chan struct{}
	once     sync.Once
}

func newBuffers(c *Client) *buffers {
	b := &buffers{c: c, sessions: map[string]int{}, stopCh: make(chan struct{})}
	go func() {
		t := time.NewTicker(c.options.FlushInterval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				b.flush()
			case <-b.stopCh:
				return
			}
		}
	}()
	return b
}

func (b *buffers) stop() { b.once.Do(func() { close(b.stopCh) }) }

func (b *buffers) flush() {
	b.mu.Lock()
	logs, metrics, sessions, started := b.logs, b.metrics, b.sessions, b.started
	b.logs, b.metrics, b.sessions, b.started = nil, nil, map[string]int{}, time.Time{}
	b.mu.Unlock()
	if len(logs) > 0 {
		b.c.send(newEnvelope("", nil, &envelopeItem{Type: "log", Headers: map[string]any{"item_count": len(logs), "content_type": "application/json"}, Payload: map[string]any{"items": logs}}))
	}
	if len(metrics) > 0 {
		b.c.send(newEnvelope("", nil, &envelopeItem{Type: "trace_metric", Headers: map[string]any{"item_count": len(metrics), "content_type": "application/json"}, Payload: map[string]any{"items": metrics}}))
	}
	if len(sessions) > 0 && b.c.options.Release != "" {
		agg := map[string]any{"started": started.UTC().Truncate(time.Minute).Format(time.RFC3339)}
		for k, v := range sessions {
			agg[k] = v
		}
		b.c.send(newEnvelope("", nil, &envelopeItem{Type: "sessions", Payload: map[string]any{
			"aggregates": []any{agg}, "attrs": map[string]string{"release": b.c.options.Release, "environment": b.c.options.Environment}}}))
	}
	if r := b.c.clientReport(); r != nil {
		b.c.send(newEnvelope("", nil, r))
	}
}

func typedAttributes(attrs map[string]any) map[string]map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]map[string]any, len(attrs))
	for k, v := range attrs {
		switch x := v.(type) {
		case bool:
			out[k] = map[string]any{"value": x, "type": "boolean"}
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			out[k] = map[string]any{"value": x, "type": "integer"}
		case float32, float64:
			out[k] = map[string]any{"value": x, "type": "double"}
		case string:
			out[k] = map[string]any{"value": x, "type": "string"}
		default:
			out[k] = map[string]any{"value": fmt.Sprint(x), "type": "string"}
		}
	}
	return out
}

func (c *Client) baseAttributes() map[string]any {
	a := map[string]any{"loglize.sdk.name": SDKName, "loglize.sdk.version": Version}
	if c.options.Release != "" {
		a["loglize.release"] = c.options.Release
	}
	if c.options.Environment != "" {
		a["loglize.environment"] = c.options.Environment
	}
	if c.options.ServerName != "" {
		a["server.address"] = c.options.ServerName
	}
	return a
}

func traceOf(ctx context.Context, hub *Hub) (traceID, spanID string) {
	if s := SpanFromContext(ctx); s != nil {
		return s.TraceID, s.SpanID
	}
	if s := hub.Scope().Span(); s != nil {
		return s.TraceID, s.SpanID
	}
	if p := hub.Scope().propagationContext(); p != nil {
		return p.traceID, ""
	}
	return "", ""
}

func (c *Client) captureLog(ctx context.Context, level, body string, attrs map[string]any) {
	if !c.enabled() || !c.options.EnableLogs {
		return
	}
	all := c.baseAttributes()
	for k, v := range attrs {
		all[k] = v
	}
	item := &LogItem{Timestamp: unixSeconds(time.Now()), Level: level, Body: body, Attributes: typedAttributes(all)}
	item.TraceID, item.SpanID = traceOf(ctx, hubFor(ctx))
	if c.options.BeforeSendLog != nil {
		if item = c.options.BeforeSendLog(item); item == nil {
			c.recordLost("before_send", "log_item", 1)
			return
		}
	}
	c.buffers.mu.Lock()
	c.buffers.logs = append(c.buffers.logs, item)
	full := len(c.buffers.logs) >= 100
	c.buffers.mu.Unlock()
	if full {
		c.buffers.flush()
	}
}

func (c *Client) captureMetric(ctx context.Context, kind, name string, value float64, unit string, attrs map[string]any) {
	if !c.enabled() {
		return
	}
	if unit == "" {
		unit = "none"
	}
	all := map[string]any{}
	if c.options.Release != "" {
		all["loglize.release"] = c.options.Release
	}
	if c.options.Environment != "" {
		all["loglize.environment"] = c.options.Environment
	}
	for k, v := range attrs {
		all[k] = v
	}
	m := &metricItem{Timestamp: unixSeconds(time.Now()), Name: name, Type: kind, Value: value, Unit: unit, Attributes: typedAttributes(all)}
	m.TraceID, m.SpanID = traceOf(ctx, hubFor(ctx))
	c.buffers.mu.Lock()
	c.buffers.metrics = append(c.buffers.metrics, m)
	full := len(c.buffers.metrics) >= 100
	c.buffers.mu.Unlock()
	if full {
		c.buffers.flush()
	}
}

// Logger writes structured logs to Loglize Logs (needs EnableLogs). Get one with loglize.Logger(ctx).
type Logger struct{ ctx context.Context }

// LoggerFor returns a logger bound to ctx (its span and hub).
func LoggerFor(ctx context.Context) Logger {
	if ctx == nil {
		ctx = context.Background()
	}
	return Logger{ctx: ctx}
}

func (l Logger) log(level, format string, args []any, attrs map[string]any) {
	c := hubFor(l.ctx).Client()
	if c == nil {
		return
	}
	body := format
	a := map[string]any{}
	for k, v := range attrs {
		a[k] = v
	}
	if len(args) > 0 {
		body = fmt.Sprintf(format, args...)
		a["loglize.message.template"] = format
		for i, v := range args {
			a[fmt.Sprintf("loglize.message.parameter.%d", i)] = v
		}
	}
	c.captureLog(l.ctx, level, body, a)
}

// With returns attributes to pass to the *w methods.
type Attrs = map[string]any

func (l Logger) Trace(format string, args ...any) { l.log("trace", format, args, nil) }
func (l Logger) Debug(format string, args ...any) { l.log("debug", format, args, nil) }
func (l Logger) Info(format string, args ...any)  { l.log("info", format, args, nil) }
func (l Logger) Warn(format string, args ...any)  { l.log("warn", format, args, nil) }
func (l Logger) Error(format string, args ...any) { l.log("error", format, args, nil) }
func (l Logger) Fatal(format string, args ...any) { l.log("fatal", format, args, nil) }

// Infow and friends take attributes: logger.Infow("order paid", loglize.Attrs{"order.id": 42}).
func (l Logger) Debugw(msg string, attrs Attrs) { l.log("debug", msg, nil, attrs) }
func (l Logger) Infow(msg string, attrs Attrs)  { l.log("info", msg, nil, attrs) }
func (l Logger) Warnw(msg string, attrs Attrs)  { l.log("warn", msg, nil, attrs) }
func (l Logger) Errorw(msg string, attrs Attrs) { l.log("error", msg, nil, attrs) }

// MetricOption configures a metric point.
type MetricOption func(*metricOpts)

type metricOpts struct {
	unit  string
	attrs map[string]any
}

// WithUnit sets the unit ("millisecond", "byte", ...).
func WithUnit(u string) MetricOption { return func(o *metricOpts) { o.unit = u } }

// WithMetricAttributes adds attributes to the point.
func WithMetricAttributes(a map[string]any) MetricOption { return func(o *metricOpts) { o.attrs = a } }

func metric(ctx context.Context, kind, name string, v float64, opts []MetricOption) {
	if ctx == nil {
		ctx = context.Background()
	}
	c := hubFor(ctx).Client()
	if c == nil {
		return
	}
	var o metricOpts
	for _, f := range opts {
		f(&o)
	}
	c.captureMetric(ctx, kind, name, v, o.unit, o.attrs)
}

// Count adds to a counter.
func Count(ctx context.Context, name string, v float64, opts ...MetricOption) {
	metric(ctx, "counter", name, v, opts)
}

// Gauge records the current value of something.
func Gauge(ctx context.Context, name string, v float64, opts ...MetricOption) {
	metric(ctx, "gauge", name, v, opts)
}

// Distribution records one measurement (latency, size); the panel shows percentiles.
func Distribution(ctx context.Context, name string, v float64, opts ...MetricOption) {
	metric(ctx, "distribution", name, v, opts)
}

// sessions (server mode: request counts per minute) -----------------------------------------------------------

type requestSession struct {
	mu      sync.Mutex
	crashed bool
	errored bool
	done    bool
}

func (s *Scope) startSession() { s.mu.Lock(); s.session = &requestSession{}; s.mu.Unlock() }

func (s *Scope) markSession(e *Event) {
	s.mu.RLock()
	rs := s.session
	s.mu.RUnlock()
	if rs == nil {
		return
	}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for _, ex := range e.Exception {
		if ex.Mechanism != nil && ex.Mechanism.Handled != nil && !*ex.Mechanism.Handled {
			rs.crashed = true
		}
	}
	if e.Level == LevelError || e.Level == LevelFatal {
		rs.errored = true
	}
}

func (c *Client) endSession(s *Scope, serverError bool) {
	if !c.enabled() {
		return
	}
	s.mu.RLock()
	rs := s.session
	s.mu.RUnlock()
	if rs == nil {
		return
	}
	rs.mu.Lock()
	if rs.done {
		rs.mu.Unlock()
		return
	}
	rs.done = true
	status := "exited"
	if rs.crashed {
		status = "crashed"
	} else if rs.errored || serverError {
		status = "errored"
	}
	rs.mu.Unlock()
	c.buffers.mu.Lock()
	if c.buffers.started.IsZero() {
		c.buffers.started = time.Now()
	}
	c.buffers.sessions[status]++
	c.buffers.mu.Unlock()
}

// check-ins and feedback ----------------------------------------------------------------------------------------

// CheckInStatus is in_progress, ok or error.
type CheckInStatus string

const (
	CheckInInProgress CheckInStatus = "in_progress"
	CheckInOK         CheckInStatus = "ok"
	CheckInError      CheckInStatus = "error"
)

// MonitorConfig creates or updates the monitor with its schedule.
type MonitorConfig struct {
	Schedule      MonitorSchedule `json:"schedule"`
	CheckInMargin int             `json:"checkin_margin,omitempty"` // minutes
	MaxRuntime    int             `json:"max_runtime,omitempty"`    // minutes
	Timezone      string          `json:"timezone,omitempty"`
}

// MonitorSchedule is a crontab ("0 3 * * *") or an interval.
type MonitorSchedule struct {
	Type  string `json:"type"`
	Value any    `json:"value"`
	Unit  string `json:"unit,omitempty"`
}

// CrontabSchedule returns a crontab schedule.
func CrontabSchedule(expr string) MonitorSchedule {
	return MonitorSchedule{Type: "crontab", Value: expr}
}

// IntervalSchedule returns an every-N-units schedule (unit: minute, hour, day, week, month, year).
func IntervalSchedule(n int, unit string) MonitorSchedule {
	return MonitorSchedule{Type: "interval", Value: n, Unit: unit}
}

// CheckIn is one report from a scheduled job.
type CheckIn struct {
	ID          string        `json:"check_in_id"`
	MonitorSlug string        `json:"monitor_slug"`
	Status      CheckInStatus `json:"status"`
	Duration    float64       `json:"duration,omitempty"` // seconds
}

func (c *Client) captureCheckIn(ci *CheckIn, cfg *MonitorConfig) string {
	if !c.enabled() {
		return ""
	}
	if ci.ID == "" {
		ci.ID = newID(16)
	}
	body := map[string]any{"check_in_id": ci.ID, "monitor_slug": ci.MonitorSlug, "status": ci.Status}
	if ci.Duration > 0 {
		body["duration"] = ci.Duration
	}
	if c.options.Environment != "" {
		body["environment"] = c.options.Environment
	}
	if c.options.Release != "" {
		body["release"] = c.options.Release
	}
	if cfg != nil {
		body["monitor_config"] = cfg
	}
	c.send(newEnvelope("", nil, &envelopeItem{Type: "check_in", Payload: body}))
	return ci.ID
}

func (c *Client) captureFeedback(fb map[string]any, scope *Scope) *EventID {
	if !c.enabled() {
		return nil
	}
	e := &Event{Type: "feedback", Level: LevelInfo, Contexts: map[string]map[string]any{"feedback": fb}}
	if e = c.prepare(e, scope); e == nil {
		return nil
	}
	c.send(envelopeFor(e, "feedback", nil))
	id := e.EventID
	return &id
}

// StartRequestSession marks the scope as one request for release health (crash-free rate). Framework
// integrations call it; applications do not need to.
func StartRequestSession(s *Scope) { s.startSession() }

// EndRequestSession counts the scope's request as exited, errored or crashed.
func EndRequestSession(h *Hub, serverError bool) {
	if c := h.Client(); c != nil {
		c.endSession(h.Scope(), serverError)
	}
}
