package loglize

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ClientOptions configure the SDK. Zero values mean the defaults below.
type ClientOptions struct {
	Dsn         string // or LOGLIZE_DSN
	Release     string // or LOGLIZE_RELEASE, else the module version / VCS revision
	Environment string // or LOGLIZE_ENVIRONMENT, else "production"
	Dist        string
	ServerName  string

	SampleRate       float64 // share of errors sent; 0 = 1.0
	TracesSampleRate float64 // share of traces sent; 0 = off unless TracesSampler or EnableTracing
	TracesSampler    func(SamplingContext) float64
	EnableTracing    bool

	BeforeSend            func(*Event, *EventHint) *Event
	BeforeSendTransaction func(*Event, *EventHint) *Event
	BeforeBreadcrumb      func(*Breadcrumb) *Breadcrumb
	BeforeSendLog         func(*LogItem) *LogItem

	MaxBreadcrumbs          int // default 100; negative turns breadcrumbs off
	AttachStacktrace        bool
	SendDefaultPII          bool
	IncludeSourceContext    bool // default true (set DisableSourceContext to turn it off)
	DisableSourceContext    bool
	InAppInclude            []string
	InAppExclude            []string
	IgnoreErrors            []string // substrings of error messages or type names
	EnableLogs              bool
	TracePropagationTargets []string // default: all
	Debug                   bool

	HTTPClient    *http.Client
	Transport     Transport     // replaces the HTTP transport (tests)
	QueueSize     int           // default 30
	FlushInterval time.Duration // logs and metrics; default 5s

	mainModule string
}

// EventHint carries the original error to BeforeSend.
type EventHint struct {
	OriginalException error
	RecoveredValue    any
	Request           *http.Request
}

// Client builds and sends events. Most programs use Init and the package-level functions instead.
type Client struct {
	options   ClientOptions
	dsn       *Dsn
	transport Transport
	buffers   *buffers
	dropped   map[[2]string]int
	droppedMu sync.Mutex
}

// NewClient validates options and returns a client. Without a DSN the client is disabled.
func NewClient(opts ClientOptions) (*Client, error) {
	if opts.Dsn == "" {
		opts.Dsn = os.Getenv("LOGLIZE_DSN")
	}
	if opts.Release == "" {
		opts.Release = os.Getenv("LOGLIZE_RELEASE")
	}
	if opts.Environment == "" {
		opts.Environment = os.Getenv("LOGLIZE_ENVIRONMENT")
	}
	if opts.Environment == "" {
		opts.Environment = "production"
	}
	if opts.ServerName == "" {
		opts.ServerName, _ = os.Hostname()
	}
	if opts.SampleRate == 0 {
		opts.SampleRate = 1
	}
	if opts.MaxBreadcrumbs == 0 {
		opts.MaxBreadcrumbs = 100
	}
	if opts.QueueSize == 0 {
		opts.QueueSize = 30
	}
	if opts.FlushInterval == 0 {
		opts.FlushInterval = 5 * time.Second
	}
	opts.IncludeSourceContext = !opts.DisableSourceContext
	if v := os.Getenv("LOGLIZE_TRACES_SAMPLE_RATE"); v != "" && opts.TracesSampleRate == 0 {
		opts.TracesSampleRate, _ = strconv.ParseFloat(v, 64)
	}
	if opts.Debug || os.Getenv("LOGLIZE_DEBUG") == "1" {
		debugLog = true
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		opts.mainModule = bi.Main.Path
		if opts.Release == "" {
			opts.Release = releaseFromBuild(bi)
		}
	}
	c := &Client{options: opts, dropped: map[[2]string]int{}}
	if opts.Dsn == "" {
		debugf("no DSN: the SDK is disabled")
		return c, nil
	}
	d, err := ParseDsn(opts.Dsn)
	if err != nil {
		return nil, err
	}
	c.dsn = d
	if opts.Transport != nil {
		c.transport = opts.Transport
	} else {
		c.transport = newHTTPTransport(d, opts.HTTPClient, opts.QueueSize, c.recordLost)
	}
	c.buffers = newBuffers(c)
	return c, nil
}

func releaseFromBuild(bi *debug.BuildInfo) string {
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			return s.Value
		}
	}
	if v := bi.Main.Version; v != "" && v != "(devel)" {
		return bi.Main.Path + "@" + v
	}
	return ""
}

// Options returns the client's options.
func (c *Client) Options() ClientOptions { return c.options }

func (c *Client) enabled() bool { return c != nil && c.transport != nil }

func (c *Client) tracingEnabled() bool {
	return c.options.TracesSampleRate > 0 || c.options.TracesSampler != nil || c.options.EnableTracing
}

func (c *Client) recordLost(reason, category string, n int) {
	if category == "internal" {
		return
	}
	c.droppedMu.Lock()
	c.dropped[[2]string{reason, category}] += n
	c.droppedMu.Unlock()
}

func (c *Client) captureException(err error, scope *Scope, mech Mechanism, skip int) *EventID {
	e := &Event{Level: LevelError}
	e.Exception = exceptionsFromError(err, mech, true, skip+1, &c.options)
	if mech.Handled != nil && !*mech.Handled && mech.Type == "panic" {
		e.Level = LevelFatal
	}
	return c.captureEventHint(e, &EventHint{OriginalException: err}, scope)
}

// CaptureEvent sends an event with the scope's data.
func (c *Client) CaptureEvent(e *Event, scope *Scope) *EventID {
	return c.captureEventHint(e, &EventHint{}, scope)
}

func (c *Client) ignored(e *Event, hint *EventHint) bool {
	if len(c.options.IgnoreErrors) == 0 {
		return false
	}
	texts := []string{e.MessageText}
	for _, ex := range e.Exception {
		texts = append(texts, ex.Type, ex.Value)
	}
	for _, rule := range c.options.IgnoreErrors {
		for _, t := range texts {
			if rule != "" && strings.Contains(t, rule) {
				return true
			}
		}
	}
	return false
}

func (c *Client) captureEventHint(e *Event, hint *EventHint, scope *Scope) *EventID {
	if !c.enabled() || c.ignored(e, hint) {
		return nil
	}
	if c.options.SampleRate < 1 && rand.Float64() >= c.options.SampleRate {
		c.recordLost("sample_rate", "error", 1)
		return nil
	}
	if e.MessageText != "" && len(e.Exception) == 0 && c.options.AttachStacktrace {
		if st := newStacktrace(3, &c.options); st != nil {
			e.Threads = map[string]any{"values": []any{map[string]any{"current": true, "stacktrace": st}}}
		}
	}
	if e = c.prepare(e, scope); e == nil {
		c.recordLost("event_processor", "error", 1)
		return nil
	}
	if c.options.BeforeSend != nil {
		if e = c.options.BeforeSend(e, hint); e == nil {
			c.recordLost("before_send", "error", 1)
			return nil
		}
	}
	var trace map[string]string
	if scope != nil {
		if sp := scope.Span(); sp != nil {
			trace = sp.root.dsc
		} else if p := scope.propagationContext(); p != nil {
			trace = p.dsc
			if trace == nil {
				trace = c.dsc(p.traceID, nil, 0, "")
			}
		}
	}
	c.send(envelopeFor(e, "event", trace))
	if scope != nil {
		scope.markSession(e)
	}
	id := e.EventID
	return &id
}

func ensure(m map[string]map[string]any) map[string]map[string]any {
	if m == nil {
		return map[string]map[string]any{}
	}
	return m
}

func (c *Client) prepare(e *Event, scope *Scope) *Event {
	if e.EventID == "" {
		e.EventID = newEventID()
	}
	if e.Timestamp == 0 {
		e.Timestamp = unixSeconds(time.Now())
	}
	e.Platform = "go"
	if e.Release == "" {
		e.Release = c.options.Release
	}
	if e.Environment == "" {
		e.Environment = c.options.Environment
	}
	if e.Dist == "" {
		e.Dist = c.options.Dist
	}
	if e.ServerName == "" {
		e.ServerName = c.options.ServerName
	}
	e.Contexts = ensure(e.Contexts)
	if _, ok := e.Contexts["runtime"]; !ok {
		e.Contexts["runtime"] = map[string]any{"name": "go", "version": runtime.Version()}
	}
	if _, ok := e.Contexts["os"]; !ok {
		e.Contexts["os"] = map[string]any{"name": runtime.GOOS}
	}
	if _, ok := e.Contexts["device"]; !ok {
		e.Contexts["device"] = map[string]any{"arch": runtime.GOARCH, "num_cpu": runtime.NumCPU()}
	}
	if scope != nil {
		if e.Type == "" {
			if _, ok := e.Contexts["trace"]; !ok {
				if sp := scope.Span(); sp != nil {
					e.Contexts["trace"] = sp.traceContext(false)
					if e.Transaction == "" {
						e.Transaction = sp.root.Name
					}
				} else if p := scope.propagationContext(); p != nil {
					e.Contexts["trace"] = map[string]any{"trace_id": p.traceID, "span_id": p.spanID}
				}
			}
		}
		if e = scope.apply(e, c.options.MaxBreadcrumbs); e == nil {
			return nil
		}
	}
	e.Sdk = &SdkInfo{Name: SDKName, Version: Version}
	if !c.options.SendDefaultPII {
		stripPII(e)
	}
	return e
}

var sensitiveHeaders = map[string]bool{"authorization": true, "cookie": true, "set-cookie": true, "x-api-key": true,
	"x-loglize-auth": true, "proxy-authorization": true, "x-forwarded-for": true, "x-real-ip": true}

func stripPII(e *Event) {
	if e.Request != nil {
		for k := range e.Request.Headers {
			if sensitiveHeaders[strings.ToLower(k)] {
				delete(e.Request.Headers, k)
			}
		}
		e.Request.Cookies = ""
		delete(e.Request.Env, "REMOTE_ADDR")
	}
	if e.User != nil && e.User.IPAddress == "{{auto}}" {
		e.User.IPAddress = ""
	}
}

func (c *Client) dsc(traceID string, sampled *bool, rate float64, transaction string) map[string]string {
	d := map[string]string{"trace_id": traceID}
	if c.dsn != nil {
		d["public_key"] = c.dsn.PublicKey
	}
	if c.options.Release != "" {
		d["release"] = c.options.Release
	}
	if c.options.Environment != "" {
		d["environment"] = c.options.Environment
	}
	if sampled != nil {
		d["sampled"] = strconv.FormatBool(*sampled)
		if rate > 0 || !*sampled {
			d["sample_rate"] = strconv.FormatFloat(rate, 'f', -1, 64)
		}
	}
	if transaction != "" {
		d["transaction"] = transaction
	}
	return d
}

func (c *Client) captureTransaction(root *Span) {
	if !c.enabled() {
		return
	}
	spans := root.collected()
	e := &Event{
		Type:            "transaction",
		Transaction:     root.Name,
		TransactionInfo: map[string]string{"source": string(root.Source)},
		StartTimestamp:  unixSeconds(root.StartTime),
		Timestamp:       unixSeconds(root.EndTime),
		Contexts:        map[string]map[string]any{"trace": root.traceContext(true)},
		Spans:           spans,
	}
	if len(root.Tags) > 0 {
		e.Tags = map[string]string{}
		for k, v := range root.Tags {
			e.Tags[k] = v
		}
	}
	if len(root.measurements) > 0 {
		e.Measurements = root.measurements
	}
	if e = c.prepare(e, root.scope); e == nil {
		c.recordLost("event_processor", "transaction", 1)
		return
	}
	if c.options.BeforeSendTransaction != nil {
		if e = c.options.BeforeSendTransaction(e, &EventHint{}); e == nil {
			c.recordLost("before_send", "transaction", 1)
			c.recordLost("before_send", "span", len(spans)+1)
			return
		}
	}
	c.send(envelopeFor(e, "transaction", root.dsc))
}

func (c *Client) send(env *envelope) {
	if !c.enabled() {
		return
	}
	c.transport.Send(env)
}

// Flush sends buffered logs and metrics and waits for queued envelopes.
func (c *Client) Flush(timeout time.Duration) bool {
	if !c.enabled() {
		return true
	}
	c.buffers.flush()
	return c.transport.Flush(timeout)
}

// Close flushes and stops background work.
func (c *Client) Close(timeout time.Duration) bool {
	if !c.enabled() {
		return true
	}
	ok := c.Flush(timeout)
	c.buffers.stop()
	c.transport.Close()
	return ok
}

func (c *Client) clientReport() *envelopeItem {
	c.droppedMu.Lock()
	defer c.droppedMu.Unlock()
	if len(c.dropped) == 0 {
		return nil
	}
	var list []map[string]any
	for k, n := range c.dropped {
		list = append(list, map[string]any{"reason": k[0], "category": k[1], "quantity": n})
	}
	c.dropped = map[[2]string]int{}
	return &envelopeItem{Type: "client_report", Payload: map[string]any{"timestamp": unixSeconds(time.Now()), "discarded_events": list}}
}

var debugLog bool

func debugf(format string, args ...any) {
	if debugLog {
		fmt.Fprintf(os.Stderr, "[loglize] "+format+"\n", args...)
	}
}

func sprint(v any) string { return fmt.Sprint(v) }

func jsonMarshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}
