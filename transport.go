package loglize

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Transport sends envelopes. The default one queues them and sends from one goroutine.
type Transport interface {
	Send(env *envelope)
	Flush(timeout time.Duration) bool
	Close()
}

type envelopeItem struct {
	Type    string
	Headers map[string]any
	Payload any // marshalled as JSON unless []byte
}

type envelope struct {
	Header map[string]any
	Items  []*envelopeItem
}

var itemCategory = map[string]string{
	"event": "error", "transaction": "transaction", "span": "span", "log": "log_item", "trace_metric": "metric",
	"attachment": "attachment", "session": "session", "sessions": "session", "check_in": "monitor",
	"feedback": "feedback", "client_report": "internal",
}

func category(t string) string {
	if c, ok := itemCategory[t]; ok {
		return c
	}
	return "default"
}

func newEnvelope(eventID EventID, trace map[string]string, items ...*envelopeItem) *envelope {
	h := map[string]any{"sent_at": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		"sdk": map[string]string{"name": SDKName, "version": Version}}
	if eventID != "" {
		h["event_id"] = eventID
	}
	if len(trace) > 0 {
		h["trace"] = trace
	}
	return &envelope{Header: h, Items: items}
}

func envelopeFor(e *Event, itemType string, trace map[string]string) *envelope {
	return newEnvelope(e.EventID, trace, &envelopeItem{Type: itemType, Payload: e})
}

// Serialize encodes the envelope (PROTOCOL.md section 4).
func (env *envelope) Serialize() ([]byte, error) {
	var buf bytes.Buffer
	h, err := jsonMarshal(env.Header)
	if err != nil {
		return nil, err
	}
	buf.Write(h)
	buf.WriteByte('\n')
	for _, it := range env.Items {
		var body []byte
		if b, ok := it.Payload.([]byte); ok {
			body = b
		} else if body, err = jsonMarshal(it.Payload); err != nil {
			debugf("dropping %s item: %v", it.Type, err)
			continue
		}
		head := map[string]any{}
		for k, v := range it.Headers {
			head[k] = v
		}
		head["type"] = it.Type
		head["length"] = len(body)
		hb, _ := jsonMarshal(head)
		buf.Write(hb)
		buf.WriteByte('\n')
		buf.Write(body)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

type rateLimits struct {
	mu    sync.Mutex
	until map[string]time.Time
}

func (r *rateLimits) limited(cat string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	return now.Before(r.until[cat]) || now.Before(r.until["all"])
}

func (r *rateLimits) update(status int, header, retryAfter string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if header != "" {
		for _, entry := range strings.Split(header, ",") {
			f := strings.Split(strings.TrimSpace(entry), ":")
			secs, err := strconv.ParseFloat(f[0], 64)
			if err != nil {
				continue
			}
			until := now.Add(time.Duration(secs * float64(time.Second)))
			var cats []string
			if len(f) > 1 && f[1] != "" {
				cats = strings.Split(f[1], ";")
			} else {
				cats = []string{"all"}
			}
			for _, c := range cats {
				if until.After(r.until[c]) {
					r.until[c] = until
				}
			}
		}
		return
	}
	if status == 429 || status == 503 {
		secs := 60.0
		if v, err := strconv.ParseFloat(retryAfter, 64); err == nil {
			secs = v
		}
		r.until["all"] = now.Add(time.Duration(secs * float64(time.Second)))
	}
}

type httpTransport struct {
	dsn      *Dsn
	client   *http.Client
	queue    chan *envelope
	onDrop   func(reason, category string, n int)
	limits   *rateLimits
	wg       sync.WaitGroup
	gzip     bool
	once     sync.Once
	closed   chan struct{}
	warnAuth sync.Once
}

func newHTTPTransport(d *Dsn, client *http.Client, size int, onDrop func(string, string, int)) *httpTransport {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	t := &httpTransport{dsn: d, client: client, queue: make(chan *envelope, size), onDrop: onDrop,
		limits: &rateLimits{until: map[string]time.Time{}}, gzip: true, closed: make(chan struct{})}
	go t.run()
	return t
}

func (t *httpTransport) Send(env *envelope) {
	kept := env.Items[:0]
	for _, it := range env.Items {
		if t.limits.limited(category(it.Type)) {
			t.onDrop("ratelimit_backoff", category(it.Type), 1)
		} else {
			kept = append(kept, it)
		}
	}
	if len(kept) == 0 {
		return
	}
	env.Items = kept
	t.wg.Add(1)
	select {
	case t.queue <- env:
	default:
		t.wg.Done()
		for _, it := range kept {
			t.onDrop("queue_overflow", category(it.Type), 1)
		}
	}
}

func (t *httpTransport) run() {
	for {
		select {
		case env := <-t.queue:
			t.sendNow(env)
			t.wg.Done()
		case <-t.closed:
			return
		}
	}
}

// sdkRequestHeader marks the transport's own requests so HTTP instrumentation skips them.
const sdkRequestHeader = "X-Loglize-Sdk-Request"

func (t *httpTransport) sendNow(env *envelope) {
	body, err := env.Serialize()
	if err != nil {
		return
	}
	var reader io.Reader = bytes.NewReader(body)
	compressed := false
	if t.gzip && len(body) > 1024 {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		zw.Write(body)
		zw.Close()
		reader, compressed = &buf, true
	}
	req, err := http.NewRequest(http.MethodPost, t.dsn.EnvelopeURL(), reader)
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/x-loglize-envelope")
	req.Header.Set("X-Loglize-Auth", t.dsn.AuthHeader())
	req.Header.Set("User-Agent", SDKName+"/"+Version)
	req.Header.Set(sdkRequestHeader, "1")
	if compressed {
		req.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := t.client.Do(req)
	if err != nil {
		debugf("network error: %v", err)
		for _, it := range env.Items {
			t.onDrop("network_error", category(it.Type), 1)
		}
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	limits := resp.Header.Get("X-Loglize-Rate-Limits")
	if limits != "" || resp.StatusCode == 429 || resp.StatusCode == 503 {
		t.limits.update(resp.StatusCode, limits, resp.Header.Get("Retry-After"))
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		debugf("sent envelope (%d items)", len(env.Items))
		return
	}
	if resp.StatusCode == 415 && t.gzip {
		t.gzip = false
		t.sendNow(env)
		return
	}
	if resp.StatusCode == 401 || resp.StatusCode == 403 {
		t.warnAuth.Do(func() {
			debugLog = true
			debugf("ingest rejected the key (%d): %s. Check LOGLIZE_DSN.", resp.StatusCode, resp.Header.Get("X-Loglize-Error"))
		})
	}
	reason := "send_error"
	if resp.StatusCode == 429 {
		reason = "ratelimit_backoff"
	}
	for _, it := range env.Items {
		t.onDrop(reason, category(it.Type), 1)
	}
}

func (t *httpTransport) Flush(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() { t.wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (t *httpTransport) Close() { t.once.Do(func() { close(t.closed) }) }
