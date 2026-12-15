package loglize

import (
	"context"
	"sync"
	"time"
)

// Scope holds data applied to every event captured through its hub: tags, user, contexts, breadcrumbs, the span.
type Scope struct {
	mu          sync.RWMutex
	tags        map[string]string
	extra       map[string]any
	contexts    map[string]map[string]any
	user        *User
	level       Level
	fingerprint []string
	transaction string
	request     *Request
	breadcrumbs []Breadcrumb
	span        *Span
	propagation *propagationContext
	processors  []func(*Event) *Event
	session     *requestSession
}

// NewScope returns an empty scope.
func NewScope() *Scope {
	return &Scope{tags: map[string]string{}, extra: map[string]any{}, contexts: map[string]map[string]any{}}
}

// Clone copies the scope.
func (s *Scope) Clone() *Scope {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c := NewScope()
	for k, v := range s.tags {
		c.tags[k] = v
	}
	for k, v := range s.extra {
		c.extra[k] = v
	}
	for k, v := range s.contexts {
		m := make(map[string]any, len(v))
		for kk, vv := range v {
			m[kk] = vv
		}
		c.contexts[k] = m
	}
	if s.user != nil {
		u := *s.user
		c.user = &u
	}
	c.level = s.level
	c.fingerprint = append([]string(nil), s.fingerprint...)
	c.transaction = s.transaction
	if s.request != nil {
		r := *s.request
		c.request = &r
	}
	c.breadcrumbs = append([]Breadcrumb(nil), s.breadcrumbs...)
	c.span = s.span
	c.propagation = s.propagation
	c.processors = append([]func(*Event) *Event(nil), s.processors...)
	c.session = s.session
	return c
}

func (s *Scope) SetTag(key, value string) { s.mu.Lock(); s.tags[key] = value; s.mu.Unlock() }
func (s *Scope) RemoveTag(key string)     { s.mu.Lock(); delete(s.tags, key); s.mu.Unlock() }
func (s *Scope) SetTags(tags map[string]string) {
	s.mu.Lock()
	for k, v := range tags {
		s.tags[k] = v
	}
	s.mu.Unlock()
}
func (s *Scope) SetExtra(key string, value any) { s.mu.Lock(); s.extra[key] = value; s.mu.Unlock() }
func (s *Scope) SetContext(key string, value map[string]any) {
	s.mu.Lock()
	if value == nil {
		delete(s.contexts, key)
	} else {
		s.contexts[key] = value
	}
	s.mu.Unlock()
}
func (s *Scope) SetUser(u User)             { s.mu.Lock(); s.user = &u; s.mu.Unlock() }
func (s *Scope) SetLevel(l Level)           { s.mu.Lock(); s.level = l; s.mu.Unlock() }
func (s *Scope) SetFingerprint(fp []string) { s.mu.Lock(); s.fingerprint = fp; s.mu.Unlock() }
func (s *Scope) SetRequest(r *Request)      { s.mu.Lock(); s.request = r; s.mu.Unlock() }
func (s *Scope) AddEventProcessor(fn func(*Event) *Event) {
	s.mu.Lock()
	s.processors = append(s.processors, fn)
	s.mu.Unlock()
}

// SetTransaction names the transaction of events from this scope, and renames the active root span unless the
// application named it itself.
func (s *Scope) SetTransaction(name string) {
	s.mu.Lock()
	s.transaction = name
	span := s.span
	s.mu.Unlock()
	if span != nil && span.root.Source != SourceCustom {
		span.root.Name = name
		span.root.Source = SourceRoute
	}
}

// AddBreadcrumb records a step, keeping at most limit.
func (s *Scope) AddBreadcrumb(b Breadcrumb, limit int) {
	if limit <= 0 {
		return
	}
	if b.Timestamp == 0 {
		b.Timestamp = unixSeconds(time.Now())
	}
	s.mu.Lock()
	s.breadcrumbs = append(s.breadcrumbs, b)
	if len(s.breadcrumbs) > limit {
		s.breadcrumbs = s.breadcrumbs[len(s.breadcrumbs)-limit:]
	}
	s.mu.Unlock()
}

// ClearBreadcrumbs removes all breadcrumbs.
func (s *Scope) ClearBreadcrumbs() { s.mu.Lock(); s.breadcrumbs = nil; s.mu.Unlock() }

// Span returns the active span of the scope.
func (s *Scope) Span() *Span { s.mu.RLock(); defer s.mu.RUnlock(); return s.span }

func (s *Scope) setSpan(sp *Span) { s.mu.Lock(); s.span = sp; s.mu.Unlock() }

// apply copies scope data into the event; the event's own values win.
func (s *Scope) apply(e *Event, maxCrumbs int) *Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.tags) > 0 {
		if e.Tags == nil {
			e.Tags = map[string]string{}
		}
		for k, v := range s.tags {
			if _, ok := e.Tags[k]; !ok {
				e.Tags[k] = v
			}
		}
	}
	if len(s.extra) > 0 {
		if e.Extra == nil {
			e.Extra = map[string]any{}
		}
		for k, v := range s.extra {
			if _, ok := e.Extra[k]; !ok {
				e.Extra[k] = v
			}
		}
	}
	if len(s.contexts) > 0 {
		if e.Contexts == nil {
			e.Contexts = map[string]map[string]any{}
		}
		for k, v := range s.contexts {
			if _, ok := e.Contexts[k]; !ok {
				e.Contexts[k] = v
			}
		}
	}
	if e.User == nil && s.user != nil {
		u := *s.user
		e.User = &u
	}
	if s.level != "" && e.Type == "" {
		e.Level = s.level
	}
	if len(e.Fingerprint) == 0 && len(s.fingerprint) > 0 {
		e.Fingerprint = s.fingerprint
	}
	if e.Transaction == "" && s.transaction != "" && e.Type == "" {
		e.Transaction = s.transaction
	}
	if e.Request == nil && s.request != nil {
		r := *s.request
		e.Request = &r
	}
	if e.Type == "" && len(s.breadcrumbs) > 0 {
		crumbs := s.breadcrumbs
		if len(crumbs) > maxCrumbs {
			crumbs = crumbs[len(crumbs)-maxCrumbs:]
		}
		e.Breadcrumbs = append(e.Breadcrumbs, crumbs...)
	}
	for _, fn := range s.processors {
		if e = fn(e); e == nil {
			return nil
		}
	}
	return e
}

// Hub pairs a client with a stack of scopes. Each goroutine handling a request should use its own hub
// (the HTTP middleware does that; elsewhere use CurrentHub().Clone()).
type Hub struct {
	mu     sync.RWMutex
	client *Client
	stack  []*Scope
	lastID EventID
}

// NewHub returns a hub with one scope.
func NewHub(client *Client, scope *Scope) *Hub {
	if scope == nil {
		scope = NewScope()
	}
	return &Hub{client: client, stack: []*Scope{scope}}
}

var currentHub = NewHub(nil, NewScope())

// CurrentHub is the process-wide hub.
func CurrentHub() *Hub { return currentHub }

// Client returns the hub's client (nil before Init).
func (h *Hub) Client() *Client { h.mu.RLock(); defer h.mu.RUnlock(); return h.client }

// BindClient sets the hub's client.
func (h *Hub) BindClient(c *Client) { h.mu.Lock(); h.client = c; h.mu.Unlock() }

// Scope returns the top scope.
func (h *Hub) Scope() *Scope { h.mu.RLock(); defer h.mu.RUnlock(); return h.stack[len(h.stack)-1] }

// Clone returns a hub with the same client and a copy of the top scope, for another goroutine or request.
func (h *Hub) Clone() *Hub { return NewHub(h.Client(), h.Scope().Clone()) }

// PushScope adds a copy of the top scope; PopScope removes it.
func (h *Hub) PushScope() *Scope {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.stack[len(h.stack)-1].Clone()
	h.stack = append(h.stack, s)
	return s
}

func (h *Hub) PopScope() {
	h.mu.Lock()
	if len(h.stack) > 1 {
		h.stack = h.stack[:len(h.stack)-1]
	}
	h.mu.Unlock()
}

// WithScope runs f with a temporary copy of the scope.
func (h *Hub) WithScope(f func(*Scope)) {
	s := h.PushScope()
	defer h.PopScope()
	f(s)
}

// ConfigureScope changes the top scope.
func (h *Hub) ConfigureScope(f func(*Scope)) { f(h.Scope()) }

// LastEventID is the id of the last event this hub sent.
func (h *Hub) LastEventID() EventID { h.mu.RLock(); defer h.mu.RUnlock(); return h.lastID }

func (h *Hub) remember(id *EventID) *EventID {
	if id != nil {
		h.mu.Lock()
		h.lastID = *id
		h.mu.Unlock()
	}
	return id
}

// CaptureException reports an error.
func (h *Hub) CaptureException(err error) *EventID {
	c := h.Client()
	if c == nil || err == nil {
		return nil
	}
	return h.remember(c.captureException(err, h.Scope(), Mechanism{Type: "generic", Handled: boolPtr(true)}, 1))
}

// CaptureMessage reports a message at info level (set the scope's level to change it).
func (h *Hub) CaptureMessage(msg string) *EventID {
	c := h.Client()
	if c == nil {
		return nil
	}
	return h.remember(c.CaptureEvent(&Event{MessageText: msg, Level: LevelInfo}, h.Scope()))
}

// CaptureEvent reports a prepared event.
func (h *Hub) CaptureEvent(e *Event) *EventID {
	c := h.Client()
	if c == nil {
		return nil
	}
	return h.remember(c.CaptureEvent(e, h.Scope()))
}

// AddBreadcrumb records a breadcrumb on the top scope.
func (h *Hub) AddBreadcrumb(b Breadcrumb) {
	c := h.Client()
	if c == nil {
		return
	}
	if c.options.BeforeBreadcrumb != nil {
		if b2 := c.options.BeforeBreadcrumb(&b); b2 == nil {
			return
		} else {
			b = *b2
		}
	}
	h.Scope().AddBreadcrumb(b, c.options.MaxBreadcrumbs)
}

// Recover reports a recovered panic value. Use it in a deferred function: defer hub.Recover(recover()) does not work,
// call it with the value from recover().
func (h *Hub) Recover(r any) *EventID {
	c := h.Client()
	if c == nil || r == nil {
		return nil
	}
	err, ok := r.(error)
	if !ok {
		err = panicError{value: r}
	}
	return h.remember(c.captureException(err, h.Scope(), Mechanism{Type: "panic", Handled: boolPtr(false)}, 2))
}

// Flush waits for queued events.
func (h *Hub) Flush(timeout time.Duration) bool {
	c := h.Client()
	if c == nil {
		return true
	}
	return c.Flush(timeout)
}

type panicError struct{ value any }

func (p panicError) Error() string { return sprint(p.value) }

type hubKey struct{}

// SetHubOnContext stores a hub in the context.
func SetHubOnContext(ctx context.Context, h *Hub) context.Context {
	return context.WithValue(ctx, hubKey{}, h)
}

// GetHubFromContext returns the context's hub, or nil.
func GetHubFromContext(ctx context.Context) *Hub {
	if ctx == nil {
		return nil
	}
	h, _ := ctx.Value(hubKey{}).(*Hub)
	return h
}

func hubFor(ctx context.Context) *Hub {
	if h := GetHubFromContext(ctx); h != nil {
		return h
	}
	return CurrentHub()
}
