// Package testingest is a fake ingest for the SDK's tests: it decodes every envelope it receives.
package testingest

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
)

// Item is one decoded envelope item.
type Item struct {
	Header  map[string]any
	Payload map[string]any
	Raw     []byte
}

// Envelope is one request.
type Envelope struct {
	Header     map[string]any
	Items      []Item
	HTTPHeader http.Header
}

// Server records envelopes; Status and Headers set the answer.
type Server struct {
	*httptest.Server
	mu        sync.Mutex
	envelopes []Envelope
	Status    int
	Headers   map[string]string
}

// New starts a server.
func New() *Server {
	s := &Server{Status: 200}
	s.Server = httptest.NewServer(http.HandlerFunc(s.handle))
	return s
}

// DSN for the server.
func (s *Server) DSN() string {
	return "http://testkey@" + s.Listener.Addr().String() + "/42"
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			w.WriteHeader(400)
			return
		}
		body = zr
	}
	raw, _ := io.ReadAll(body)
	env := Parse(raw)
	env.HTTPHeader = r.Header.Clone()
	s.mu.Lock()
	s.envelopes = append(s.envelopes, env)
	status, headers := s.Status, s.Headers
	s.mu.Unlock()
	for k, v := range headers {
		w.Header().Set(k, v)
	}
	w.WriteHeader(status)
}

// Parse decodes an envelope.
func Parse(raw []byte) Envelope {
	var env Envelope
	rd := bufio.NewReader(bytes.NewReader(raw))
	line, _ := rd.ReadBytes('\n')
	json.Unmarshal(line, &env.Header)
	for {
		line, err := rd.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) == 0 {
			if err != nil {
				break
			}
			continue
		}
		var it Item
		json.Unmarshal(line, &it.Header)
		n, _ := strconv.Atoi(jsonNumber(it.Header["length"]))
		buf := make([]byte, n)
		io.ReadFull(rd, buf)
		rd.ReadByte()
		it.Raw = buf
		json.Unmarshal(buf, &it.Payload)
		env.Items = append(env.Items, it)
	}
	return env
}

func jsonNumber(v any) string {
	if f, ok := v.(float64); ok {
		return strconv.Itoa(int(f))
	}
	return "0"
}

// Envelopes returns what was received so far.
func (s *Server) Envelopes() []Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Envelope(nil), s.envelopes...)
}

// Items returns the payloads of every item of the given type.
func (s *Server) Items(typ string) []map[string]any {
	var out []map[string]any
	for _, e := range s.Envelopes() {
		for _, it := range e.Items {
			if it.Header["type"] == typ {
				out = append(out, it.Payload)
			}
		}
	}
	return out
}

// Reset forgets received envelopes and answers 200 again.
func (s *Server) Reset() {
	s.mu.Lock()
	s.envelopes, s.Status, s.Headers = nil, 200, nil
	s.mu.Unlock()
}
