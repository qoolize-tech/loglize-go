package loglize

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// Level is the severity of an event.
type Level string

const (
	LevelDebug   Level = "debug"
	LevelInfo    Level = "info"
	LevelWarning Level = "warning"
	LevelError   Level = "error"
	LevelFatal   Level = "fatal"
)

// EventID is a 32-character hex identifier.
type EventID string

// User identifies who was affected.
type User struct {
	ID        string            `json:"id,omitempty"`
	Email     string            `json:"email,omitempty"`
	Username  string            `json:"username,omitempty"`
	IPAddress string            `json:"ip_address,omitempty"`
	Data      map[string]string `json:"data,omitempty"`
}

// Breadcrumb is a step that happened before an event.
type Breadcrumb struct {
	Type      string         `json:"type,omitempty"`
	Category  string         `json:"category,omitempty"`
	Message   string         `json:"message,omitempty"`
	Level     Level          `json:"level,omitempty"`
	Data      map[string]any `json:"data,omitempty"`
	Timestamp float64        `json:"timestamp,omitempty"`
}

// Frame is one stack frame, oldest call first in a Stacktrace.
type Frame struct {
	Function    string   `json:"function,omitempty"`
	Module      string   `json:"module,omitempty"`
	Filename    string   `json:"filename,omitempty"`
	AbsPath     string   `json:"abs_path,omitempty"`
	Lineno      int      `json:"lineno,omitempty"`
	InApp       bool     `json:"in_app"`
	PreContext  []string `json:"pre_context,omitempty"`
	ContextLine string   `json:"context_line,omitempty"`
	PostContext []string `json:"post_context,omitempty"`
}

// Stacktrace holds frames.
type Stacktrace struct {
	Frames []Frame `json:"frames"`
}

// Mechanism says how an exception was caught.
type Mechanism struct {
	Type             string `json:"type"`
	Handled          *bool  `json:"handled,omitempty"`
	ExceptionID      int    `json:"exception_id"`
	ParentID         *int   `json:"parent_id,omitempty"`
	Source           string `json:"source,omitempty"`
	IsExceptionGroup bool   `json:"is_exception_group,omitempty"`
}

// Exception is one error in a chain; the chain is ordered with the reported error last.
type Exception struct {
	Type       string      `json:"type"`
	Value      string      `json:"value"`
	Module     string      `json:"module,omitempty"`
	Mechanism  *Mechanism  `json:"mechanism,omitempty"`
	Stacktrace *Stacktrace `json:"stacktrace,omitempty"`
}

// Request describes the HTTP request an event happened in.
type Request struct {
	Method      string            `json:"method,omitempty"`
	URL         string            `json:"url,omitempty"`
	QueryString string            `json:"query_string,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
	Cookies     string            `json:"cookies,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
}

// SdkInfo names the SDK.
type SdkInfo struct {
	Name         string   `json:"name"`
	Version      string   `json:"version"`
	Integrations []string `json:"integrations,omitempty"`
}

// Event is an error, message or transaction (PROTOCOL.md sections 5 and 6).
type Event struct {
	EventID     EventID                   `json:"event_id"`
	Type        string                    `json:"type,omitempty"`
	Timestamp   float64                   `json:"timestamp"`
	Platform    string                    `json:"platform"`
	Level       Level                     `json:"level,omitempty"`
	Logger      string                    `json:"logger,omitempty"`
	Release     string                    `json:"release,omitempty"`
	Dist        string                    `json:"dist,omitempty"`
	Environment string                    `json:"environment,omitempty"`
	ServerName  string                    `json:"server_name,omitempty"`
	Transaction string                    `json:"transaction,omitempty"`
	MessageText string                    `json:"-"`
	Exception   []Exception               `json:"-"`
	Tags        map[string]string         `json:"tags,omitempty"`
	Extra       map[string]any            `json:"extra,omitempty"`
	User        *User                     `json:"user,omitempty"`
	Request     *Request                  `json:"request,omitempty"`
	Contexts    map[string]map[string]any `json:"contexts,omitempty"`
	Breadcrumbs []Breadcrumb              `json:"-"`
	Fingerprint []string                  `json:"fingerprint,omitempty"`
	Threads     map[string]any            `json:"threads,omitempty"`
	Modules     map[string]string         `json:"modules,omitempty"`
	Sdk         *SdkInfo                  `json:"sdk,omitempty"`

	// transactions
	StartTimestamp  float64                   `json:"start_timestamp,omitempty"`
	Spans           []*Span                   `json:"spans,omitempty"`
	Measurements    map[string]map[string]any `json:"measurements,omitempty"`
	TransactionInfo map[string]string         `json:"transaction_info,omitempty"`

	// not sent
	dsc map[string]string
}

// MarshalJSON writes the protocol shape (message, exception.values, breadcrumbs.values).
func (e *Event) MarshalJSON() ([]byte, error) {
	type plain Event
	out := struct {
		*plain
		Message     map[string]string `json:"message,omitempty"`
		Exception   map[string]any    `json:"exception,omitempty"`
		Breadcrumbs map[string]any    `json:"breadcrumbs,omitempty"`
	}{plain: (*plain)(e)}
	if e.MessageText != "" {
		out.Message = map[string]string{"formatted": e.MessageText}
	}
	if len(e.Exception) > 0 {
		out.Exception = map[string]any{"values": e.Exception}
	}
	if len(e.Breadcrumbs) > 0 {
		out.Breadcrumbs = map[string]any{"values": e.Breadcrumbs}
	}
	return jsonMarshal(out)
}

func newID(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func newEventID() EventID { return EventID(newID(16)) }

func unixSeconds(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }

func boolPtr(b bool) *bool { return &b }
