// Package loglize is the Loglize SDK for Go: errors, panics, tracing, structured logs, metrics and cron monitors.
//
//	err := loglize.Init(loglize.ClientOptions{
//		Dsn:              "https://<key>@<ingest-host>/<project-id>", // or LOGLIZE_DSN
//		Release:          "shop-api@1.4.2",
//		TracesSampleRate: 0.2,
//	})
//	defer loglize.Flush(2 * time.Second)
package loglize

import (
	"context"
	"time"
)

// Init creates the client and binds it to the current hub. Without a DSN the SDK stays off.
func Init(opts ClientOptions) error {
	c, err := NewClient(opts)
	if err != nil {
		return err
	}
	if old := CurrentHub().Client(); old != nil && old != c {
		old.Close(time.Second)
	}
	CurrentHub().BindClient(c)
	return nil
}

// CaptureException reports an error with its wrapped causes.
func CaptureException(err error) *EventID { return CurrentHub().CaptureException(err) }

// CaptureExceptionContext reports an error in the context's hub and span.
func CaptureExceptionContext(ctx context.Context, err error) *EventID {
	return hubFor(ctx).CaptureException(err)
}

// CaptureMessage reports a message.
func CaptureMessage(msg string) *EventID { return CurrentHub().CaptureMessage(msg) }

// CaptureEvent reports a prepared event.
func CaptureEvent(e *Event) *EventID { return CurrentHub().CaptureEvent(e) }

// Recover reports a panic value; use it in a deferred function:
//
//	defer func() {
//		if r := recover(); r != nil {
//			loglize.Recover(r)
//			panic(r) // or handle it
//		}
//	}()
func Recover(r any) *EventID { return CurrentHub().Recover(r) }

// RecoverContext reports a panic value in the context's hub.
func RecoverContext(ctx context.Context, r any) *EventID { return hubFor(ctx).Recover(r) }

// AddBreadcrumb records a step on the current scope.
func AddBreadcrumb(b Breadcrumb) { CurrentHub().AddBreadcrumb(b) }

// ConfigureScope changes the current scope.
func ConfigureScope(f func(*Scope)) { CurrentHub().ConfigureScope(f) }

// WithScope runs f with a temporary copy of the current scope.
func WithScope(f func(*Scope)) { CurrentHub().WithScope(f) }

// SetUser, SetTag and SetContext change the current scope.
func SetUser(u User)                              { CurrentHub().Scope().SetUser(u) }
func SetTag(key, value string)                    { CurrentHub().Scope().SetTag(key, value) }
func SetContext(key string, value map[string]any) { CurrentHub().Scope().SetContext(key, value) }

// LastEventID is the id of the last event sent through the current hub.
func LastEventID() EventID { return CurrentHub().LastEventID() }

// Flush waits up to timeout for queued data. Call it before the program exits.
func Flush(timeout time.Duration) bool { return CurrentHub().Flush(timeout) }

// Close flushes and stops the SDK's goroutines.
func Close(timeout time.Duration) bool {
	c := CurrentHub().Client()
	if c == nil {
		return true
	}
	return c.Close(timeout)
}

// Logs returns a structured logger (needs EnableLogs): loglize.Logs(ctx).Info("order %d paid", 42).
func Logs(ctx context.Context) Logger { return LoggerFor(ctx) }

// CaptureCheckIn reports a cron monitor check-in and returns its id.
func CaptureCheckIn(ci *CheckIn, cfg *MonitorConfig) string {
	c := CurrentHub().Client()
	if c == nil {
		return ""
	}
	return c.captureCheckIn(ci, cfg)
}

// WithMonitor runs job and reports in_progress, then ok or error (a returned error or a panic).
func WithMonitor(slug string, cfg *MonitorConfig, job func() error) (err error) {
	id := CaptureCheckIn(&CheckIn{MonitorSlug: slug, Status: CheckInInProgress}, cfg)
	start := time.Now()
	defer func() {
		status := CheckInOK
		r := recover()
		if r != nil || err != nil {
			status = CheckInError
		}
		CaptureCheckIn(&CheckIn{ID: id, MonitorSlug: slug, Status: status, Duration: time.Since(start).Seconds()}, cfg)
		if r != nil {
			panic(r)
		}
	}()
	return job()
}

// Feedback is what a user wrote about a problem.
type Feedback struct {
	Message           string
	Name              string
	Email             string
	URL               string
	AssociatedEventID EventID
}

// CaptureFeedback sends user feedback, optionally linked to an event.
func CaptureFeedback(fb Feedback) *EventID {
	h := CurrentHub()
	c := h.Client()
	if c == nil {
		return nil
	}
	m := map[string]any{"message": fb.Message}
	if fb.Name != "" {
		m["name"] = fb.Name
	}
	if fb.Email != "" {
		m["contact_email"] = fb.Email
	}
	if fb.URL != "" {
		m["url"] = fb.URL
	}
	if fb.AssociatedEventID != "" {
		m["associated_event_id"] = fb.AssociatedEventID
	}
	return c.captureFeedback(m, h.Scope())
}
