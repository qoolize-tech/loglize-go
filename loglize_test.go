package loglize_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/qoolize-tech/loglize-go"
	"github.com/qoolize-tech/loglize-go/internal/testingest"
)

var ingest = testingest.New()

func setup(t *testing.T, opts loglize.ClientOptions) {
	t.Helper()
	ingest.Reset()
	if opts.Dsn == "" {
		opts.Dsn = ingest.DSN()
	}
	if opts.Release == "" {
		opts.Release = "test@1.0.0"
	}
	opts.Environment = "test"
	if err := loglize.Init(opts); err != nil {
		t.Fatal(err)
	}
	loglize.ConfigureScope(func(s *loglize.Scope) {
		s.ClearBreadcrumbs()
		for _, k := range []string{"tenant", "parent"} {
			s.RemoveTag(k)
		}
	})
	t.Cleanup(func() { loglize.Flush(2 * time.Second) })
}

func flushed(t *testing.T, typ string) []map[string]any {
	t.Helper()
	if !loglize.Flush(5 * time.Second) {
		t.Fatal("flush timed out")
	}
	return ingest.Items(typ)
}

func path(m map[string]any, keys ...any) any {
	var cur any = m
	for _, k := range keys {
		switch c := cur.(type) {
		case map[string]any:
			cur = c[k.(string)]
		case []any:
			cur = c[k.(int)]
		default:
			return nil
		}
	}
	return cur
}

type paymentError struct{ code int }

func (p *paymentError) Error() string { return fmt.Sprintf("payment declined (%d)", p.code) }

func TestDsn(t *testing.T) {
	d, err := loglize.ParseDsn("https://abc@ingest.example.com/42")
	if err != nil || d.EnvelopeURL() != "https://ingest.example.com/api/42/envelope/" {
		t.Fatal(d, err)
	}
	if !strings.HasPrefix(d.AuthHeader(), "Loglize key=abc, version=1, client=loglize.go/") {
		t.Fatal(d.AuthHeader())
	}
	if d, _ := loglize.ParseDsn("http://k@h:8080/sub/7"); d.EnvelopeURL() != "http://h:8080/sub/api/7/envelope/" {
		t.Fatal(d.EnvelopeURL())
	}
	for _, bad := range []string{"ftp://k@h/1", "https://h/1", "https://k@h/"} {
		if _, err := loglize.ParseDsn(bad); err == nil {
			t.Error("accepted", bad)
		}
	}
}

func TestErrorChain(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	base := &paymentError{code: 51}
	err := fmt.Errorf("charge order 42: %w", base)
	id := loglize.CaptureException(err)
	events := flushed(t, "event")
	if len(events) != 1 || id == nil || events[0]["event_id"] != string(*id) {
		t.Fatalf("events %v", events)
	}
	ev := events[0]
	vals := path(ev, "exception", "values").([]any)
	if len(vals) != 2 {
		t.Fatalf("values %v", vals)
	}
	inner, outer := vals[0].(map[string]any), vals[1].(map[string]any)
	if inner["type"] != "*loglize_test.paymentError" || outer["value"] != "charge order 42: payment declined (51)" {
		t.Fatalf("inner %v outer %v", inner, outer)
	}
	frames := path(outer, "stacktrace", "frames").([]any)
	last := frames[len(frames)-1].(map[string]any)
	if last["function"] != "TestErrorChain" || last["in_app"] != true || !strings.Contains(last["context_line"].(string), "CaptureException") {
		t.Fatalf("last frame %v", last)
	}
	if ev["platform"] != "go" || ev["release"] != "test@1.0.0" || path(ev, "sdk", "name") != "loglize.go" {
		t.Fatalf("event %v", ev)
	}
	h := ingest.Envelopes()[0].HTTPHeader.Get("X-Loglize-Auth")
	if !strings.HasPrefix(h, "Loglize key=testkey, version=1, client=loglize.go/") {
		t.Fatal(h)
	}
}

func TestJoinedErrors(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	loglize.CaptureException(errors.Join(errors.New("disk full"), errors.New("retry failed")))
	vals := path(flushed(t, "event")[0], "exception", "values").([]any)
	if len(vals) != 3 || path(vals[2].(map[string]any), "mechanism", "is_exception_group") != true {
		t.Fatalf("values %v", vals)
	}
}

func TestRecoverPanic(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	func() {
		defer func() {
			if r := recover(); r != nil {
				loglize.Recover(r)
			}
		}()
		var m map[string]int
		m["x"] = 1
	}()
	ev := flushed(t, "event")[0]
	v := path(ev, "exception", "values", 0).(map[string]any)
	if ev["level"] != "fatal" || path(v, "mechanism", "handled") != false || !strings.Contains(v["value"].(string), "nil map") {
		t.Fatalf("event %v", ev)
	}
}

func TestScopes(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	loglize.SetUser(loglize.User{ID: "u_1"})
	loglize.SetTag("tenant", "acme")
	loglize.AddBreadcrumb(loglize.Breadcrumb{Category: "db", Message: "select 1"})
	loglize.WithScope(func(s *loglize.Scope) {
		s.SetTag("tenant", "inner")
		s.SetLevel(loglize.LevelWarning)
		loglize.CaptureMessage("inside")
	})
	loglize.CaptureMessage("outside")
	got := map[string]map[string]any{}
	for _, e := range flushed(t, "event") {
		got[path(e, "message", "formatted").(string)] = e
	}
	if path(got["inside"], "tags", "tenant") != "inner" || got["inside"]["level"] != "warning" {
		t.Fatalf("inside %v", got["inside"])
	}
	if path(got["outside"], "tags", "tenant") != "acme" || got["outside"]["level"] != "info" ||
		path(got["outside"], "user", "id") != "u_1" || path(got["outside"], "breadcrumbs", "values", 0, "message") != "select 1" {
		t.Fatalf("outside %v", got["outside"])
	}
}

func TestBeforeSendSampleRateAndIgnore(t *testing.T) {
	setup(t, loglize.ClientOptions{
		BeforeSend: func(e *loglize.Event, h *loglize.EventHint) *loglize.Event {
			if strings.Contains(e.MessageText, "drop") {
				return nil
			}
			return e
		},
		IgnoreErrors: []string{"context canceled"},
	})
	loglize.CaptureMessage("drop me")
	loglize.CaptureMessage("keep me")
	loglize.CaptureException(context.Canceled)
	events := flushed(t, "event")
	if len(events) != 1 || path(events[0], "message", "formatted") != "keep me" {
		t.Fatalf("events %v", events)
	}
	reports := ingest.Items("client_report")
	if len(reports) == 0 || !strings.Contains(fmt.Sprint(reports), "before_send") {
		t.Fatalf("reports %v", reports)
	}
}

func TestPIIStripped(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	loglize.CaptureEvent(&loglize.Event{MessageText: "x", Request: &loglize.Request{URL: "https://a/b",
		Headers: map[string]string{"Authorization": "Bearer s", "Accept": "*/*"}, Cookies: "c=1"}})
	ev := flushed(t, "event")[0]
	if fmt.Sprint(path(ev, "request", "headers")) != "map[Accept:*/*]" || path(ev, "request", "cookies") != nil {
		t.Fatalf("request %v", ev["request"])
	}
}

func TestRateLimit(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	ingest.Status = 429
	ingest.Headers = map[string]string{"X-Loglize-Rate-Limits": "60:error:project:quota"}
	loglize.CaptureMessage("first")
	loglize.Flush(5 * time.Second)
	ingest.Status, ingest.Headers = 200, nil
	loglize.CaptureMessage("second")
	events := flushed(t, "event")
	if len(events) != 1 || path(events[0], "message", "formatted") != "first" {
		t.Fatalf("events %v", events)
	}
	// reset the limit for the other tests
	setup(t, loglize.ClientOptions{})
}

func TestGzip(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	loglize.CaptureMessage(strings.Repeat("x", 5000))
	events := flushed(t, "event")
	if len(events) != 1 || ingest.Envelopes()[0].HTTPHeader.Get("Content-Encoding") != "gzip" {
		t.Fatal("not gzipped")
	}
}

func TestNoDsnIsNoop(t *testing.T) {
	t.Setenv("LOGLIZE_DSN", "")
	if err := loglize.Init(loglize.ClientOptions{}); err != nil {
		t.Fatal(err)
	}
	if loglize.CaptureMessage("x") != nil {
		t.Fatal("sent without DSN")
	}
}
