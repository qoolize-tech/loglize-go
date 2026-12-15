package loglize_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/qoolize-tech/loglize-go"
)

func TestTransaction(t *testing.T) {
	setup(t, loglize.ClientOptions{TracesSampleRate: 1})
	root := loglize.StartTransaction(context.Background(), "nightly import", loglize.WithAttributes(map[string]any{"batch": 3}))
	child := loglize.StartSpan(root.Context(), "db.query", loglize.WithName("SELECT orders"))
	child.SetData("db.system", "postgresql")
	time.Sleep(5 * time.Millisecond)
	child.Finish()
	failed := loglize.StartSpan(root.Context(), "http.client", loglize.WithName("POST /charge"))
	failed.SetHTTPStatus(503)
	failed.Finish()
	loglize.CaptureMessage("inside")
	root.Finish()
	txs := flushed(t, "transaction")
	if len(txs) != 1 {
		t.Fatalf("txs %v", txs)
	}
	tx := txs[0]
	if tx["transaction"] != "nightly import" || path(tx, "contexts", "trace", "status") != "ok" ||
		path(tx, "contexts", "trace", "data", "loglize.sample_rate") != 1.0 {
		t.Fatalf("tx %v", tx)
	}
	spans := tx["spans"].([]any)
	if len(spans) != 2 || path(spans[0].(map[string]any), "parent_span_id") != root.SpanID ||
		path(spans[1].(map[string]any), "status") != "unavailable" {
		t.Fatalf("spans %v", spans)
	}
	ev := ingest.Items("event")[0]
	if path(ev, "contexts", "trace", "trace_id") != root.TraceID || ev["transaction"] != "nightly import" {
		t.Fatalf("event %v", ev)
	}
	for _, e := range ingest.Envelopes() {
		if e.Items[0].Header["type"] == "transaction" {
			tr := e.Header["trace"].(map[string]any)
			if tr["trace_id"] != root.TraceID || tr["public_key"] != "testkey" || tr["sampled"] != "true" {
				t.Fatalf("trace header %v", tr)
			}
		}
	}
}

func TestUnsampled(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	s := loglize.StartTransaction(context.Background(), "job")
	if !strings.HasSuffix(s.ToTraceparent(), "-00") || !strings.Contains(s.ToBaggage(), "loglize-sampled=false") {
		t.Fatal(s.ToTraceparent(), s.ToBaggage())
	}
	s.Finish()
	if txs := flushed(t, "transaction"); len(txs) != 0 {
		t.Fatalf("sent %v", txs)
	}
}

func TestPropagationRule(t *testing.T) {
	tid, sid := "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	setup(t, loglize.ClientOptions{TracesSampleRate: 0.0000001})
	s := loglize.StartTransaction(context.Background(), "a", loglize.ContinueFromHeaders("00-"+tid+"-"+sid+"-01", ""))
	if s.TraceID != tid || s.ParentSpanID != sid || !s.Sampled {
		t.Fatalf("flag 01: %+v", s)
	}
	s.Finish()
	s = loglize.StartTransaction(context.Background(), "b",
		loglize.ContinueFromHeaders("00-"+tid+"-"+sid+"-00", "loglize-sampled=false,other=x"))
	if s.Sampled {
		t.Fatal("flag 00 + sampled=false must not sample")
	}
	s.Finish()
	setup(t, loglize.ClientOptions{TracesSampleRate: 1})
	s = loglize.StartTransaction(context.Background(), "c", loglize.ContinueFromHeaders("00-"+tid+"-"+sid+"-00", ""))
	if !s.Sampled {
		t.Fatal("flag 00 alone: this service decides (rate 1)")
	}
	s.Finish()
	if _, _, _, ok := loglize.ParseTraceparent("garbage"); ok {
		t.Fatal("parsed garbage")
	}
}

func TestTracesSampler(t *testing.T) {
	setup(t, loglize.ClientOptions{TracesSampler: func(c loglize.SamplingContext) float64 {
		if c.Name == "keep" {
			return 1
		}
		return 0
	}})
	for _, n := range []string{"keep", "drop"} {
		loglize.StartTransaction(context.Background(), n).Finish()
	}
	txs := flushed(t, "transaction")
	if len(txs) != 1 || txs[0]["transaction"] != "keep" {
		t.Fatalf("txs %v", txs)
	}
}
