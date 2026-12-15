package loglize_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/qoolize-tech/loglize-go"
)

func TestLogsAndMetrics(t *testing.T) {
	setup(t, loglize.ClientOptions{EnableLogs: true, TracesSampleRate: 1})
	tx := loglize.StartTransaction(context.Background(), "job")
	ctx := tx.Context()
	loglize.Logs(ctx).Info("order %d paid", 42)
	loglize.Logs(ctx).Errorw("payment provider timeout", loglize.Attrs{"provider": "stripe", "retry": true})
	loglize.Count(ctx, "checkout.completed", 2, loglize.WithMetricAttributes(map[string]any{"plan": "team"}))
	loglize.Distribution(ctx, "checkout.duration", 182, loglize.WithUnit("millisecond"))
	tx.Finish()
	var logs []map[string]any
	for _, c := range flushed(t, "log") {
		for _, it := range c["items"].([]any) {
			logs = append(logs, it.(map[string]any))
		}
	}
	if len(logs) != 2 || logs[0]["body"] != "order 42 paid" || logs[0]["trace_id"] != tx.TraceID {
		t.Fatalf("logs %v", logs)
	}
	if path(logs[0], "attributes", "loglize.message.template", "value") != "order %d paid" ||
		path(logs[1], "attributes", "retry", "type") != "boolean" || path(logs[0], "attributes", "loglize.release", "value") != "test@1.0.0" {
		t.Fatalf("attributes %v / %v", logs[0]["attributes"], logs[1]["attributes"])
	}
	var metrics []string
	for _, c := range ingest.Items("trace_metric") {
		for _, it := range c["items"].([]any) {
			m := it.(map[string]any)
			metrics = append(metrics, fmt.Sprintf("%s/%s/%v/%s", m["name"], m["type"], m["value"], m["unit"]))
		}
	}
	if fmt.Sprint(metrics) != "[checkout.completed/counter/2/none checkout.duration/distribution/182/millisecond]" {
		t.Fatalf("metrics %v", metrics)
	}
}

func TestLogsOffByDefault(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	loglize.Logs(context.Background()).Info("nope")
	if logs := flushed(t, "log"); len(logs) != 0 {
		t.Fatal("sent logs without EnableLogs")
	}
}

func TestMonitor(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	cfg := &loglize.MonitorConfig{Schedule: loglize.CrontabSchedule("0 3 * * *"), MaxRuntime: 30}
	if err := loglize.WithMonitor("nightly", cfg, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	loglize.WithMonitor("sync", nil, func() error { return errors.New("upstream down") })
	var got []string
	checks := flushed(t, "check_in")
	for _, c := range checks {
		got = append(got, fmt.Sprint(c["monitor_slug"], "/", c["status"]))
	}
	if fmt.Sprint(got) != "[nightly/in_progress nightly/ok sync/in_progress sync/error]" {
		t.Fatalf("checks %v", got)
	}
	if checks[0]["check_in_id"] != checks[1]["check_in_id"] || path(checks[1], "monitor_config", "schedule", "value") != "0 3 * * *" {
		t.Fatalf("%v", checks[1])
	}
}

func TestFeedback(t *testing.T) {
	setup(t, loglize.ClientOptions{})
	id := loglize.CaptureMessage("broke")
	loglize.CaptureFeedback(loglize.Feedback{Message: "Checkout froze", Email: "a@b.example", AssociatedEventID: *id})
	fb := flushed(t, "feedback")
	if len(fb) != 1 || path(fb[0], "contexts", "feedback", "associated_event_id") != string(*id) {
		t.Fatalf("feedback %v", fb)
	}
}
