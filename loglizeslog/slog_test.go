package loglizeslog_test

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/qoolize-tech/loglize-go"
	"github.com/qoolize-tech/loglize-go/internal/testingest"
	"github.com/qoolize-tech/loglize-go/loglizeslog"
)

func TestSlogHandler(t *testing.T) {
	ingest := testingest.New()
	defer ingest.Close()
	if err := loglize.Init(loglize.ClientOptions{Dsn: ingest.DSN(), EnableLogs: true}); err != nil {
		t.Fatal(err)
	}
	log := slog.New(loglizeslog.NewHandler(loglizeslog.Options{})).With("service", "billing")
	log.Info("cart loaded", "items", 3)
	log.Error("charge failed", "err", errors.New("card declined"), "order", 42)
	loglize.Flush(5 * time.Second)
	events := ingest.Items("event")
	if len(events) != 1 {
		t.Fatalf("events %v", events)
	}
	ex := events[0]["exception"].(map[string]any)["values"].([]any)[0].(map[string]any)
	if ex["value"] != "card declined" || events[0]["extra"].(map[string]any)["order"] != 42.0 {
		t.Fatalf("event %v", events[0])
	}
	crumbs := events[0]["breadcrumbs"].(map[string]any)["values"].([]any)
	if crumbs[len(crumbs)-1].(map[string]any)["message"] != "cart loaded" {
		t.Fatalf("crumbs %v", crumbs)
	}
	n := 0
	for _, c := range ingest.Items("log") {
		n += len(c["items"].([]any))
	}
	if n != 2 {
		t.Fatalf("logs %d", n)
	}
}
