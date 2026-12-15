package loglizehttp_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/qoolize-tech/loglize-go"
	"github.com/qoolize-tech/loglize-go/internal/testingest"
	"github.com/qoolize-tech/loglize-go/loglizehttp"
)

func get(m map[string]any, keys ...string) any {
	var cur any = m
	for _, k := range keys {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[k]
	}
	return cur
}

func TestMiddlewareAndTransport(t *testing.T) {
	ingest := testingest.New()
	defer ingest.Close()
	if err := loglize.Init(loglize.ClientOptions{Dsn: ingest.DSN(), Release: "api@1", TracesSampleRate: 1}); err != nil {
		t.Fatal(err)
	}

	var downstream http.Header
	stock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstream = r.Header.Clone()
		w.WriteHeader(503)
	}))
	defer stock.Close()
	client := &http.Client{Transport: loglizehttp.Transport(nil)}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), "GET", stock.URL+"/stock", nil)
		if resp, err := client.Do(req); err == nil {
			resp.Body.Close()
		}
		loglize.GetHubFromContext(r.Context()).Scope().SetTag("handled", "yes")
		w.WriteHeader(201)
	})
	mux.HandleFunc("GET /boom", func(w http.ResponseWriter, r *http.Request) {
		panic("view failed")
	})
	srv := httptest.NewServer(loglizehttp.Handler(mux))
	defer srv.Close()

	tid, sid := "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	req, _ := http.NewRequest("GET", srv.URL+"/orders/7?x=1", nil)
	req.Header.Set("traceparent", "00-"+tid+"-"+sid+"-01")
	req.Header.Set("Authorization", "Bearer secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 201 {
		t.Fatal(resp, err)
	}
	resp.Body.Close()
	resp, _ = http.Get(srv.URL + "/boom")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 500 {
		t.Fatal(resp.StatusCode, string(body))
	}
	http.Get(srv.URL + "/healthz")
	loglize.CaptureMessage("outside")
	loglize.Flush(5 * time.Second)

	txs := map[string]map[string]any{}
	for _, tx := range ingest.Items("transaction") {
		txs[tx["transaction"].(string)] = tx
	}
	if len(txs) != 2 {
		t.Fatalf("transactions %v", txs)
	}
	tx := txs["GET /orders/{id}"]
	if get(tx, "contexts", "trace", "trace_id") != tid || get(tx, "contexts", "trace", "parent_span_id") != sid ||
		get(tx, "contexts", "trace", "data", "http.response.status_code") != 201.0 || get(tx, "transaction_info", "source") != "route" {
		t.Fatalf("tx %v", tx)
	}
	if h := get(tx, "request", "headers"); strings.Contains(fmt.Sprint(h), "Bearer") {
		t.Fatalf("authorization header sent: %v", h)
	}
	spans := tx["spans"].([]any)
	child := spans[0].(map[string]any)
	if child["op"] != "http.client" || child["status"] != "unavailable" {
		t.Fatalf("child %v", child)
	}
	if downstream.Get("traceparent") != "00-"+tid+"-"+child["span_id"].(string)+"-01" ||
		!strings.Contains(downstream.Get("baggage"), "loglize-") {
		t.Fatalf("downstream headers %v", downstream)
	}
	if get(txs["GET /boom"], "contexts", "trace", "status") != "internal_error" {
		t.Fatalf("boom tx %v", txs["GET /boom"])
	}
	var panicEvent, outside map[string]any
	for _, e := range ingest.Items("event") {
		if e["message"] != nil {
			outside = e
		} else {
			panicEvent = e
		}
	}
	v := panicEvent["exception"].(map[string]any)["values"].([]any)[0].(map[string]any)
	if v["value"] != "view failed" || get(v, "mechanism", "handled") != false || panicEvent["transaction"] != "GET /boom" {
		t.Fatalf("panic event %v", panicEvent)
	}
	if get(outside, "tags", "handled") != nil {
		t.Fatal("request scope leaked into the process scope")
	}
	sessions := ingest.Items("sessions")
	if len(sessions) == 0 {
		loglize.Flush(time.Second)
	}
}
