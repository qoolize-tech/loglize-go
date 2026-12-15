# Loglize SDK for Go

Errors, panics, tracing, structured logs, metrics and cron monitors for Go programs, sent to
[Loglize](https://loglize.qonnecthub.com).

```bash
go get github.com/qoolize-tech/loglize-go
```

```go
import "github.com/qoolize-tech/loglize-go"

func main() {
	err := loglize.Init(loglize.ClientOptions{
		Dsn:              "https://<key>@<ingest-host>/<project-id>", // or LOGLIZE_DSN
		Release:          "shop-api@1.4.2",                          // or LOGLIZE_RELEASE; default: the VCS revision
		Environment:      "production",                              // or LOGLIZE_ENVIRONMENT
		TracesSampleRate: 0.2,                                       // 20% of requests traced; 0 = off
		EnableLogs:       true,                                      // structured logs to Loglize Logs
	})
	if err != nil {
		log.Fatal(err)
	}
	defer loglize.Flush(2 * time.Second)
}
```

Go 1.23 or newer. No dependencies.

## Errors and panics

```go
if err := charge(order); err != nil {
	loglize.CaptureException(err) // wrapped causes (%w, errors.Join) are reported as a chain
}

defer func() {
	if r := recover(); r != nil {
		loglize.Recover(r)
		panic(r)
	}
}()
```

Context that travels with every event:

```go
loglize.SetUser(loglize.User{ID: user.ID})
loglize.SetTag("tenant", "acme")
loglize.AddBreadcrumb(loglize.Breadcrumb{Category: "cart", Message: "coupon applied"})
loglize.WithScope(func(s *loglize.Scope) { s.SetTag("job", "import"); loglize.CaptureMessage("import finished") })
```

## net/http

```go
import "github.com/qoolize-tech/loglize-go/loglizehttp"

http.ListenAndServe(":8080", loglizehttp.Handler(mux))
client := &http.Client{Transport: loglizehttp.Transport(nil)}
```

Each request gets its own hub (scope), continues the caller's trace from the W3C `traceparent` header, becomes a
transaction named by its `ServeMux` route, and reports panics. In handlers use
`loglize.GetHubFromContext(r.Context())` and pass `r.Context()` down. Outgoing requests made with the transport and the
request's context get a span and the trace headers.

## Tracing

```go
span := loglize.StartSpan(ctx, "db.query", loglize.WithName("SELECT orders"))
defer span.Finish()
ctx = span.Context()

tx := loglize.StartTransaction(context.Background(), "nightly import") // outside a request
defer tx.Finish()
```

## Logs and metrics

```go
loglize.Logs(ctx).Info("order %d paid", order.ID)
loglize.Logs(ctx).Errorw("provider timeout", loglize.Attrs{"provider": "stripe"})

loglize.Count(ctx, "checkout.completed", 1)
loglize.Distribution(ctx, "checkout.duration", 182, loglize.WithUnit("millisecond"))
```

`log/slog`: `slog.New(loglizeslog.NewHandler(loglizeslog.Options{Next: slog.NewJSONHandler(os.Stdout, nil)}))`.
Records go to Loglize Logs, errors become events, the rest breadcrumbs.

## Cron monitors

```go
loglize.WithMonitor("nightly-billing",
	&loglize.MonitorConfig{Schedule: loglize.CrontabSchedule("0 3 * * *")},
	func() error { return bill(ctx) })
```

Loglize alerts when a run fails, runs too long, or does not start on time.

## Options

| Option | Default | |
|---|---|---|
| `SampleRate` | `1` | Share of errors sent |
| `TracesSampleRate` / `TracesSampler` | off | Share of traces sent, or a function deciding per trace |
| `BeforeSend`, `BeforeSendTransaction`, `BeforeBreadcrumb`, `BeforeSendLog` | — | Change or drop (return `nil`) |
| `SendDefaultPII` | `false` | Send IP addresses and cookies |
| `IgnoreErrors` | — | Substrings of error messages or type names never reported |
| `InAppInclude` / `InAppExclude` | main module | Package prefixes that are (not) your code |
| `MaxBreadcrumbs` | `100` | |
| `Debug` | `false` | The SDK's own log lines on stderr |

## License

MIT
