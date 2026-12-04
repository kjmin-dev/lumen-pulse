// Usage: go run . [plain|gzip|zstd]
//
// Exports a 3-level trace and two span-correlated logs with the official Go OTel SDK
// (otlptracehttp + otlploghttp, Protobuf) to $OTEL_EXPORTER_OTLP_ENDPOINT, then prints the
// span IDs as JSON for e2e/sdk/node/src/run.ts to verify.
//
// The Go exporters only offer gzip compression, so `zstd` mode keeps them uncompressed and
// hands them an http.Client whose RoundTripper zstd-compresses each request body the SDK
// produced and sets `Content-Encoding: zstd` before forwarding it.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

var (
	mu       sync.Mutex
	failures []string
)

func fail(s string) {
	mu.Lock()
	defer mu.Unlock()
	failures = append(failures, s)
	fmt.Fprintln(os.Stderr, "FAILURE:", s)
}

type checkedSpanExporter struct{ inner sdktrace.SpanExporter }

func (c checkedSpanExporter) ExportSpans(ctx context.Context, s []sdktrace.ReadOnlySpan) error {
	err := c.inner.ExportSpans(ctx, s)
	fmt.Fprintf(os.Stderr, "[traces] exported %d span(s): err=%v\n", len(s), err)
	if err != nil {
		fail("traces: " + err.Error())
	}
	return err
}
func (c checkedSpanExporter) Shutdown(ctx context.Context) error { return c.inner.Shutdown(ctx) }

type checkedLogExporter struct{ inner sdklog.Exporter }

func (c checkedLogExporter) Export(ctx context.Context, r []sdklog.Record) error {
	err := c.inner.Export(ctx, r)
	fmt.Fprintf(os.Stderr, "[logs] exported %d record(s): err=%v\n", len(r), err)
	if err != nil {
		fail("logs: " + err.Error())
	}
	return err
}
func (c checkedLogExporter) Shutdown(ctx context.Context) error   { return c.inner.Shutdown(ctx) }
func (c checkedLogExporter) ForceFlush(ctx context.Context) error { return c.inner.ForceFlush(ctx) }

// zstdTransport zstd-compresses every OTLP request body the SDK hands it and forwards the
// request with `Content-Encoding: zstd` and the compressed Content-Length.
type zstdTransport struct {
	base http.RoundTripper
	enc  *zstd.Encoder
	sent *atomic.Int64
}

func (t zstdTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return nil, fmt.Errorf("zstd transport: %s %s has no body", req.Method, req.URL)
	}
	if enc := req.Header.Get("Content-Encoding"); enc != "" {
		return nil, fmt.Errorf("zstd transport: body already encoded as %q", enc)
	}
	raw, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("zstd transport: read body: %w", err)
	}
	compressed := t.enc.EncodeAll(raw, nil)
	out := req.Clone(req.Context())
	out.Body = io.NopCloser(bytes.NewReader(compressed))
	out.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(compressed)), nil }
	out.ContentLength = int64(len(compressed))
	out.Header.Set("Content-Encoding", "zstd")
	t.sent.Add(1)
	fmt.Fprintf(os.Stderr, "[zstd] %s %d -> %d bytes\n", req.URL.Path, len(raw), len(compressed))
	return t.base.RoundTrip(out)
}

func must(err error, what string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", what, err)
		os.Exit(2)
	}
}

func main() {
	mode := "plain"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	service := "e2e-go"
	switch mode {
	case "plain":
	case "gzip", "zstd":
		service = "e2e-go-" + mode
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %s; expected plain, gzip, or zstd\n", mode)
		os.Exit(2)
	}
	ctx := context.Background()
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { fail("otel error handler: " + err.Error()) }))

	// The endpoint comes from OTEL_EXPORTER_OTLP_ENDPOINT (default http://localhost:4318).
	topts := []otlptracehttp.Option{otlptracehttp.WithInsecure()}
	lopts := []otlploghttp.Option{otlploghttp.WithInsecure()}
	var zstdRequests atomic.Int64
	switch mode {
	case "gzip":
		topts = append(topts, otlptracehttp.WithCompression(otlptracehttp.GzipCompression))
		lopts = append(lopts, otlploghttp.WithCompression(otlploghttp.GzipCompression))
	case "zstd":
		enc, err := zstd.NewWriter(nil)
		must(err, "zstd.NewWriter")
		client := &http.Client{
			Timeout:   10 * time.Second,
			Transport: zstdTransport{base: http.DefaultTransport, enc: enc, sent: &zstdRequests},
		}
		topts = append(topts, otlptracehttp.WithCompression(otlptracehttp.NoCompression), otlptracehttp.WithHTTPClient(client))
		lopts = append(lopts, otlploghttp.WithCompression(otlploghttp.NoCompression), otlploghttp.WithHTTPClient(client))
	}
	texp, err := otlptracehttp.New(ctx, topts...)
	must(err, "otlptracehttp.New")
	lexp, err := otlploghttp.New(ctx, lopts...)
	must(err, "otlploghttp.New")

	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(
		attribute.String("service.name", service), attribute.String("service.version", "1.2.3")))
	must(err, "resource")

	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(checkedSpanExporter{texp}))
	otel.SetTracerProvider(tp)
	lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(checkedLogExporter{lexp})))

	tracer := tp.Tracer("sdk-e2e", trace.WithInstrumentationVersion("0.0.1"))
	logger := lp.Logger("sdk-e2e", otellog.WithInstrumentationVersion("0.0.1"))

	rctx, root := tracer.Start(ctx, "GET /checkout", trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(
		attribute.String("http.request.method", "GET"), attribute.Int("http.response.status_code", 200),
		attribute.Bool("e2e.flag", true), attribute.Float64("e2e.ratio", 0.75),
		attribute.StringSlice("e2e.tags", []string{"alpha", "beta", "gamma"})))
	time.Sleep(15 * time.Millisecond)
	cctx, child := tracer.Start(rctx, "call payments", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String("peer.service", "payments"), attribute.Int("e2e.retries", 3),
		attribute.Bool("e2e.cached", false), attribute.Float64("e2e.latency_budget", 12.5)))
	child.AddEvent("retrying", trace.WithAttributes(attribute.Int("e2e.attempt", 2), attribute.String("e2e.reason", "timeout")))

	var rec otellog.Record
	rec.SetTimestamp(time.Now())
	rec.SetSeverity(otellog.SeverityWarn)
	rec.SetSeverityText("WARN")
	rec.SetBody(attribute.StringValue(fmt.Sprintf("payment call slow (%s)", service)))
	rec.AddAttributes(attribute.String("e2e.order_id", "ord-42"), attribute.Float64("e2e.amount", 19.99), attribute.Int("e2e.items", 3))
	logger.Emit(cctx, rec)

	// Second record with no explicit Timestamp: the SDK only sets ObservedTimestamp
	// (time_unix_nano = 0 on the wire), which is what many log bridges produce.
	var rec2 otellog.Record
	rec2.SetSeverity(otellog.SeverityWarn)
	rec2.SetSeverityText("WARN")
	rec2.SetBody(attribute.StringValue("observed-timestamp-only record"))
	logger.Emit(cctx, rec2)

	time.Sleep(10 * time.Millisecond)
	_, gc := tracer.Start(cctx, "validate card", trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(
		attribute.String("e2e.card_brand", "visa")))
	time.Sleep(5 * time.Millisecond)
	gc.SetStatus(codes.Error, "card declined")
	gc.End()
	child.End()
	root.End()

	if err := tp.ForceFlush(ctx); err != nil {
		fail("tp.ForceFlush: " + err.Error())
	}
	if err := lp.ForceFlush(ctx); err != nil {
		fail("lp.ForceFlush: " + err.Error())
	}
	if err := tp.Shutdown(ctx); err != nil {
		fail("tp.Shutdown: " + err.Error())
	}
	if err := lp.Shutdown(ctx); err != nil {
		fail("lp.Shutdown: " + err.Error())
	}

	// Traces and logs each go out in at least one request through the zstd transport.
	if mode == "zstd" && zstdRequests.Load() < 2 {
		fail(fmt.Sprintf("zstd transport saw %d request(s), expected at least 2", zstdRequests.Load()))
	}

	out, _ := json.Marshal(map[string]any{"expectLogs": 2,
		"service": service, "traceId": root.SpanContext().TraceID().String(),
		"root": root.SpanContext().SpanID().String(), "child": child.SpanContext().SpanID().String(),
		"grandchild": gc.SpanContext().SpanID().String(),
	})
	fmt.Println(string(out))
	if len(failures) > 0 {
		os.Exit(1)
	}
}
