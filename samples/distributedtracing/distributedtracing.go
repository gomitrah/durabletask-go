// Command distributedtracing exports replay-aware DTS worker and client spans
// alongside application spans to a real OTLP/HTTP collector.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"

	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/sqlite"
	"github.com/dapr/durabletask-go/task"
)

var tracer = otel.Tracer("distributedtracing-example")

func main() {
	// Tracing can be configured independently of the workflow code.
	tp, err := ConfigureZipkinTracing()
	if err != nil {
		return fmt.Errorf("create worker: %w", err)
	}
	if err := worker.Start(ctx); err != nil {
		return fmt.Errorf("start worker: %w", err)
	}
	shutdownWorker := func() error {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer shutdownCancel()
		return worker.Shutdown(shutdownCtx)
	}
	var ownedIDs []api.InstanceID
	cleanupDone := false
	defer func() {
		if !cleanupDone {
			err = errors.Join(err, dtssample.Cleanup(managementClient, ownedIDs...), shutdownWorker())
		}
	}()

	// Create a new task registry and add the workflow and activities
	r := task.NewTaskRegistry()
	r.AddWorkflow(DistributedTraceSampleWorkflow)
	r.AddActivity(DoWorkActivity)
	r.AddActivity(CallHttpEndpointActivity)

	// Init the client
	ctx := context.Background()
	client, worker, err := Init(ctx, r)
	if err != nil {
		return fmt.Errorf("wait for orchestration: %w", err)
	}
	if err := dtssample.RequireCompleted(metadata); err != nil {
		return err
	}
	defer worker.Shutdown(ctx)

	// Start a new workflow
	id, err := client.ScheduleNewWorkflow(ctx, DistributedTraceSampleWorkflow)
	if err != nil {
		log.Fatalf("Failed to schedule new workflow: %v", err)
	}

	// Wait for the workflow to complete
	metadata, err := client.WaitForWorkflowCompletion(ctx, id)
	if err != nil {
		log.Fatalf("Failed to wait for workflow to complete: %v", err)
	}

	// Print the results
	metadataEnc, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return fmt.Errorf("encode result to JSON: %w", err)
	}
	log.Printf("Workflow completed: %v", string(metadataEnc))
}

// Init creates and initializes an in-memory client and worker pair with default configuration.
func Init(ctx context.Context, r *task.TaskRegistry) (backend.TaskHubClient, backend.TaskHubWorker, error) {
	logger := backend.DefaultLogger()

	// Create an executor
	executor := task.NewTaskExecutor(r)

	// Create a new backend
	// Use the in-memory sqlite provider by specifying ""
	be := sqlite.NewSqliteBackend(sqlite.NewSqliteOptions(""), logger)
	workflowWorker := backend.NewWorkflowWorker(backend.WorkflowWorkerOptions{
		Backend:  be,
		Executor: executor,
		Logger:   logger,
	})
	activityWorker := backend.NewActivityTaskWorker(be, executor, logger)
	taskHubWorker := backend.NewTaskHubWorker(be, workflowWorker, activityWorker, logger)

	// Start the worker
	err := taskHubWorker.Start(ctx)
	if err != nil {
		return nil, nil, err
	}

	// Get the client to the backend
	taskHubClient := backend.NewTaskHubClient(be)

	return taskHubClient, taskHubWorker, nil
}

func ConfigureOTLPTracing(ctx context.Context) (*sdktrace.TracerProvider, error) {
	options := []otlptracehttp.Option{otlptracehttp.WithTimeout(10 * time.Second)}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		options = append(options, otlptracehttp.WithEndpointURL("http://localhost:4318/v1/traces"))
	}
	exp, err := otlptracehttp.New(ctx, options...)
	if err != nil {
		return nil, err
	}
	// OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES override the service name.
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName("distributedtracing-sample")),
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
	)
	if err != nil {
		return nil, errors.Join(err, exp.Shutdown(ctx))
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(sdktrace.NewBatchSpanProcessor(exp)),
		tracing.WithIDGenerator(nil),
		tracing.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return tp, nil
}

// DistributedTraceSampleWorkflow is a simple workflow that's intended to generate
// distributed trace output to the configured exporter (e.g. zipkin).
func DistributedTraceSampleWorkflow(ctx *task.WorkflowContext) (any, error) {
	if err := ctx.CallActivity(DoWorkActivity, task.WithActivityInput(1*time.Second)).Await(nil); err != nil {
		return nil, err
	}
	if err := ctx.CreateTimer(100 * time.Millisecond).Await(nil); err != nil {
		return nil, err
	}
	if err := ctx.CallActivity("CallHttpEndpointActivity", task.WithActivityInput(targetURL)).Await(nil); err != nil {
		return nil, err
	}
	return "trace-complete", nil
}

func DoWorkActivity(ctx task.ActivityContext) (any, error) {
	var duration time.Duration
	if err := ctx.GetInput(&duration); err != nil {
		return nil, err
	}

	_, childSpan := tracer.Start(ctx.Context(), "activity-subwork")
	// Simulate doing some sub work
	select {
	case <-time.After(2 * time.Second):
		// Ok
	case <-ctx.Context().Done():
		return nil, ctx.Context().Err()
	}
	childSpan.End()

	// Simulate doing work
	select {
	case <-time.After(duration):
	case <-ctx.Context().Done():
		return nil, ctx.Context().Err()
	}
	return "worked", nil
}

func CallHttpEndpointActivity(ctx task.ActivityContext) (any, error) {
	var targetURL string
	if err := ctx.GetInput(&targetURL); err != nil {
		return nil, err
	}
	if err := callLocalTarget(ctx.Context(), targetURL); err != nil {
		return nil, err
	}
	return "called", nil
}

func callLocalTarget(ctx context.Context, targetURL string) (err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("local target returned %s", resp.Status)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if string(body) != "ok" {
		return fmt.Errorf("local target body=%q, want ok", body)
	}
	return nil
}

func requireHistoryTraceContext(events []*api.HistoryEvent, traceID string) error {
	if traceID == "" {
		return errors.New("caller trace ID is empty")
	}
	var sawStarted, sawActivity bool
	for _, event := range events {
		if event == nil {
			continue
		}
		if event.ExecutionStarted != nil && event.ExecutionStarted.ParentTraceContext != nil {
			sawStarted = sawStarted || strings.Contains(event.ExecutionStarted.ParentTraceContext.TraceParent, traceID)
		}
		if event.TaskScheduled != nil && event.TaskScheduled.Name == "CallHttpEndpointActivity" &&
			event.TaskScheduled.ParentTraceContext != nil {
			sawActivity = sawActivity || strings.Contains(event.TaskScheduled.ParentTraceContext.TraceParent, traceID)
		}
	}
	if !sawStarted || !sawActivity {
		return fmt.Errorf("history trace context missing caller trace: started=%v activity=%v", sawStarted, sawActivity)
	}
	return nil
}

// expectedSpan is a span the collector must receive. An unspecified kind
// matches any kind.
type expectedSpan struct {
	name string
	kind oteltrace.SpanKind
}

func (s expectedSpan) String() string {
	if s.kind == oteltrace.SpanKindUnspecified {
		return s.name
	}
	return s.name + " (" + s.kind.String() + ")"
}

func waitForCollectorReceipt(ctx context.Context, path string, traceID string, expected []expectedSpan) error {
	var lastErr error
	var missing []string
	for {
		body, err := os.ReadFile(path)
		if err == nil {
			missing, lastErr = missingSpansForTrace(string(body), traceID, expected)
			if lastErr == nil && len(missing) == 0 {
				return nil
			}
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("collector trace file %s could not be verified: %w", path, lastErr)
			}
			return fmt.Errorf("collector trace file %s did not contain trace %s spans %v; missing %v: %w",
				path, traceID, expected, missing, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func traceFileContains(body, traceID string, expected []expectedSpan) bool {
	missing, err := missingSpansForTrace(body, traceID, expected)
	return err == nil && len(missing) == 0
}

func missingSpansForTrace(body, traceID string, expected []expectedSpan) ([]string, error) {
	spans, err := traceSpansFromCollectorFile(body)
	var missing []string
	for _, want := range expected {
		found := false
		for _, span := range spans {
			if strings.EqualFold(span.traceID, traceID) && span.name == want.name &&
				(want.kind == oteltrace.SpanKindUnspecified || span.kind == want.kind) {
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, want.String())
		}
	}
	return missing, err
}

type collectedSpan struct {
	traceID string
	name    string
	kind    oteltrace.SpanKind
}

func traceSpansFromCollectorFile(body string) ([]collectedSpan, error) {
	decoder := json.NewDecoder(strings.NewReader(body))
	var spans []collectedSpan
	for {
		var value any
		err := decoder.Decode(&value)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		collectSpans(value, &spans)
	}
	return spans, nil
}

func collectSpans(value any, spans *[]collectedSpan) {
	switch typed := value.(type) {
	case map[string]any:
		traceID := stringField(typed, "traceId", "traceID", "trace_id")
		name := stringField(typed, "name")
		if traceID != "" && name != "" {
			*spans = append(*spans, collectedSpan{traceID: traceID, name: name, kind: spanKind(typed["kind"])})
		}
		for _, child := range typed {
			collectSpans(child, spans)
		}
	case []any:
		for _, child := range typed {
			collectSpans(child, spans)
		}
	}
}

// spanKind decodes an OTLP JSON span kind, which is an enum number such as 2
// or, from some encoders, an enum name such as "SPAN_KIND_SERVER". OTLP and
// the OpenTelemetry Go API number span kinds the same way.
func spanKind(value any) oteltrace.SpanKind {
	switch typed := value.(type) {
	case float64:
		return oteltrace.SpanKind(typed)
	case string:
		switch typed {
		case "SPAN_KIND_INTERNAL":
			return oteltrace.SpanKindInternal
		case "SPAN_KIND_SERVER":
			return oteltrace.SpanKindServer
		case "SPAN_KIND_CLIENT":
			return oteltrace.SpanKindClient
		case "SPAN_KIND_PRODUCER":
			return oteltrace.SpanKindProducer
		case "SPAN_KIND_CONSUMER":
			return oteltrace.SpanKindConsumer
		}
	}
	return oteltrace.SpanKindUnspecified
}

func stringField(fields map[string]any, names ...string) string {
	for _, name := range names {
		value, ok := fields[name].(string)
		if ok {
			return value
		}
	}
	return ""
}
