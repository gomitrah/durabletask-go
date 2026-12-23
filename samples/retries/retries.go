// Command retries demonstrates deterministic activity retry policies against DTS.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/sqlite"
	"github.com/dapr/durabletask-go/task"
)

const (
	transientFailureType   api.ErrorType = "SampleTransientFailure"
	handlerStopFailureType api.ErrorType = "SampleHandlerStoppedFailure"
	nonRetriableType       api.ErrorType = "SampleNonRetriableFailure"
)

var attempts = &attemptStore{counts: make(map[string]int)}

func main() {
	// Create a new task registry and add the workflow and activities
	r := task.NewTaskRegistry()
	r.AddWorkflow(RetryActivityWorkflow)
	r.AddActivity(RandomFailActivity)

	// Init the client
	ctx := context.Background()
	client, worker, err := Init(ctx, r)
	if err != nil {
		log.Fatalf("Failed to initialize the client: %v", err)
	}
	defer worker.Shutdown(ctx)

	// Start a new workflow
	id, err := client.ScheduleNewWorkflow(ctx, RetryActivityWorkflow)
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
		log.Fatalf("Failed to encode result to JSON: %v", err)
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
	return nil, ctx.CallActivity("SampleControlledFailure",
		task.WithActivityInput(input),
		task.WithActivityRetryPolicy(sampleRetryPolicy()),
	).Await(nil)
}

func RetryActivityWorkflow(ctx *task.WorkflowContext) (any, error) {
	if err := ctx.CallActivity(RandomFailActivity, task.WithActivityRetryPolicy(&task.RetryPolicy{
		MaxAttempts:          10,
		InitialRetryInterval: 100 * time.Millisecond,
		BackoffCoefficient:   1,
		MaxRetryInterval:     100 * time.Millisecond,
		RetryTimeout:         10 * time.Second,
		Handle: func(ctx task.RetryContext) bool {
			return ctx.LastFailure.IsCausedBy(transientFailureType)
		},
	}
}

type failurePlan struct {
	Key                   string `json:"key"`
	Mode                  string `json:"mode,omitempty"`
	FailuresBeforeSuccess int    `json:"failuresBeforeSuccess,omitempty"`
}

type retryResult struct {
	Key      string `json:"key"`
	Attempts int    `json:"attempts"`
	Value    string `json:"value"`
}

func controlledFailureActivity(ctx task.ActivityContext) (any, error) {
	var input failurePlan
	if err := ctx.GetInput(&input); err != nil {
		return nil, err
	}
	attempt := attempts.Increment(input.Key)
	switch input.Mode {
	case "handler-stop":
		return nil, handlerStoppedError{key: input.Key}
	case "non-retriable":
		return nil, nonRetriableSampleError{key: input.Key}
	default:
		if attempt <= input.FailuresBeforeSuccess {
			return nil, fmt.Errorf("controlled attempt %d: %w", attempt, transientSampleError{key: input.Key, attempt: attempt})
		}
		return retryResult{Key: input.Key, Attempts: attempt, Value: "recovered"}, nil
	}
}

type attemptStore struct {
	mu     sync.Mutex
	counts map[string]int
}

func (s *attemptStore) Increment(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[key]++
	return s.counts[key]
}

func (s *attemptStore) Count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[key]
}

type transientSampleError struct {
	key     string
	attempt int
}

func (e transientSampleError) Error() string {
	return fmt.Sprintf("transient failure for %s on attempt %d", e.key, e.attempt)
}

func (e transientSampleError) DurableTaskErrorType() api.ErrorType {
	return transientFailureType
}

func (e transientSampleError) DurableTaskErrorProperties() map[string]any {
	return map[string]any{"key": e.key, "attempt": e.attempt}
}

type handlerStoppedError struct {
	key string
}

func (e handlerStoppedError) Error() string {
	return "handler-selected permanent failure for " + e.key
}

func (e handlerStoppedError) DurableTaskErrorType() api.ErrorType {
	return handlerStopFailureType
}

func (e handlerStoppedError) DurableTaskErrorProperties() map[string]any {
	return map[string]any{"category": "handler-stop", "key": e.key}
}

type nonRetriableSampleError struct {
	key string
}

func (e nonRetriableSampleError) Error() string {
	return "non-retriable validation failure for " + e.key
}

func (e nonRetriableSampleError) DurableTaskErrorType() api.ErrorType {
	return nonRetriableType
}

func (e nonRetriableSampleError) DurableTaskErrorProperties() map[string]any {
	return map[string]any{"category": "validation", "sample": "retries", "key": e.key}
}

func (e nonRetriableSampleError) NonRetriable() bool {
	return true
}

func failureChainContains(details *api.FailureDetails, errorType api.ErrorType) bool {
	return findFailure(details, errorType) != nil
}

func findFailure(details *api.FailureDetails, errorType api.ErrorType) *api.FailureDetails {
	for current := details; current != nil; current = current.InnerFailure {
		if current.ErrorType == errorType {
			return current
		}
	}
	return nil
}
