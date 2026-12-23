// Command externalevents demonstrates single external events, repeated typed
// event channels, cross-instance durable SendEvent, and an expected timeout.
//
//	export DTS_CONNECTION_STRING="Endpoint=http://localhost:8080;TaskHub=default;Authentication=None"
//	printf 'Taylor\n' | go run ./samples/externalevents
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"reflect"
	"time"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/sqlite"
	"github.com/dapr/durabletask-go/task"
)

const (
	sampleHostTimeout = 5 * time.Minute
	nameEventTimeout  = 30 * time.Second
)

type checkpointEvent struct {
	Index int    `json:"index"`
	Label string `json:"label"`
}

type signalEvent struct {
	From    string `json:"from"`
	Message string `json:"message"`
}

type forwardInput struct {
	Target api.InstanceID `json:"target"`
	Signal signalEvent    `json:"signal"`
}

func main() {
	// Create a new task registry and add the workflow and activities
	r := task.NewTaskRegistry()
	r.AddWorkflow(ExternalEventWorkflow)

	// Init the client
	ctx := context.Background()
	client, worker, err := Init(ctx, r)
	if err != nil {
		log.Fatalf("Failed to initialize the client: %v", err)
	}
	defer worker.Shutdown(ctx)

	// Start a new workflow
	id, err := client.ScheduleNewWorkflow(ctx, "ExternalEventWorkflow")
	if err != nil {
		log.Fatalf("Failed to schedule new workflow: %v", err)
	}
	metadata, err := client.WaitForWorkflowStart(ctx, id)
	if err != nil {
		log.Fatalf("Failed to wait for workflow to start: %v", err)
	}

	// Prompt the user for their name and send that to the workflow
	go func() {
		fmt.Println("Enter your first name: ")
		var nameInput string
		fmt.Scanln(&nameInput)
		if err = client.RaiseEvent(ctx, id, "Name", api.WithEventPayload(nameInput)); err != nil {
			log.Fatalf("Failed to raise event: %v", err)
		}
	}()

	// After the workflow receives the event, it should complete on its own
	metadata, err = client.WaitForWorkflowCompletion(ctx, id)
	if err != nil {
		log.Fatalf("Failed to wait for workflow to complete: %v", err)
	}
	if metadata.FailureDetails != nil {
		log.Println("workflow failed:", metadata.FailureDetails.ErrorMessage)
	} else {
		log.Println("workflow completed:", metadata.Output)
	}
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
		return fmt.Errorf("failed to wait for timeout orchestration completion: %w", err)
	}
	if err := dtssample.RequireCompleted(metadata); err != nil {
		return err
	}
	var output string
	if err := metadata.ReadOutput(&output); err != nil {
		return fmt.Errorf("failed to decode timeout output: %w", err)
	}
	if output != "timeout-observed" {
		return fmt.Errorf("timeout output = %q, want timeout-observed", output)
	}
	return nil
}

// ExternalEventWorkflow is a workflow function that blocks for 30 seconds or
// until a "Name" event is sent to it.
func ExternalEventWorkflow(ctx *task.WorkflowContext) (any, error) {
	var nameInput string
	if err := ctx.WaitForSingleEvent("Name", nameEventTimeout).Await(&nameInput); err != nil {
		return nil, err
	}
	return fmt.Sprintf("Hello, %s!", nameInput), nil
}

// RepeatedEventChannelOrchestrator checks for stop requests between checkpoints.
// A pending checkpoint wait is not interrupted by a stop request.
func RepeatedEventChannelOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	var count int
	if err := ctx.GetInput(&count); err != nil {
		return nil, err
	}
	channel := task.NewEventChannel[checkpointEvent](ctx, "Checkpoint")
	stop := ctx.WaitForSingleEvent("Stop", -1)
	results := make([]string, 0, count)
	for range count {
		if task.IsCompleted(stop) {
			if err := stop.Await(nil); err != nil {
				return nil, err
			}
			break
		}
		event, err := channel.ReceiveErr(ctx)
		if err != nil {
			return nil, err
		}
		results = append(results, fmt.Sprintf("%02d:%s", event.Index, event.Label))
	}
	return results, nil
}

func CrossInstanceReceiverOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	return task.NewEventChannel[signalEvent](ctx, "Forwarded").Receive(ctx), nil
}

func CrossInstanceSenderOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	var input forwardInput
	if err := ctx.GetInput(&input); err != nil {
		return nil, err
	}
	if err := ctx.SendEvent(input.Target, "Forwarded", input.Signal); err != nil {
		return nil, err
	}
	if err := ctx.CreateTimer(100 * time.Millisecond).Await(nil); err != nil {
		return nil, err
	}
	return "sent", nil
}

func ExternalEventTimeoutOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	if err := ctx.WaitForSingleEvent("Never", time.Second).Await(nil); !errors.Is(err, task.ErrTaskCanceled) {
		if err == nil {
			return nil, errors.New("timeout event completed without timing out")
		}
		return nil, err
	}
	return "timeout-observed", nil
}
