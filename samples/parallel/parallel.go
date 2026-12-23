// Command parallel demonstrates deterministic fan-out/fan-in with WhenAll and
// a timer-controlled race with WhenAny.
//
//	export DTS_CONNECTION_STRING="Endpoint=http://localhost:8080;TaskHub=default;Authentication=None"
//	go run ./samples/parallel
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"reflect"
	"time"

	"github.com/google/uuid"

	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/sqlite"
	"github.com/dapr/durabletask-go/task"
)

type parallelInput struct {
	Devices []deviceUpdate `json:"devices"`
}

type deviceUpdate struct {
	DeviceID       string `json:"deviceId"`
	TargetVersion  int    `json:"targetVersion"`
	ExpectedToFail bool   `json:"expectedToFail,omitempty"`
}

type deviceResult struct {
	DeviceID       string `json:"deviceId"`
	AppliedVersion int    `json:"appliedVersion"`
	Status         string `json:"status"`
}

type parallelSummary struct {
	RaceWinner string         `json:"raceWinner"`
	Total      int            `json:"total"`
	Updated    []string       `json:"updated"`
	Failed     []string       `json:"failed"`
	Results    []deviceResult `json:"results"`
}

func main() {
	// Create a new task registry and add the workflow and activities
	r := task.NewTaskRegistry()
	r.AddWorkflow(UpdateDevicesWorkflow)
	r.AddActivity(GetDevicesToUpdate)
	r.AddActivity(UpdateDevice)

	// Init the client
	ctx := context.Background()
	client, worker, err := Init(ctx, r)
	if err != nil {
		log.Fatalf("Failed to initialize the client: %v", err)
	}
	defer worker.Shutdown(ctx)

	// Start a new workflow
	id, err := client.ScheduleNewWorkflow(ctx, UpdateDevicesWorkflow)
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
		return fmt.Errorf("failed to wait for parallel orchestration: %w", err)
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

// UpdateDevicesWorkflow is a workflow that runs activities in parallel
func UpdateDevicesWorkflow(ctx *task.WorkflowContext) (any, error) {
	// Get a dynamic list of devices to perform updates on
	var devices []string
	if err := ctx.CallActivity(GetDevicesToUpdate).Await(&devices); err != nil {
		return nil, err
	}

	fastTimer := ctx.CreateTimer(time.Second)
	slowTimerCtx, cancelSlowTimer := ctx.WithCancel()
	slowTimer := slowTimerCtx.CreateTimer(3 * time.Second)
	raceWinner := "slow-timer"
	if ctx.WhenAny(fastTimer, slowTimer) == fastTimer {
		raceWinner = "fast-timer"
		cancelSlowTimer()
	}

	tasks := make([]task.Task, len(input.Devices))
	for i, device := range input.Devices {
		tasks[i] = ctx.CallActivity("UpdateDevice", task.WithActivityInput(device))
	}

	// Now that all are started, wait for them to complete and then return the success rate
	successCount := 0
	for _, task := range tasks {
		var succeeded bool
		if err := task.Await(&succeeded); err == nil && succeeded {
			successCount++
		}
	}

	return float32(successCount) / float32(len(devices)), nil
}

// GetDevicesToUpdate is an activity that returns a list of random device IDs to a workflow.
func GetDevicesToUpdate(task.ActivityContext) (any, error) {
	// Return a fake list of device IDs
	const deviceCount = 10
	deviceIDs := make([]string, deviceCount)
	for i := 0; i < deviceCount; i++ {
		deviceIDs[i] = uuid.NewString()
	}
	return summary, nil
}

// UpdateDevice is deterministic: the expected failure is part of the activity
// input rather than a random or host-clock result.
func UpdateDevice(ctx task.ActivityContext) (any, error) {
	var input deviceUpdate
	if err := ctx.GetInput(&input); err != nil {
		return nil, err
	}
	if input.ExpectedToFail {
		return deviceResult{DeviceID: input.DeviceID, Status: "blocked-by-policy"}, nil
	}
	return deviceResult{
		DeviceID:       input.DeviceID,
		AppliedVersion: input.TargetVersion,
		Status:         "updated",
	}, nil
}
