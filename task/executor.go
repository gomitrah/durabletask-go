package task

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
)

type taskExecutor struct {
	Registry *TaskRegistry
	logger   backend.Logger
}

// NewTaskExecutor returns a [backend.Executor] implementation that executes workflow and activity functions in-memory.
func NewTaskExecutor(registry *TaskRegistry) backend.Executor {
	return NewTaskExecutorWithLogger(registry, backend.DefaultLogger())
}

// NewTaskExecutorWithLogger is NewTaskExecutor with a caller-supplied logger
// used for replay diagnostics.
func NewTaskExecutorWithLogger(registry *TaskRegistry, logger backend.Logger) backend.Executor {
	if logger == nil {
		logger = backend.DefaultLogger()
	}
	return &taskExecutor{
		Registry: registry,
		logger:   logger,
	}
}

// ExecuteActivity implements backend.Executor and executes an activity function in the current goroutine.
func (te *taskExecutor) ExecuteActivity(ctx context.Context, id api.InstanceID, e *protos.HistoryEvent, opts backend.ExecuteOptions) (response *protos.HistoryEvent, err error) {
	ts := e.GetTaskScheduled()
	if ts == nil {
		// No clean way to deal with this other than to abandon it
		return nil, fmt.Errorf("unexpected event type for ExecuteActivity: %v", e.EventType)
	}
	invoker, ok := te.Registry.getActivity(ts.Name)
	if !ok {
		// try the wildcard match
		invoker, ok = te.Registry.getActivity("*")
		if !ok {
			return &protos.HistoryEvent{
				EventId:   -1,
				Timestamp: timestamppb.Now(),
				EventType: &protos.HistoryEvent_TaskFailed{
					TaskFailed: &protos.TaskFailedEvent{
						TaskScheduledId: e.EventId,
						TaskExecutionId: ts.GetTaskExecutionId(),
						FailureDetails: &protos.TaskFailureDetails{
							ErrorType:    "TaskActivityNotRegistered",
							ErrorMessage: fmt.Sprintf("no task activity named '%s' was registered", ts.Name),
						},
					},
				},
			}, nil
		}
	}
	ph, err := api.PropagatedHistoryFromProto(opts.PropagatedHistory)
	if err != nil {
		return &protos.HistoryEvent{
			EventId:   -1,
			Timestamp: timestamppb.Now(),
			EventType: &protos.HistoryEvent_TaskFailed{
				TaskFailed: &protos.TaskFailedEvent{
					TaskScheduledId: e.EventId,
					TaskExecutionId: ts.GetTaskExecutionId(),
					FailureDetails: &protos.TaskFailureDetails{
						ErrorType:    "InvalidPropagatedHistory",
						ErrorMessage: err.Error(),
					},
				},
			},
		}, nil
	}
	activityCtx := newTaskActivityContext(ctx, e.EventId, ts, ph)

	// Recovery must not re-enter application failure providers or panic causes.
	defer func() {
		panicVal := recover()
		if panicVal != nil {
			response = &protos.HistoryEvent{
				EventId:   -1,
				Timestamp: timestamppb.Now(),
				EventType: &protos.HistoryEvent_TaskFailed{
					TaskFailed: &protos.TaskFailedEvent{
						TaskScheduledId: e.EventId,
						FailureDetails: &protos.TaskFailureDetails{
							ErrorType:    "TaskActivityPanic",
							ErrorMessage: fmt.Sprintf("panic: %v", panicVal),
						},
					},
				},
			}
		}
	}()

	result, err := invoker(activityCtx)
	if err != nil {
		return &protos.HistoryEvent{
			EventId:   -1,
			Timestamp: timestamppb.Now(),
			EventType: &protos.HistoryEvent_TaskFailed{
				TaskFailed: &protos.TaskFailedEvent{
					TaskScheduledId: e.EventId,
					TaskExecutionId: ts.GetTaskExecutionId(),
					FailureDetails: &protos.TaskFailureDetails{
						ErrorType:    fmt.Sprintf("%T", err),
						ErrorMessage: fmt.Sprintf("%+v", err),
					},
				},
			},
		}, nil
	}

	bytes, err := marshalData(te.converter, result)
	if err != nil {
		return &protos.HistoryEvent{
			EventId:   -1,
			Timestamp: timestamppb.Now(),
			EventType: &protos.HistoryEvent_TaskFailed{
				TaskFailed: &protos.TaskFailedEvent{
					TaskScheduledId: e.EventId,
					TaskExecutionId: ts.GetTaskExecutionId(),
					FailureDetails: &protos.TaskFailureDetails{
						ErrorType:    fmt.Sprintf("%T", err),
						ErrorMessage: fmt.Sprintf("%+v", err),
					},
				},
			},
		}, nil
	}
	var rawResult *wrapperspb.StringValue
	if len(bytes) > 0 {
		rawResult = wrapperspb.String(string(bytes))
	}
	return &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TaskCompleted{
			TaskCompleted: &protos.TaskCompletedEvent{
				TaskScheduledId: e.EventId,
				TaskExecutionId: ts.GetTaskExecutionId(),
				Result:          rawResult,
			},
		},
	}, nil
}

// ExecuteWorkflow implements backend.Executor and executes a workflow function in the current goroutine.
func (te *taskExecutor) ExecuteWorkflow(ctx context.Context, id api.InstanceID, oldEvents []*protos.HistoryEvent, newEvents []*protos.HistoryEvent, opts backend.ExecuteOptions) (*protos.WorkflowResponse, error) {
	workflowCtx := NewWorkflowContext(te.Registry, id, oldEvents, newEvents)
	workflowCtx.SetLogger(te.logger)

	if opts.PropagatedHistory != nil {
		ph, err := api.PropagatedHistoryFromProto(opts.PropagatedHistory)
		if err != nil {
			return nil, fmt.Errorf("invalid propagated history: %w", err)
		}
		workflowCtx.SetPropagatedHistory(ph)
	}

	actions := workflowCtx.start()

	response := &protos.WorkflowResponse{
		InstanceId:   string(id),
		Actions:      actions,
		CustomStatus: wrapperspb.String(workflowCtx.customStatus),
	}

	if len(workflowCtx.encounteredPatches) > 0 {
		if response.Version == nil {
			response.Version = new(protos.WorkflowVersion)
		}
		response.Version.Patches = workflowCtx.encounteredPatches
	}
	if workflowCtx.VersionName != nil {
		if response.Version == nil {
			response.Version = new(protos.WorkflowVersion)
		}
		response.Version.Name = workflowCtx.VersionName
	}

	return response, nil
}

func validateEntityParameters(parameters *protos.OrchestratorEntityParameters) (bool, error) {
	if parameters == nil {
		return false, nil
	}
	window := parameters.EntityMessageReorderWindow
	if window == nil {
		return false, &unsupportedEntityParametersError{
			message: "entity message reorder window must be specified",
		}
	}
	if err := window.CheckValid(); err != nil {
		return false, &unsupportedEntityParametersError{
			message: fmt.Sprintf("invalid entity message reorder window: %v", err),
		}
	}
	duration := window.AsDuration()
	switch {
	case duration < 0:
		return false, &unsupportedEntityParametersError{
			message: "entity message reorder window must not be negative",
		}
	case duration > 0:
		return false, &unsupportedEntityParametersError{
			message: "positive entity message reorder windows are not supported by the DTS protocol",
		}
	default:
		return true, nil
	}
}

// ExecuteEntity executes an entity batch in the current goroutine.
func (te *taskExecutor) ExecuteEntity(
	ctx context.Context,
	req *protos.EntityBatchRequest,
) (result *protos.EntityBatchResult, err error) {
	if req == nil {
		return nil, fmt.Errorf("entity batch request must not be nil")
	}
	entityID, err := api.EntityIDFromString(req.InstanceId)
	if err != nil {
		return nil, fmt.Errorf("invalid entity instance ID: %w", err)
	}
	factory, ok := te.Registry.getEntityFactory(entityID.Name)
	if !ok {
		result := &protos.EntityBatchResult{
			EntityState: req.EntityState,
			Results:     make([]*protos.OperationResult, 0, len(req.Operations)),
		}
		for range req.Operations {
			now := time.Now().UTC()
			failureResult := entityOperationFailure(
				newTaskNotRegisteredError(
					entityTaskNotFoundErrorType,
					entityID.Name,
					"",
				),
				now,
				now,
				te.errorProperties,
			)
			result.Results = append(result.Results, failureResult)
		}
		return result, nil
	}
	batch, err := factory(EntityFactoryContext{Context: ctx, ID: entityID})
	if err != nil {
		return nil, fmt.Errorf("failed to create entity %q: %w", entityID.Name, err)
	}
	if batch.Close != nil {
		defer func() {
			if closeErr := batch.Close(ctx); closeErr != nil {
				result = nil
				err = fmt.Errorf("failed to close entity batch %q: %w", entityID.Name, closeErr)
			}
		}()
	}
	if batch.Entity == nil {
		return nil, fmt.Errorf("entity factory %q returned a nil implementation", entityID.Name)
	}

	var state entityState
	if req.EntityState != nil {
		state = entityState{value: []byte(req.EntityState.Value), hasValue: true}
	}
	result = &protos.EntityBatchResult{
		Results: make([]*protos.OperationResult, 0, len(req.Operations)),
		Actions: make([]*protos.OperationAction, 0),
	}
	nextActionID := int32(0)
	for i, operation := range req.Operations {
		if operation == nil {
			result.Results = append(result.Results, entityOperationFailure(
				fmt.Errorf("entity operation request must not be nil"),
				time.Now().UTC(),
				time.Now().UTC(),
				te.errorProperties,
			))
			continue
		}
		startedAt := time.Now().UTC()
		isSignal := req.Properties[helpers.EntitySignalProperty(operation.RequestId)].GetBoolValue()
		span := dttrace.EntityOperationSpan(ctx, i, operation.RequestId)
		operationCtx := te.newEntityContext(
			ctx, entityID, operation, state, nextActionID, startedAt, isSignal, span)
		output, operationErr := invokeEntity(batch.Entity, operationCtx)
		endedAt := time.Now().UTC()

		var rawResult *wrapperspb.StringValue
		if operationErr == nil && !isNilEntityValue(output) {
			bytes, marshalErr := marshalData(te.converter, output)
			if marshalErr != nil {
				operationErr = fmt.Errorf("failed to marshal entity result: %w", marshalErr)
			} else if len(bytes) > 0 {
				rawResult = wrapperspb.String(string(bytes))
			}
		}

		if operationErr != nil {
			result.Results = append(result.Results, entityOperationFailure(
				operationErr,
				startedAt,
				endedAt,
				te.errorProperties,
			))
			continue
		}

		state = operationCtx.state
		nextActionID = operationCtx.actionIDSeq
		result.Actions = append(result.Actions, operationCtx.actions...)
		result.Results = append(result.Results, &protos.OperationResult{
			ResultType: &protos.OperationResult_Success{
				Success: &protos.OperationResultSuccess{
					Result:       rawResult,
					StartTimeUtc: timestamppb.New(startedAt),
					EndTimeUtc:   timestamppb.New(endedAt),
				},
			},
		})
	}

	if state.hasValue {
		result.EntityState = wrapperspb.String(string(state.value))
	}
	return result, nil
}

func (te *taskExecutor) newEntityContext(
	ctx context.Context,
	entityID api.EntityID,
	operation *protos.OperationRequest,
	state entityState,
	nextActionID int32,
	currentTime time.Time,
	isSignal bool,
	span trace.Span,
) *EntityContext {
	ctx = api.ContextWithFields(ctx, te.contextFields)
	var spanContext trace.SpanContext
	if span != nil {
		// The operation span is reconstructed after the batch is accepted;
		// handlers see its reserved, non-recording identity.
		spanContext = span.SpanContext()
		ctx = trace.ContextWithSpan(ctx, span)
	}
	ctx = api.WithEntityContextInfo(ctx, api.EntityContextInfo{
		EntityID:  entityID,
		Operation: operation.Operation,
		RequestID: operation.RequestId,
		IsSignal:  isSignal,
	})
	logger := te.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With(
		slog.String("durabletask.entity.id", entityID.String()),
		slog.String("durabletask.entity.operation", operation.Operation),
		slog.String("durabletask.entity.request_id", operation.RequestId),
	)
	ctx = context.WithValue(ctx, taskLoggerKey{}, logger)
	return &EntityContext{
		ID:        entityID,
		Operation: operation.Operation,
		RequestID: operation.RequestId,
		IsSignal:  isSignal,
		rawInput: entityPayload{
			value:   []byte(operation.Input.GetValue()),
			present: operation.Input != nil,
		},
		state:       state,
		actionIDSeq: nextActionID,
		currentTime: currentTime,
		spanContext: spanContext,
		ctx:         ctx,
		logger:      logger,
		converter:   te.converter,
	}
}

func invokeEntity(invoker Entity, entityCtx *EntityContext) (result any, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = newPanicFailureError(
				api.ErrorTypeEntityOperationPanic,
				fmt.Sprintf("entity operation panic: %v", recovered),
				string(debug.Stack()),
				panicCause(recovered),
			)
		}
	}()
	return invoker(entityCtx)
}

func entityOperationFailure(
	err error,
	startedAt time.Time,
	endedAt time.Time,
	provider api.ErrorPropertiesProvider,
) *protos.OperationResult {
	return &protos.OperationResult{
		ResultType: &protos.OperationResult_Failure{
			Failure: &protos.OperationResultFailure{
				FailureDetails: failure.FromError(err, provider),
				StartTimeUtc:   timestamppb.New(startedAt),
				EndTimeUtc:     timestamppb.New(endedAt),
			},
		},
	}
}

func (te *taskExecutor) reportHistoryMetric(ctx *OrchestrationContext) {
	if te.metrics.History == nil {
		return
	}
	metric := HistoryMetric{
		InstanceID:           ctx.ID,
		OrchestrationName:    ctx.Name,
		OrchestrationVersion: ctx.Version,
		HistoryLength:        ctx.HistoryLength(),
		ProcessedEvents:      ctx.processedEventsThisTurn,
		HistoryLimitExceeded: ctx.HistoryLimitExceeded(),
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			ctx.Logger().Error("history metrics callback panicked", "error", recovered)
		}
	}()
	te.metrics.History(metric)
}

// startedEvent returns the ExecutionStarted event found across the given event lists, or nil if none is present.
func startedEvent(eventLists ...[]*protos.HistoryEvent) *protos.ExecutionStartedEvent {
	for _, events := range eventLists {
		for _, event := range events {
			if started := event.GetExecutionStarted(); started != nil {
				return started
			}
		}
	}
	return nil
}

func versionFailureDetails(err error) *protos.TaskFailureDetails {
	return failure.FromError(err)
}

func (te taskExecutor) Shutdown(ctx context.Context) error {
	// Nothing to do
	return nil
}

// protoMarshaler uses default protojson options so JSON output uses camelCase
// field names (the protojson default).
var protoMarshaler = protojson.MarshalOptions{}

func unmarshalData(data []byte, v any) error {
	if v == nil {
		return nil
	} else if len(data) == 0 {
		return nil
	}
	if msg, ok := v.(proto.Message); ok {
		return protojson.Unmarshal(data, msg)
	}
	return json.Unmarshal(data, v)
}

func marshalData(converter api.DataConverter, v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if msg, ok := v.(proto.Message); ok {
		return protoMarshaler.Marshal(msg)
	}
	return json.Marshal(v)
}
