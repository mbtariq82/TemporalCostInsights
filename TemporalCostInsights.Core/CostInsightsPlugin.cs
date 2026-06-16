using System.Diagnostics;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Client.Interceptors;
using Temporalio.Worker.Interceptors;
using Temporalio.Workflows;

namespace TemporalCostInsights.Core;

public class CostInsightsPlugin : IClientInterceptor, IWorkerInterceptor
{
    public CostInsightsPlugin(CostInsightsOptions? options = null)
    {
        MetricsStore = new MetricsStore(options);
    }

    public MetricsStore MetricsStore { get; }

    public ClientOutboundInterceptor InterceptClient(ClientOutboundInterceptor next)
        => new ClientOutbound(next, MetricsStore);

    public WorkflowInboundInterceptor InterceptWorkflow(WorkflowInboundInterceptor next)
        => new WorkflowInbound(next, MetricsStore);

    public ActivityInboundInterceptor InterceptActivity(ActivityInboundInterceptor next)
        => new ActivityInbound(next, MetricsStore);

    private sealed class ClientOutbound : ClientOutboundInterceptor
    {
        private readonly MetricsStore _store;

        public ClientOutbound(ClientOutboundInterceptor next, MetricsStore store)
            : base(next)
        {
            _store = store;
        }

        public override Task<WorkflowHandle<TWorkflow, TResult>> StartWorkflowAsync<TWorkflow, TResult>(
            StartWorkflowInput input)
        {
            _store.RecordClientStart(input.Options?.Id ?? "unknown", input.Workflow);
            return base.StartWorkflowAsync<TWorkflow, TResult>(input);
        }

        public override async Task SignalWorkflowAsync(SignalWorkflowInput input)
        {
            _store.RecordClientSignal(input.Id, input.Signal);
            await base.SignalWorkflowAsync(input);
        }

        public override async Task<TResult> QueryWorkflowAsync<TResult>(QueryWorkflowInput input)
        {
            _store.RecordClientQuery(input.Id, input.Query);
            return await base.QueryWorkflowAsync<TResult>(input);
        }
    }

    private sealed class WorkflowInbound : WorkflowInboundInterceptor
    {
        private readonly MetricsStore _store;

        public WorkflowInbound(WorkflowInboundInterceptor next, MetricsStore store)
            : base(next)
        {
            _store = store;
        }

        public override void Init(WorkflowOutboundInterceptor outbound)
        {
            base.Init(new WorkflowOutbound(outbound, _store));
        }

        public override async Task<object?> ExecuteWorkflowAsync(ExecuteWorkflowInput input)
        {
            RecordWorkflowSafe(() =>
            {
                var info = Workflow.Info;
                _store.RecordWorkflowStart(
                    info.WorkflowId,
                    info.WorkflowType,
                    info.RunId,
                    info.Namespace,
                    info.TaskQueue,
                    info.Attempt,
                    Workflow.UtcNow);
            });

            try
            {
                var result = await base.ExecuteWorkflowAsync(input);

                RecordWorkflowSafe(() =>
                {
                    var info = Workflow.Info;
                    _store.RecordWorkflowCompletion(
                        info.WorkflowId,
                        info.RunId,
                        failed: false,
                        exception: null,
                        timestamp: Workflow.UtcNow);
                });

                return result;
            }
            catch (Exception ex)
            {
                RecordWorkflowSafe(() =>
                {
                    var info = Workflow.Info;
                    _store.RecordWorkflowCompletion(
                        info.WorkflowId,
                        info.RunId,
                        failed: true,
                        exception: ex,
                        timestamp: Workflow.UtcNow);
                });

                throw;
            }
        }

        public override async Task HandleSignalAsync(HandleSignalInput input)
        {
            RecordWorkflowSafe(() =>
                _store.RecordWorkflowSignal(Workflow.Info.WorkflowId, input.Signal, Workflow.UtcNow));

            await base.HandleSignalAsync(input);
        }

        public override object? HandleQuery(HandleQueryInput input)
        {
            RecordWorkflowSafe(() =>
                _store.RecordWorkflowQuery(Workflow.Info.WorkflowId, input.Query, Workflow.UtcNow));

            return base.HandleQuery(input);
        }
    }

    private sealed class WorkflowOutbound : WorkflowOutboundInterceptor
    {
        private readonly MetricsStore _store;

        public WorkflowOutbound(WorkflowOutboundInterceptor next, MetricsStore store)
            : base(next)
        {
            _store = store;
        }

        public override Task<TResult> ScheduleActivityAsync<TResult>(ScheduleActivityInput input)
        {
            RecordWorkflowSafe(() =>
                _store.RecordActivityScheduled(
                    Workflow.Info.WorkflowId,
                    input.Activity,
                    isLocal: false,
                    timestamp: Workflow.UtcNow));

            return base.ScheduleActivityAsync<TResult>(input);
        }

        public override Task<TResult> ScheduleLocalActivityAsync<TResult>(ScheduleLocalActivityInput input)
        {
            RecordWorkflowSafe(() =>
                _store.RecordActivityScheduled(
                    Workflow.Info.WorkflowId,
                    input.Activity,
                    isLocal: true,
                    timestamp: Workflow.UtcNow));

            return base.ScheduleLocalActivityAsync<TResult>(input);
        }

        public override Task<ChildWorkflowHandle<TWorkflow, TResult>> StartChildWorkflowAsync<TWorkflow, TResult>(
            StartChildWorkflowInput input)
        {
            RecordWorkflowSafe(() =>
                _store.RecordChildWorkflowScheduled(
                    Workflow.Info.WorkflowId,
                    input.Workflow,
                    Workflow.UtcNow));

            return base.StartChildWorkflowAsync<TWorkflow, TResult>(input);
        }
    }

    private sealed class ActivityInbound : ActivityInboundInterceptor
    {
        private readonly MetricsStore _store;

        public ActivityInbound(ActivityInboundInterceptor next, MetricsStore store)
            : base(next)
        {
            _store = store;
        }

        public override async Task<object?> ExecuteActivityAsync(ExecuteActivityInput input)
        {
            var info = ActivityExecutionContext.Current.Info;
            var workflowId = info.WorkflowId ?? $"standalone:{info.ActivityId}";
            var startedAt = DateTime.UtcNow;
            var stopwatch = Stopwatch.StartNew();

            _store.RecordActivityStarted(
                workflowId,
                info.ActivityType,
                info.ActivityId,
                info.WorkflowRunId,
                info.Attempt,
                info.IsLocal,
                startedAt);

            try
            {
                var result = await base.ExecuteActivityAsync(input);

                _store.RecordActivityCompleted(
                    workflowId,
                    info.ActivityType,
                    info.ActivityId,
                    info.WorkflowRunId,
                    info.Attempt,
                    stopwatch.Elapsed,
                    failed: false,
                    exception: null,
                    timestamp: DateTime.UtcNow);

                return result;
            }
            catch (Exception ex)
            {
                _store.RecordActivityCompleted(
                    workflowId,
                    info.ActivityType,
                    info.ActivityId,
                    info.WorkflowRunId,
                    info.Attempt,
                    stopwatch.Elapsed,
                    failed: true,
                    exception: ex,
                    timestamp: DateTime.UtcNow);

                throw;
            }
        }
    }

    private static void RecordWorkflowSafe(Action action)
    {
        if (Workflow.Unsafe.IsReplaying)
        {
            return;
        }

        try
        {
            action();
        }
        catch
        {
            // Insight collection must not alter workflow behavior.
        }
    }
}
