using System;
using Temporalio.Client;
using Temporalio.Client.Interceptors;
using Temporalio.Worker.Interceptors;

namespace TemporalCostInsights.Core;

public class CostInsightsPlugin : IClientInterceptor, IWorkerInterceptor
{
    private readonly MetricsStore _store = new();

    public MetricsStore MetricsStore => _store;

    // CLIENT SIDE
    public ClientOutboundInterceptor InterceptClient(ClientOutboundInterceptor next)
        => new ClientOutbound(next, _store);

    // WORKFLOW SIDE
    public WorkflowInboundInterceptor InterceptWorkflow(WorkflowInboundInterceptor next)
        => new WorkflowInbound(next, _store);

    public ActivityInboundInterceptor InterceptActivity(ActivityInboundInterceptor next)
        => new ActivityInbound(next, _store);

    // ----------------------------
    // CLIENT OUTBOUND INTERCEPTOR
    // ----------------------------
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
            var workflowId = input.Options?.Id ?? "unknown";
            _store.RecordClientStart(workflowId);
            _store.SetCurrentWorkflowId(workflowId);

            return base.StartWorkflowAsync<TWorkflow, TResult>(input);
        }

        public override async Task SignalWorkflowAsync(SignalWorkflowInput input)
        {
            _store.RecordClientSignal(input.Id);
            await base.SignalWorkflowAsync(input);
        }

        public override async Task<TResult> QueryWorkflowAsync<TResult>(QueryWorkflowInput input)
        {
            _store.RecordClientQuery(input.Id);
            return await base.QueryWorkflowAsync<TResult>(input);
        }
    }

    // ----------------------------
    // WORKFLOW INBOUND INTERCEPTOR
    // ----------------------------
    private sealed class WorkflowInbound : WorkflowInboundInterceptor
    {
        private readonly MetricsStore _store;

        public WorkflowInbound(WorkflowInboundInterceptor next, MetricsStore store)
            : base(next)
        {
            _store = store;
        }

        public override async Task<object?> ExecuteWorkflowAsync(ExecuteWorkflowInput input)
        {
            _store.RecordWorkflowStart();
            try
            {
                var result = await base.ExecuteWorkflowAsync(input);
                _store.RecordWorkflowCompletion();
                return result;
            }
            catch (Exception ex)
            {
                _store.RecordWorkflowCompletion();
                throw;
            }
        }

        public override async Task HandleSignalAsync(HandleSignalInput input)
        {
            _store.RecordWorkflowSignal();
            await base.HandleSignalAsync(input);
        }

        public override object? HandleQuery(HandleQueryInput input)
        {
            _store.RecordWorkflowQuery();
            return base.HandleQuery(input);
        }
    }

    // ----------------------------
    // ACTIVITY INBOUND INTERCEPTOR
    // ----------------------------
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
            _store.RecordActivityExecution();
            try
            {
                return await base.ExecuteActivityAsync(input);
            }
            catch (Exception ex)
            {
                _store.RecordActivityFailure();
                throw;
            }
        }
    }
}