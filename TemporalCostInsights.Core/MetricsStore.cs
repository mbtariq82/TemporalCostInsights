using System.Collections.Concurrent;

namespace TemporalCostInsights.Core;

public class MetricsStore
{
    private readonly ConcurrentDictionary<string, WorkflowMetrics> _workflows = new();
    private readonly ConcurrentDictionary<string, int> _clientOperations = new();
    
    public IReadOnlyDictionary<string, WorkflowMetrics> Workflows => _workflows;
    public IReadOnlyDictionary<string, int> ClientOperations => _clientOperations;

    // Client-side recordings
    public void RecordClientStart(string workflowId)
    {
        _workflows.AddOrUpdate(workflowId, 
            new WorkflowMetrics { WorkflowId = workflowId, StartTime = DateTime.UtcNow },
            (_, existing) => existing);
        _clientOperations.AddOrUpdate("starts", 1, (_, count) => count + 1);
    }

    public void RecordClientSignal(string workflowId)
    {
        _workflows.AddOrUpdate(workflowId,
            new WorkflowMetrics { WorkflowId = workflowId, Signals = 1 },
            (_, existing) => { existing.Signals++; return existing; });
        _clientOperations.AddOrUpdate("signals", 1, (_, count) => count + 1);
    }

    public void RecordClientQuery(string workflowId)
    {
        _workflows.AddOrUpdate(workflowId,
            new WorkflowMetrics { WorkflowId = workflowId, Queries = 1 },
            (_, existing) => { existing.Queries++; return existing; });
        _clientOperations.AddOrUpdate("queries", 1, (_, count) => count + 1);
    }

    // Workflow-side recordings (per workflow execution)
    private readonly AsyncLocal<string?> _currentWorkflowId = new();

    public void SetCurrentWorkflowId(string workflowId)
    {
        _currentWorkflowId.Value = workflowId;
    }

    public void RecordWorkflowStart()
    {
        if (_currentWorkflowId.Value != null)
        {
            _workflows.AddOrUpdate(_currentWorkflowId.Value,
                new WorkflowMetrics { WorkflowId = _currentWorkflowId.Value },
                (_, existing) => { existing.Executions++; return existing; });
        }
    }

    public void RecordWorkflowSignal()
    {
        if (_currentWorkflowId.Value != null)
        {
            _workflows.AddOrUpdate(_currentWorkflowId.Value,
                new WorkflowMetrics { WorkflowId = _currentWorkflowId.Value },
                (_, existing) => { existing.SignalsReceived++; return existing; });
        }
    }

    public void RecordWorkflowQuery()
    {
        if (_currentWorkflowId.Value != null)
        {
            _workflows.AddOrUpdate(_currentWorkflowId.Value,
                new WorkflowMetrics { WorkflowId = _currentWorkflowId.Value },
                (_, existing) => { existing.QueriesHandled++; return existing; });
        }
    }

    // Activity-side recordings
    public void RecordActivityExecution()
    {
        if (_currentWorkflowId.Value != null)
        {
            _workflows.AddOrUpdate(_currentWorkflowId.Value,
                new WorkflowMetrics { WorkflowId = _currentWorkflowId.Value, Activities = 1 },
                (_, existing) => { existing.Activities++; return existing; });
        }
    }

    public void RecordActivityFailure()
    {
        if (_currentWorkflowId.Value != null)
        {
            _workflows.AddOrUpdate(_currentWorkflowId.Value,
                new WorkflowMetrics { WorkflowId = _currentWorkflowId.Value },
                (_, existing) => { existing.ActivityFailures++; return existing; });
        }
    }

    public void IncrementRetries()
    {
        if (_currentWorkflowId.Value != null)
        {
            _workflows.AddOrUpdate(_currentWorkflowId.Value,
                new WorkflowMetrics { WorkflowId = _currentWorkflowId.Value, Retries = 1 },
                (_, existing) => { existing.Retries++; return existing; });
        }
    }

    public void RecordWorkflowCompletion()
    {
        if (_currentWorkflowId.Value != null)
        {
            _workflows.AddOrUpdate(_currentWorkflowId.Value,
                new WorkflowMetrics { WorkflowId = _currentWorkflowId.Value },
                (_, existing) => 
                { 
                    existing.EndTime = DateTime.UtcNow;
                    return existing;
                });
        }
    }

    // Utility methods
    public void ClearMetrics()
    {
        _workflows.Clear();
        _clientOperations.Clear();
    }

    public WorkflowMetrics? GetMetrics(string workflowId)
    {
        return _workflows.TryGetValue(workflowId, out var metrics) ? metrics : null;
    }
}