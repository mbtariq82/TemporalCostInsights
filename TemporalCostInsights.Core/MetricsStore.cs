using System.Collections.Concurrent;

namespace TemporalCostInsights.Core;

public class MetricsStore
{
    private readonly AsyncLocal<string?> _currentWorkflowId = new();
    private readonly CostInsightsOptions _options;
    private readonly ConcurrentDictionary<string, WorkflowMetrics> _workflows = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> _clientOperations = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _workflowStarts = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _workflowCompletions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _activityStarts = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _activityCompletions = new(StringComparer.Ordinal);

    public MetricsStore(CostInsightsOptions? options = null)
    {
        _options = options ?? CostInsightsOptions.Default;
    }

    public CostInsightsOptions Options => _options;

    public IReadOnlyDictionary<string, WorkflowMetrics> Workflows => _workflows;

    public IReadOnlyDictionary<string, int> ClientOperations => _clientOperations;

    public void RecordClientStart(string workflowId, string? workflowType = null, DateTime? timestamp = null)
    {
        var id = NormalizeWorkflowId(workflowId);
        var now = timestamp ?? DateTime.UtcNow;

        Upsert(id, metrics =>
        {
            ApplyWorkflowIdentity(metrics, workflowType, runId: null, @namespace: null, taskQueue: null);
            EnsureStartTime(metrics, now);
            Touch(metrics, now);
            return metrics;
        });

        IncrementClientOperation("starts");
    }

    public void RecordClientSignal(string workflowId, string? signalName = null, DateTime? timestamp = null)
    {
        var id = NormalizeWorkflowId(workflowId);
        var now = timestamp ?? DateTime.UtcNow;

        Upsert(id, metrics =>
        {
            metrics.Signals++;
            Touch(metrics, now);
            return metrics;
        });

        IncrementClientOperation("signals");
        IncrementClientOperation(OperationName("signal", signalName));
    }

    public void RecordClientQuery(string workflowId, string? queryName = null, DateTime? timestamp = null)
    {
        var id = NormalizeWorkflowId(workflowId);
        var now = timestamp ?? DateTime.UtcNow;

        Upsert(id, metrics =>
        {
            metrics.Queries++;
            Touch(metrics, now);
            return metrics;
        });

        IncrementClientOperation("queries");
        IncrementClientOperation(OperationName("query", queryName));
    }

    public void RecordWorkflowStart(
        string workflowId,
        string? workflowType,
        string? runId,
        string? @namespace,
        string? taskQueue,
        int attempt,
        DateTime timestamp)
    {
        var id = NormalizeWorkflowId(workflowId);
        var key = WorkflowRunKey(id, runId);
        var firstSeenRun = _workflowStarts.TryAdd(key, 0);

        Upsert(id, metrics =>
        {
            ApplyWorkflowIdentity(metrics, workflowType, runId, @namespace, taskQueue);
            EnsureStartTime(metrics, timestamp);
            metrics.WorkflowAttempt = Math.Max(metrics.WorkflowAttempt, attempt);

            if (firstSeenRun)
            {
                metrics.Executions++;
                if (attempt > 1)
                {
                    metrics.WorkflowRetries++;
                    metrics.Retries++;
                }
            }

            metrics.EndTime = null;
            Touch(metrics, timestamp);
            return metrics;
        });
    }

    public void RecordWorkflowCompletion(
        string workflowId,
        string? runId,
        bool failed,
        Exception? exception,
        DateTime timestamp)
    {
        var id = NormalizeWorkflowId(workflowId);
        var key = WorkflowRunKey(id, runId);
        if (!_workflowCompletions.TryAdd(key, 0))
        {
            return;
        }

        Upsert(id, metrics =>
        {
            metrics.EndTime = timestamp;

            if (failed)
            {
                metrics.WorkflowFailures++;
                RecordError(metrics, exception);
            }
            else
            {
                metrics.WorkflowCompletions++;
            }

            Touch(metrics, timestamp);
            return metrics;
        });
    }

    public void RecordWorkflowSignal(string workflowId, string? signalName = null, DateTime? timestamp = null)
    {
        var id = NormalizeWorkflowId(workflowId);
        var now = timestamp ?? DateTime.UtcNow;

        Upsert(id, metrics =>
        {
            metrics.SignalsReceived++;
            Touch(metrics, now);
            return metrics;
        });

        IncrementClientOperation(OperationName("signal_received", signalName));
    }

    public void RecordWorkflowQuery(string workflowId, string? queryName = null, DateTime? timestamp = null)
    {
        var id = NormalizeWorkflowId(workflowId);
        var now = timestamp ?? DateTime.UtcNow;

        Upsert(id, metrics =>
        {
            metrics.QueriesHandled++;
            Touch(metrics, now);
            return metrics;
        });

        IncrementClientOperation(OperationName("query_handled", queryName));
    }

    public void RecordWorkflowUpdate(string workflowId, string? updateName = null, DateTime? timestamp = null)
    {
        var id = NormalizeWorkflowId(workflowId);
        var now = timestamp ?? DateTime.UtcNow;

        Upsert(id, metrics =>
        {
            metrics.UpdatesHandled++;
            Touch(metrics, now);
            return metrics;
        });

        IncrementClientOperation(OperationName("update_handled", updateName));
    }

    public void RecordActivityScheduled(
        string workflowId,
        string activityType,
        bool isLocal,
        DateTime timestamp)
    {
        var id = NormalizeWorkflowId(workflowId);
        var type = NormalizeName(activityType, "unknown-activity");

        Upsert(id, metrics =>
        {
            metrics.ScheduledActivities++;
            if (isLocal)
            {
                metrics.ScheduledLocalActivities++;
            }

            var activity = GetOrCreateActivity(metrics, type);
            activity.Scheduled++;
            Touch(metrics, timestamp);
            return metrics;
        });
    }

    public void RecordActivityStarted(
        string workflowId,
        string activityType,
        string? activityId,
        string? workflowRunId,
        int attempt,
        bool isLocal,
        DateTime timestamp)
    {
        var id = NormalizeWorkflowId(workflowId);
        var type = NormalizeName(activityType, "unknown-activity");
        var normalizedAttempt = Math.Max(1, attempt);
        if (ShouldDedupeActivity(activityId, workflowRunId))
        {
            var key = ActivityAttemptKey(id, workflowRunId, activityId, type, normalizedAttempt);
            if (!_activityStarts.TryAdd(key, 0))
            {
                return;
            }
        }

        Upsert(id, metrics =>
        {
            ApplyWorkflowIdentity(metrics, workflowType: null, workflowRunId, @namespace: null, taskQueue: null);
            EnsureStartTime(metrics, timestamp);
            metrics.Activities++;

            if (isLocal)
            {
                metrics.LocalActivities++;
            }

            if (normalizedAttempt > 1)
            {
                metrics.ActivityRetries++;
                metrics.Retries++;
            }

            var activity = GetOrCreateActivity(metrics, type);
            activity.Executions++;
            activity.MaxAttempt = Math.Max(activity.MaxAttempt, normalizedAttempt);
            activity.LastStartedAt = timestamp;

            if (isLocal)
            {
                activity.LocalExecutions++;
            }

            if (normalizedAttempt > 1)
            {
                activity.Retries++;
            }

            Touch(metrics, timestamp);
            return metrics;
        });
    }

    public void RecordActivityCompleted(
        string workflowId,
        string activityType,
        string? activityId,
        string? workflowRunId,
        int attempt,
        TimeSpan duration,
        bool failed,
        Exception? exception,
        DateTime timestamp)
    {
        var id = NormalizeWorkflowId(workflowId);
        var type = NormalizeName(activityType, "unknown-activity");
        var normalizedAttempt = Math.Max(1, attempt);
        if (ShouldDedupeActivity(activityId, workflowRunId))
        {
            var key = ActivityAttemptKey(id, workflowRunId, activityId, type, normalizedAttempt);
            if (!_activityCompletions.TryAdd(key, 0))
            {
                return;
            }
        }

        Upsert(id, metrics =>
        {
            var activity = GetOrCreateActivity(metrics, type);
            activity.LastDuration = duration;
            activity.LastCompletedAt = timestamp;
            activity.TotalDuration += duration;
            metrics.TotalActivityDuration += duration;

            if (failed)
            {
                metrics.ActivityFailures++;
                activity.Failures++;
                activity.LastError = FormatError(exception);
                RecordError(metrics, exception);
            }
            else
            {
                metrics.ActivityCompletions++;
                activity.Completions++;
            }

            Touch(metrics, timestamp);
            return metrics;
        });
    }

    public void RecordChildWorkflowScheduled(string workflowId, string workflowType, DateTime timestamp)
    {
        var id = NormalizeWorkflowId(workflowId);

        Upsert(id, metrics =>
        {
            metrics.ChildWorkflows++;
            Touch(metrics, timestamp);
            return metrics;
        });

        IncrementClientOperation(OperationName("child_workflow", workflowType));
    }

    public void SetCurrentWorkflowId(string workflowId)
    {
        _currentWorkflowId.Value = NormalizeWorkflowId(workflowId);
    }

    public void RecordWorkflowStart()
    {
        if (_currentWorkflowId.Value is { } workflowId)
        {
            RecordWorkflowStart(
                workflowId,
                workflowType: null,
                runId: null,
                @namespace: null,
                taskQueue: null,
                attempt: 1,
                timestamp: DateTime.UtcNow);
        }
    }

    public void RecordWorkflowSignal()
    {
        if (_currentWorkflowId.Value is { } workflowId)
        {
            RecordWorkflowSignal(workflowId);
        }
    }

    public void RecordWorkflowQuery()
    {
        if (_currentWorkflowId.Value is { } workflowId)
        {
            RecordWorkflowQuery(workflowId);
        }
    }

    public void RecordActivityExecution()
    {
        if (_currentWorkflowId.Value is { } workflowId)
        {
            RecordActivityStarted(
                workflowId,
                activityType: "unknown-activity",
                activityId: null,
                workflowRunId: null,
                attempt: 1,
                isLocal: false,
                timestamp: DateTime.UtcNow);
        }
    }

    public void RecordActivityFailure()
    {
        if (_currentWorkflowId.Value is { } workflowId)
        {
            RecordActivityCompleted(
                workflowId,
                activityType: "unknown-activity",
                activityId: null,
                workflowRunId: null,
                attempt: 1,
                duration: TimeSpan.Zero,
                failed: true,
                exception: null,
                timestamp: DateTime.UtcNow);
        }
    }

    public void IncrementRetries()
    {
        if (_currentWorkflowId.Value is not { } workflowId)
        {
            return;
        }

        Upsert(workflowId, metrics =>
        {
            metrics.Retries++;
            Touch(metrics, DateTime.UtcNow);
            return metrics;
        });
    }

    public void RecordWorkflowCompletion()
    {
        if (_currentWorkflowId.Value is { } workflowId)
        {
            RecordWorkflowCompletion(
                workflowId,
                runId: null,
                failed: false,
                exception: null,
                timestamp: DateTime.UtcNow);
        }
    }

    public IReadOnlyList<WorkflowMetrics> SnapshotWorkflows()
    {
        return _workflows.Values
            .Select(workflow => workflow.Clone())
            .OrderBy(workflow => workflow.WorkflowId, StringComparer.Ordinal)
            .ToArray();
    }

    public IReadOnlyList<WorkflowMetrics> GetTopWorkflowsByEstimatedCost(int count = 10)
    {
        return SnapshotWorkflows()
            .OrderByDescending(workflow => workflow.EstimateCost(_options))
            .Take(Math.Max(0, count))
            .ToArray();
    }

    public IReadOnlyList<WorkflowMetrics> GetTopWorkflowsByRetries(int count = 10)
    {
        return SnapshotWorkflows()
            .OrderByDescending(workflow => workflow.Retries)
            .Take(Math.Max(0, count))
            .ToArray();
    }

    public IReadOnlyList<WorkflowMetrics> GetTopWorkflowsByActivityFailures(int count = 10)
    {
        return SnapshotWorkflows()
            .OrderByDescending(workflow => workflow.ActivityFailures)
            .Take(Math.Max(0, count))
            .ToArray();
    }

    public int GetClientOperationCount(string operation)
    {
        return _clientOperations.TryGetValue(operation, out var count) ? count : 0;
    }

    public void ClearMetrics()
    {
        _workflows.Clear();
        _clientOperations.Clear();
        _workflowStarts.Clear();
        _workflowCompletions.Clear();
        _activityStarts.Clear();
        _activityCompletions.Clear();
    }

    public WorkflowMetrics? GetMetrics(string workflowId)
    {
        var id = NormalizeWorkflowId(workflowId);
        return _workflows.TryGetValue(id, out var metrics) ? metrics.Clone() : null;
    }

    private WorkflowMetrics Upsert(string workflowId, Func<WorkflowMetrics, WorkflowMetrics> update)
    {
        return _workflows.AddOrUpdate(
            workflowId,
            _ => update(new WorkflowMetrics { WorkflowId = workflowId }),
            (_, existing) => update(existing.Clone()));
    }

    private void IncrementClientOperation(string operation)
    {
        _clientOperations.AddOrUpdate(operation, 1, (_, count) => count + 1);
    }

    private static void ApplyWorkflowIdentity(
        WorkflowMetrics metrics,
        string? workflowType,
        string? runId,
        string? @namespace,
        string? taskQueue)
    {
        metrics.WorkflowType = workflowType ?? metrics.WorkflowType;
        metrics.RunId = runId ?? metrics.RunId;
        metrics.Namespace = @namespace ?? metrics.Namespace;
        metrics.TaskQueue = taskQueue ?? metrics.TaskQueue;
    }

    private static void EnsureStartTime(WorkflowMetrics metrics, DateTime timestamp)
    {
        if (metrics.StartTime == default || timestamp < metrics.StartTime)
        {
            metrics.StartTime = timestamp;
        }
    }

    private static void Touch(WorkflowMetrics metrics, DateTime timestamp)
    {
        metrics.LastUpdatedAt = timestamp;
    }

    private static ActivityMetrics GetOrCreateActivity(WorkflowMetrics metrics, string activityType)
    {
        if (metrics.ActivityBreakdown.TryGetValue(activityType, out var activity))
        {
            return activity;
        }

        activity = new ActivityMetrics { ActivityType = activityType };
        metrics.ActivityBreakdown[activityType] = activity;
        return activity;
    }

    private static void RecordError(WorkflowMetrics metrics, Exception? exception)
    {
        metrics.ErrorCount++;
        metrics.LastError = FormatError(exception);
    }

    private static string FormatError(Exception? exception)
    {
        return exception is null ? "Unknown error" : $"{exception.GetType().Name}: {exception.Message}";
    }

    private static string WorkflowRunKey(string workflowId, string? runId)
    {
        return $"{workflowId}:{NormalizeName(runId, "unknown-run")}";
    }

    private static string ActivityAttemptKey(
        string workflowId,
        string? workflowRunId,
        string? activityId,
        string activityType,
        int attempt)
    {
        return $"{workflowId}:{NormalizeName(workflowRunId, "unknown-run")}:" +
               $"{NormalizeName(activityId, activityType)}:{attempt}";
    }

    private static bool ShouldDedupeActivity(string? activityId, string? workflowRunId)
    {
        return !string.IsNullOrWhiteSpace(activityId) || !string.IsNullOrWhiteSpace(workflowRunId);
    }

    private static string OperationName(string prefix, string? name)
    {
        return string.IsNullOrWhiteSpace(name) ? prefix : $"{prefix}:{name}";
    }

    private static string NormalizeWorkflowId(string? workflowId)
    {
        return NormalizeName(workflowId, "unknown");
    }

    private static string NormalizeName(string? value, string fallback)
    {
        return string.IsNullOrWhiteSpace(value) ? fallback : value;
    }
}
