namespace TemporalCostInsights.Core;

public sealed class ActivityMetrics
{
    public string ActivityType { get; set; } = string.Empty;

    public int Scheduled { get; set; }

    public int Executions { get; set; }

    public int LocalExecutions { get; set; }

    public int Completions { get; set; }

    public int Failures { get; set; }

    public int Retries { get; set; }

    public int MaxAttempt { get; set; }

    public TimeSpan TotalDuration { get; set; }

    public TimeSpan? LastDuration { get; set; }

    public DateTime? LastStartedAt { get; set; }

    public DateTime? LastCompletedAt { get; set; }

    public string? LastError { get; set; }

    public double AverageDurationMs
    {
        get
        {
            var terminalAttempts = Completions + Failures;
            return terminalAttempts == 0 ? 0 : TotalDuration.TotalMilliseconds / terminalAttempts;
        }
    }

    public ActivityMetrics Clone()
    {
        return new ActivityMetrics
        {
            ActivityType = ActivityType,
            Scheduled = Scheduled,
            Executions = Executions,
            LocalExecutions = LocalExecutions,
            Completions = Completions,
            Failures = Failures,
            Retries = Retries,
            MaxAttempt = MaxAttempt,
            TotalDuration = TotalDuration,
            LastDuration = LastDuration,
            LastStartedAt = LastStartedAt,
            LastCompletedAt = LastCompletedAt,
            LastError = LastError,
        };
    }
}

public class WorkflowMetrics
{
    public string WorkflowId { get; set; } = string.Empty;

    public string? WorkflowType { get; set; }

    public string? RunId { get; set; }

    public string? Namespace { get; set; }

    public string? TaskQueue { get; set; }

    // Execution tracking
    public int Executions { get; set; }

    public int WorkflowCompletions { get; set; }

    public int WorkflowFailures { get; set; }

    public int WorkflowAttempt { get; set; }

    // Activity tracking
    public int ScheduledActivities { get; set; }

    public int ScheduledLocalActivities { get; set; }

    public int Activities { get; set; }

    public int LocalActivities { get; set; }

    public int ActivityCompletions { get; set; }

    public int ActivityFailures { get; set; }

    public Dictionary<string, ActivityMetrics> ActivityBreakdown { get; set; } = new(StringComparer.Ordinal);

    public IReadOnlyDictionary<string, ActivityMetrics> ActivitiesByType => ActivityBreakdown;

    // Child workflow tracking
    public int ChildWorkflows { get; set; }

    // Retry tracking
    public int Retries { get; set; }

    public int WorkflowRetries { get; set; }

    public int ActivityRetries { get; set; }

    // Signal tracking
    public int Signals { get; set; }

    public int SignalsReceived { get; set; }

    // Query tracking
    public int Queries { get; set; }

    public int QueriesHandled { get; set; }

    // Update tracking
    public int UpdatesHandled { get; set; }

    // Timing
    public DateTime StartTime { get; set; }

    public DateTime? EndTime { get; set; }

    public DateTime? LastUpdatedAt { get; set; }

    public TimeSpan TotalActivityDuration { get; set; }

    public TimeSpan TotalTime
    {
        get
        {
            if (StartTime == default)
            {
                return TimeSpan.Zero;
            }

            return EndTime.HasValue ? EndTime.Value - StartTime : DateTime.UtcNow - StartTime;
        }
    }

    // Error tracking
    public int ErrorCount { get; set; }

    public string? LastError { get; set; }

    public double EstimatedCostUnits => EstimateCost();

    public double EstimateCost(CostInsightsOptions? options = null)
    {
        var weights = options ?? CostInsightsOptions.Default;
        var remoteActivities = Math.Max(0, Activities - LocalActivities);
        var failures = ActivityFailures + WorkflowFailures;

        return (Executions * weights.WorkflowExecutionUnits) +
               (remoteActivities * weights.ActivityExecutionUnits) +
               (LocalActivities * weights.LocalActivityExecutionUnits) +
               (ChildWorkflows * weights.ChildWorkflowExecutionUnits) +
               (Retries * weights.RetryUnits) +
               (failures * weights.FailureUnits) +
               ((Signals + SignalsReceived) * weights.SignalUnits) +
               ((Queries + QueriesHandled) * weights.QueryUnits);
    }

    public WorkflowMetrics Clone()
    {
        return new WorkflowMetrics
        {
            WorkflowId = WorkflowId,
            WorkflowType = WorkflowType,
            RunId = RunId,
            Namespace = Namespace,
            TaskQueue = TaskQueue,
            Executions = Executions,
            WorkflowCompletions = WorkflowCompletions,
            WorkflowFailures = WorkflowFailures,
            WorkflowAttempt = WorkflowAttempt,
            ScheduledActivities = ScheduledActivities,
            ScheduledLocalActivities = ScheduledLocalActivities,
            Activities = Activities,
            LocalActivities = LocalActivities,
            ActivityCompletions = ActivityCompletions,
            ActivityFailures = ActivityFailures,
            ActivityBreakdown = ActivityBreakdown.ToDictionary(
                pair => pair.Key,
                pair => pair.Value.Clone(),
                StringComparer.Ordinal),
            ChildWorkflows = ChildWorkflows,
            Retries = Retries,
            WorkflowRetries = WorkflowRetries,
            ActivityRetries = ActivityRetries,
            Signals = Signals,
            SignalsReceived = SignalsReceived,
            Queries = Queries,
            QueriesHandled = QueriesHandled,
            UpdatesHandled = UpdatesHandled,
            StartTime = StartTime,
            EndTime = EndTime,
            LastUpdatedAt = LastUpdatedAt,
            TotalActivityDuration = TotalActivityDuration,
            ErrorCount = ErrorCount,
            LastError = LastError,
        };
    }

    public override string ToString()
    {
        return $"WorkflowId={WorkflowId}, Type={WorkflowType ?? "unknown"}, " +
               $"Activities={Activities}, Retries={Retries}, " +
               $"Duration={TotalTime.TotalSeconds:F2}s, CostUnits={EstimatedCostUnits:F2}, " +
               $"Signals={SignalsReceived}, Queries={QueriesHandled}, Errors={ErrorCount}";
    }
}
