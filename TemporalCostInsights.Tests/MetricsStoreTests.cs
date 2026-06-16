using TemporalCostInsights.Core;

namespace TemporalCostInsights.Tests;

public class MetricsStoreTests
{
    private static readonly DateTime StartedAt = new(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void SnapshotWorkflows_ReturnsDetachedCopies()
    {
        var store = new MetricsStore();

        store.RecordClientStart("workflow-1", "SampleWorkflow", StartedAt);

        var snapshot = store.SnapshotWorkflows();
        snapshot[0].WorkflowType = "Mutated";

        Assert.Equal("SampleWorkflow", store.GetMetrics("workflow-1")?.WorkflowType);
    }

    [Fact]
    public void ActivityAttempts_RecordRetryFailureAndDurationBreakdown()
    {
        var store = new MetricsStore();

        store.RecordWorkflowStart(
            "workflow-1",
            "SampleWorkflow",
            "run-1",
            "default",
            "cost-insights-taskqueue",
            attempt: 1,
            StartedAt);
        store.RecordActivityScheduled("workflow-1", "ProcessData", isLocal: false, StartedAt);
        store.RecordActivityStarted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 1,
            isLocal: false,
            StartedAt);
        store.RecordActivityCompleted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 1,
            TimeSpan.FromMilliseconds(20),
            failed: false,
            exception: null,
            StartedAt.AddMilliseconds(20));
        store.RecordActivityStarted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 2,
            isLocal: false,
            StartedAt.AddMilliseconds(30));
        store.RecordActivityCompleted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 2,
            TimeSpan.FromMilliseconds(10),
            failed: true,
            exception: new InvalidOperationException("activity failed"),
            StartedAt.AddMilliseconds(40));

        var metrics = store.GetMetrics("workflow-1");
        var activity = metrics?.ActivityBreakdown["ProcessData"];

        Assert.NotNull(metrics);
        Assert.Equal(2, metrics.Activities);
        Assert.Equal(1, metrics.ActivityCompletions);
        Assert.Equal(1, metrics.ActivityFailures);
        Assert.Equal(1, metrics.ActivityRetries);
        Assert.Equal(1, metrics.Retries);
        Assert.Equal(TimeSpan.FromMilliseconds(30), metrics.TotalActivityDuration);
        Assert.NotNull(activity);
        Assert.Equal(2, activity.Executions);
        Assert.Equal(1, activity.Scheduled);
        Assert.Equal(1, activity.Failures);
        Assert.Equal(15, activity.AverageDurationMs);
        Assert.Contains("InvalidOperationException", activity.LastError);
    }

    [Fact]
    public void DuplicateActivityAttemptRecords_AreIgnored()
    {
        var store = new MetricsStore();

        store.RecordActivityStarted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 1,
            isLocal: false,
            StartedAt);
        store.RecordActivityStarted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 1,
            isLocal: false,
            StartedAt);
        store.RecordActivityCompleted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 1,
            TimeSpan.FromMilliseconds(10),
            failed: false,
            exception: null,
            StartedAt.AddMilliseconds(10));
        store.RecordActivityCompleted(
            "workflow-1",
            "ProcessData",
            "activity-1",
            "run-1",
            attempt: 1,
            TimeSpan.FromMilliseconds(10),
            failed: false,
            exception: null,
            StartedAt.AddMilliseconds(10));

        var metrics = store.GetMetrics("workflow-1");

        Assert.NotNull(metrics);
        Assert.Equal(1, metrics.Activities);
        Assert.Equal(1, metrics.ActivityCompletions);
        Assert.Equal(TimeSpan.FromMilliseconds(10), metrics.TotalActivityDuration);
    }

    [Fact]
    public void LegacyActivityExecutionOverload_CountsRepeatedCalls()
    {
        var store = new MetricsStore();

        store.SetCurrentWorkflowId("workflow-1");
        store.RecordActivityExecution();
        store.RecordActivityExecution();

        var metrics = store.GetMetrics("workflow-1");

        Assert.NotNull(metrics);
        Assert.Equal(2, metrics.Activities);
    }

    [Fact]
    public void GetTopWorkflowsByEstimatedCost_OrdersByWeightedCost()
    {
        var store = new MetricsStore();

        store.RecordWorkflowStart("low-cost", "Workflow", "run-low", "default", "queue", 1, StartedAt);
        store.RecordWorkflowStart("high-cost", "Workflow", "run-high", "default", "queue", 1, StartedAt);
        store.RecordActivityStarted("high-cost", "ExpensiveActivity", "activity-1", "run-high", 1, false, StartedAt);
        store.RecordActivityCompleted(
            "high-cost",
            "ExpensiveActivity",
            "activity-1",
            "run-high",
            1,
            TimeSpan.FromSeconds(1),
            failed: true,
            exception: new ApplicationException("expensive failure"),
            StartedAt.AddSeconds(1));

        var top = store.GetTopWorkflowsByEstimatedCost(count: 2);

        Assert.Equal("high-cost", top[0].WorkflowId);
        Assert.True(top[0].EstimateCost(store.Options) > top[1].EstimateCost(store.Options));
    }
}
