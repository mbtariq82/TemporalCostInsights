namespace TemporalCostInsights.Core;

public sealed class CostInsightsOptions
{
    public static CostInsightsOptions Default { get; } = new();

    public double WorkflowExecutionUnits { get; init; } = 1.0;

    public double ActivityExecutionUnits { get; init; } = 2.0;

    public double LocalActivityExecutionUnits { get; init; } = 0.75;

    public double ChildWorkflowExecutionUnits { get; init; } = 4.0;

    public double RetryUnits { get; init; } = 1.5;

    public double FailureUnits { get; init; } = 3.0;

    public double SignalUnits { get; init; } = 0.25;

    public double QueryUnits { get; init; } = 0.1;
}
