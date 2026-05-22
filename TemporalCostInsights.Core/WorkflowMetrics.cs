namespace TemporalCostInsights.Core;

public class WorkflowMetrics
{
    public string WorkflowId { get; set; } = string.Empty;
    
    // Execution tracking
    public int Executions { get; set; }
    
    // Activity tracking
    public int Activities { get; set; }
    public int ActivityFailures { get; set; }
    
    // Retry tracking
    public int Retries { get; set; }
    
    // Signal tracking
    public int Signals { get; set; }
    public int SignalsReceived { get; set; }
    
    // Query tracking
    public int Queries { get; set; }
    public int QueriesHandled { get; set; }
    
    // Timing
    public DateTime StartTime { get; set; }
    public DateTime? EndTime { get; set; }
    
    public TimeSpan TotalTime => EndTime.HasValue 
        ? EndTime.Value - StartTime 
        : DateTime.UtcNow - StartTime;
    
    // Error tracking
    public int ErrorCount { get; set; }
    public string? LastError { get; set; }
    
    public override string ToString()
    {
        return $"WorkflowId={WorkflowId}, Activities={Activities}, " +
               $"Retries={Retries}, Duration={TotalTime.TotalSeconds:F2}s, " +
               $"Signals={SignalsReceived}, Queries={QueriesHandled}, " +
               $"Errors={ErrorCount}";
    }
}