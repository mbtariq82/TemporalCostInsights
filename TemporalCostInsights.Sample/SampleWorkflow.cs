using Temporalio.Workflows;

namespace TemporalCostInsights.Sample;

[Workflow]
public class SampleWorkflow
{
    private string _status = "created";

    [WorkflowRun]
    public async Task<string> RunAsync(string input)
    {
        _status = "processing";

        var result = await Workflow.ExecuteActivityAsync(
            (SampleActivities act) => act.ProcessData(input),
            new() { StartToCloseTimeout = TimeSpan.FromSeconds(10) });

        _status = "completed";
        return result;
    }

    [WorkflowSignal]
    public Task UpdateStatusAsync(string status)
    {
        _status = status;
        return Task.CompletedTask;
    }

    [WorkflowQuery]
    public string CurrentStatus()
    {
        return _status;
    }
}
