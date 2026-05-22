using Temporalio.Workflows;

namespace TemporalCostInsights.Sample;

[Workflow]
public class SampleWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(string input)
    {
        return await Workflow.ExecuteActivityAsync(
            (SampleActivities act) => act.ProcessData(input),
            new() { StartToCloseTimeout = TimeSpan.FromSeconds(10) });
    }
}
