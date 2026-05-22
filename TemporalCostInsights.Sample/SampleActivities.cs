using Temporalio.Activities;

namespace TemporalCostInsights.Sample;

public class SampleActivities
{
    [Activity]
    public string ProcessData(string input)
    {
        return $"Processed: {input}";
    }
}
