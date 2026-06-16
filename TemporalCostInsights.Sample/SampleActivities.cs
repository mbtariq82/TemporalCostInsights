using Temporalio.Activities;

namespace TemporalCostInsights.Sample;

public class SampleActivities
{
    [Activity]
    public string ProcessData(string input)
    {
        if (input.Contains("fail", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException("Sample failure requested by input.");
        }

        return $"Processed: {input}";
    }
}
