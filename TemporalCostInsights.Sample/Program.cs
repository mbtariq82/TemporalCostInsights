using Temporalio.Client;
using Temporalio.Worker;
using TemporalCostInsights.Core;
using TemporalCostInsights.Sample;

class Program
{
    static async Task Main()
    {
        var plugin = new CostInsightsPlugin();

        var client = await TemporalClient.ConnectAsync(new("localhost:7233")
        {
            Interceptors = new[] { plugin },
        });

        using var tokenSource = new CancellationTokenSource();
        Console.CancelKeyPress += (_, eventArgs) =>
        {
            tokenSource.Cancel();
            eventArgs.Cancel = true;
        };

        using var worker = new TemporalWorker(
            client,
            new TemporalWorkerOptions("cost-insights-taskqueue")
                .AddActivity(new SampleActivities().ProcessData)
                .AddWorkflow<SampleWorkflow>());

        Console.WriteLine("Worker running...");
        var metricsPrinter = PrintMetricsAsync(plugin.MetricsStore, tokenSource.Token);

        try
        {
            await worker.ExecuteAsync(tokenSource.Token);
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("Worker stopped");
        }
        finally
        {
            tokenSource.Cancel();
            await metricsPrinter;
        }
    }

    private static async Task PrintMetricsAsync(MetricsStore store, CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(TimeSpan.FromSeconds(10), cancellationToken);
                var topWorkflows = store.GetTopWorkflowsByEstimatedCost(count: 5);

                if (topWorkflows.Count == 0)
                {
                    continue;
                }

                Console.WriteLine("Cost insight snapshot:");
                foreach (var workflow in topWorkflows)
                {
                    Console.WriteLine($"  {workflow}");
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }
}
