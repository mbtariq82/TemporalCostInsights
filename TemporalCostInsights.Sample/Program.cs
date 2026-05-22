using Temporalio.Client;
using Temporalio.Worker;
using TemporalCostInsights.Sample;

class Program
{
    static async Task Main()
    {
        // Connect to Temporal server
        var client = await TemporalClient.ConnectAsync(new("localhost:7233"));

        // Graceful shutdown
        using var tokenSource = new CancellationTokenSource();
        Console.CancelKeyPress += (_, eventArgs) =>
        {
            tokenSource.Cancel();
            eventArgs.Cancel = true;
        };

        // Create worker
        using var worker = new TemporalWorker(
            client,
            new TemporalWorkerOptions("cost-insights-taskqueue")
                .AddActivity(new SampleActivities().ProcessData)
                .AddWorkflow<SampleWorkflow>());

        Console.WriteLine("Worker running...");

        try
        {
            await worker.ExecuteAsync(tokenSource.Token);
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("Worker stopped");
        }
    }
}