using Microsoft.Extensions.Logging;
using Temporalio.Activities;

namespace WorkflowExperiment.Worker.Workflows;

public class SampleActivities
{
    private readonly ILogger<SampleActivities> _logger;

    public SampleActivities(ILogger<SampleActivities> logger)
    {
        _logger = logger;
    }

    [Activity]
    public async Task<string> ProcessAsync(string input)
    {
        _logger.LogInformation("Processing input: {Input}", input);
        await Task.Delay(100);
        return $"Processed: {input}";
    }
}
