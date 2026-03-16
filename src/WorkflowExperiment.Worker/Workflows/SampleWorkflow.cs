using Temporalio.Workflows;

namespace WorkflowExperiment.Worker.Workflows;

[Workflow]
public class SampleWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(string input)
    {
        var result = await Workflow.ExecuteActivityAsync(
            (SampleActivities act) => act.ProcessAsync(input),
            new ActivityOptions { StartToCloseTimeout = TimeSpan.FromMinutes(5) });

        return result;
    }
}
