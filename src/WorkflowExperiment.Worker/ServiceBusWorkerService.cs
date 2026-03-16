using Azure.Messaging.ServiceBus;
using Temporalio.Client;
using WorkflowExperiment.Worker.Workflows;

namespace WorkflowExperiment.Worker;

public class ServiceBusWorkerService : BackgroundService
{
    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<ServiceBusWorkerService> _logger;

    public ServiceBusWorkerService(
        IServiceProvider serviceProvider,
        ILogger<ServiceBusWorkerService> logger)
    {
        _serviceProvider = serviceProvider;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var serviceBusClient = _serviceProvider.GetRequiredService<ServiceBusClient>();
        var temporalClient = _serviceProvider.GetRequiredService<ITemporalClient>();

        var processor = serviceBusClient.CreateProcessor("workflow-queue");

        processor.ProcessMessageAsync += async args =>
        {
            var messageBody = args.Message.Body.ToString();
            _logger.LogInformation("Received message: {Message}", messageBody);

            var handle = await temporalClient.StartWorkflowAsync(
                (SampleWorkflow wf) => wf.RunAsync(messageBody),
                new WorkflowOptions
                {
                    Id = $"workflow-{Guid.NewGuid()}",
                    TaskQueue = "workflow-task-queue"
                });

            _logger.LogInformation("Started workflow {WorkflowId}", handle.Id);

            await args.CompleteMessageAsync(args.Message, stoppingToken);
        };

        processor.ProcessErrorAsync += args =>
        {
            _logger.LogError(args.Exception, "Error processing Service Bus message");
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(stoppingToken);

        await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        await processor.StopProcessingAsync();
    }
}
