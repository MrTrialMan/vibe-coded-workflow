using Temporalio.Client;
using Temporalio.Extensions.Hosting;
using WorkflowExperiment.Worker;
using WorkflowExperiment.Worker.Workflows;
using WorkflowExperiment.Worker.Workflows.OrderProcessing;

var builder = Host.CreateApplicationBuilder(args);
builder.AddServiceDefaults();

// Azure Service Bus client
builder.AddAzureServiceBusClient("servicebus");

// Temporal worker
var temporalAddress = builder.Configuration.GetConnectionString("temporal") ?? "localhost:7233";

builder.Services.AddHostedTemporalWorker(temporalAddress, "default", "workflow-task-queue")
    .AddWorkflow<SampleWorkflow>()
    .AddScopedActivities<SampleActivities>()
    .AddWorkflow<OrderWorkflow>()
    .AddScopedActivities<OrderActivities>();

// Temporal client for starting workflows from the message consumer
builder.Services.AddTemporalClient(opts =>
{
    opts.TargetHost = temporalAddress;
    opts.Namespace = "default";
});

// Service Bus message consumer that triggers workflows
builder.Services.AddHostedService<ServiceBusWorkerService>();

var host = builder.Build();
host.Run();
