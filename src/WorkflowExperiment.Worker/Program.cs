using Temporalio.Extensions.Hosting;
using WorkflowExperiment.Worker.Workflows;

var builder = Host.CreateApplicationBuilder(args);
builder.AddServiceDefaults();

// Azure Service Bus client
builder.AddAzureServiceBusClient("servicebus");

// Temporal worker
var temporalAddress = builder.Configuration.GetConnectionString("temporal") ?? "localhost:7233";

builder.Services.AddHostedTemporalWorker(temporalAddress, "default", "workflow-task-queue")
    .AddWorkflow<SampleWorkflow>()
    .AddScopedActivities<SampleActivities>();

var host = builder.Build();
host.Run();
