var builder = DistributedApplication.CreateBuilder(args);

// Temporal dev server (runs as container)
var temporal = await builder.AddTemporalServerContainer("temporal");

// Azure Service Bus (runs as emulator for local dev)
var serviceBus = builder.AddAzureServiceBus("servicebus")
    .RunAsEmulator();
serviceBus.AddServiceBusQueue("workflow-queue");

// API project
var api = builder.AddProject<Projects.WorkflowExperiment_Api>("api")
    .WithReference(temporal)
    .WithReference(serviceBus)
    .WaitFor(temporal)
    .WaitFor(serviceBus);

// Worker project
builder.AddProject<Projects.WorkflowExperiment_Worker>("worker")
    .WithReference(temporal)
    .WithReference(serviceBus)
    .WaitFor(temporal)
    .WaitFor(serviceBus);

// Blazor web frontend
builder.AddProject<Projects.WorkflowExperiment_Web>("web")
    .WithReference(api)
    .WaitFor(api)
    .WithExternalHttpEndpoints();

builder.Build().Run();
