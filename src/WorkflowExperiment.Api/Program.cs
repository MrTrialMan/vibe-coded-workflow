using Azure.Messaging.ServiceBus;
using Scalar.AspNetCore;

var builder = WebApplication.CreateBuilder(args);
builder.AddServiceDefaults();

builder.AddAzureServiceBusClient("servicebus");
builder.Services.AddOpenApi();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
    app.MapScalarApiReference();
}

app.MapDefaultEndpoints();

app.MapPost("/api/workflow", async (ServiceBusClient client, WorkflowRequest request) =>
{
    var sender = client.CreateSender("workflow-queue");
    await sender.SendMessageAsync(new ServiceBusMessage(request.Input));
    return Results.Accepted(value: new { message = "Workflow request enqueued", input = request.Input });
})
.WithName("EnqueueWorkflow")
.WithOpenApi();

app.Run();

public record WorkflowRequest(string Input);
