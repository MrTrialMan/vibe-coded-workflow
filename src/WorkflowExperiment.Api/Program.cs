using Azure.Messaging.ServiceBus;
using Microsoft.AspNetCore.SignalR;
using Scalar.AspNetCore;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Extensions.Hosting;
using WorkflowExperiment.Api.Hubs;
using WorkflowExperiment.Worker.Workflows.OrderProcessing;

var builder = WebApplication.CreateBuilder(args);
builder.AddServiceDefaults();

builder.AddAzureServiceBusClient("servicebus");
builder.Services.AddOpenApi();
builder.Services.AddSignalR();

// Temporal client
var temporalAddress = builder.Configuration.GetConnectionString("temporal") ?? "localhost:7233";
builder.Services.AddTemporalClient(opts =>
{
    opts.TargetHost = temporalAddress;
    opts.Namespace = "default";
});

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
    app.MapScalarApiReference();
}

app.MapDefaultEndpoints();
app.MapHub<OrderHub>("/hubs/orders");

// --- Service Bus workflow endpoint ---

app.MapPost("/api/workflow", async (ServiceBusClient client, WorkflowRequest request) =>
{
    var sender = client.CreateSender("workflow-queue");
    await sender.SendMessageAsync(new ServiceBusMessage(request.Input));
    return Results.Accepted(value: new { message = "Workflow request enqueued", input = request.Input });
})
.WithName("EnqueueWorkflow")
.WithOpenApi();

// --- Order workflow endpoints ---

app.MapPost("/api/orders", async (ITemporalClient client, IHubContext<OrderHub> hub, OrderRequest request) =>
{
    var input = new OrderWorkflowInput(request.OrderId, request.CustomerEmail, request.Amount);
    var handle = await client.StartWorkflowAsync(
        (OrderWorkflow wf) => wf.RunAsync(input),
        new WorkflowOptions
        {
            Id = $"order-{request.OrderId}",
            TaskQueue = "workflow-task-queue"
        });

    await hub.Clients.Group($"order-{request.OrderId}").SendAsync("OrderStateChanged", request.OrderId, "Pending");

    return Results.Accepted(value: new { workflowId = handle.Id, orderId = request.OrderId });
})
.WithName("CreateOrder")
.WithOpenApi();

app.MapPost("/api/orders/{orderId}/signal/{signalName}", async (ITemporalClient client, IHubContext<OrderHub> hub, string orderId, string signalName) =>
{
    var handle = client.GetWorkflowHandle<OrderWorkflow>($"order-{orderId}");

    try
    {
        switch (signalName)
        {
            case "SubmitOrder":
                await handle.SignalAsync(wf => wf.SubmitOrderAsync());
                break;
            case "ProcessPayment":
                await handle.SignalAsync(wf => wf.ProcessPaymentAsync());
                break;
            case "ShipOrder":
                await handle.SignalAsync(wf => wf.ShipOrderAsync());
                break;
            case "DeliverOrder":
                await handle.SignalAsync(wf => wf.DeliverOrderAsync());
                break;
            case "ApproveDelivery":
                await handle.SignalAsync(wf => wf.ApproveDeliveryAsync());
                break;
            case "RejectDelivery":
                await handle.SignalAsync(wf => wf.RejectDeliveryAsync());
                break;
            case "CancelOrder":
                await handle.SignalAsync(wf => wf.CancelOrderAsync());
                break;
            case "RefundOrder":
                await handle.SignalAsync(wf => wf.RefundOrderAsync());
                break;
            default:
                return Results.BadRequest(new { error = $"Unknown signal: {signalName}" });
        }

        // Brief delay to let the workflow process the signal before querying
        await Task.Delay(200);

        var newState = await handle.QueryAsync(wf => wf.GetCurrentState());
        await hub.Clients.Group($"order-{orderId}").SendAsync("OrderStateChanged", orderId, newState.ToString());

        return Results.Ok(new { message = $"Signal '{signalName}' sent to order {orderId}", state = newState.ToString() });
    }
    catch (RpcException ex) when (ex.Code == RpcException.StatusCode.NotFound)
    {
        return Results.NotFound(new { error = $"Order workflow '{orderId}' not found" });
    }
})
.WithName("SignalOrder")
.WithOpenApi();

app.MapGet("/api/orders/{orderId}/state", async (ITemporalClient client, string orderId) =>
{
    var handle = client.GetWorkflowHandle<OrderWorkflow>($"order-{orderId}");

    try
    {
        var state = await handle.QueryAsync(wf => wf.GetCurrentState());
        return Results.Ok(new { orderId, state = state.ToString() });
    }
    catch (RpcException ex) when (ex.Code == RpcException.StatusCode.NotFound)
    {
        return Results.NotFound(new { error = $"Order workflow '{orderId}' not found" });
    }
})
.WithName("GetOrderState")
.WithOpenApi();

app.MapGet("/api/orders/{orderId}/history", async (ITemporalClient client, string orderId) =>
{
    var handle = client.GetWorkflowHandle<OrderWorkflow>($"order-{orderId}");

    try
    {
        var history = await handle.QueryAsync(wf => wf.GetTransitionHistory());
        return Results.Ok(new
        {
            orderId,
            transitions = history.Select(t => new
            {
                from = t.FromState.ToString(),
                to = t.ToState.ToString(),
                signal = t.Signal,
                timestamp = t.Timestamp
            })
        });
    }
    catch (RpcException ex) when (ex.Code == RpcException.StatusCode.NotFound)
    {
        return Results.NotFound(new { error = $"Order workflow '{orderId}' not found" });
    }
})
.WithName("GetOrderHistory")
.WithOpenApi();

app.Run();

public record WorkflowRequest(string Input);
public record OrderRequest(string OrderId, string CustomerEmail, decimal Amount);
