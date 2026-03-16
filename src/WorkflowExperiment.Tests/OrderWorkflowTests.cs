using Microsoft.Extensions.Logging;
using Temporalio.Client;
using Temporalio.Testing;
using Temporalio.Worker;
using WorkflowExperiment.Worker.Workflows.OrderProcessing;

namespace WorkflowExperiment.Tests;

public class OrderWorkflowTests : IAsyncLifetime
{
    private WorkflowEnvironment _env = null!;

    public async Task InitializeAsync()
    {
        _env = await WorkflowEnvironment.StartLocalAsync();
    }

    public async Task DisposeAsync()
    {
        await _env.DisposeAsync();
    }

    private async Task<WorkflowHandle<OrderWorkflow>> StartWorkflowAsync(
        TemporalWorker worker, string orderId = "test-order")
    {
        var input = new OrderWorkflowInput(orderId, "test@example.com", 99.99m);
        return await _env.Client.StartWorkflowAsync(
            (OrderWorkflow wf) => wf.RunAsync(input),
            new WorkflowOptions
            {
                Id = $"order-{orderId}",
                TaskQueue = worker.Options.TaskQueue!
            });
    }

    private TemporalWorker CreateWorker()
    {
        var activities = new OrderActivities(
            LoggerFactory.Create(b => b.AddConsole()).CreateLogger<OrderActivities>());
        return new TemporalWorker(
            _env.Client,
            new TemporalWorkerOptions($"test-{Guid.NewGuid():N}")
                .AddWorkflow<OrderWorkflow>()
                .AddAllActivities(activities));
    }

    // --- Happy path: full delivery ---

    [Fact]
    public async Task HappyPath_PendingToDelivered()
    {
        using var worker = CreateWorker();
        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartWorkflowAsync(worker);

            await handle.SignalAsync(wf => wf.SubmitOrderAsync());
            await AssertStateAsync(handle, OrderState.Confirmed);

            await handle.SignalAsync(wf => wf.ProcessPaymentAsync());
            await AssertStateAsync(handle, OrderState.PaymentProcessed);

            await handle.SignalAsync(wf => wf.ShipOrderAsync());
            await AssertStateAsync(handle, OrderState.Shipped);

            await handle.SignalAsync(wf => wf.DeliverOrderAsync());
            await AssertStateAsync(handle, OrderState.DeliveryPendingApproval);

            await handle.SignalAsync(wf => wf.ApproveDeliveryAsync());

            var result = await handle.GetResultAsync<string>();
            Assert.Equal("Order test-order completed in state: Delivered", result);
        });
    }

    // --- Cancellation from Pending ---

    [Fact]
    public async Task Cancel_FromPending()
    {
        using var worker = CreateWorker();
        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartWorkflowAsync(worker, "cancel-pending");
            await handle.SignalAsync(wf => wf.CancelOrderAsync());

            var result = await handle.GetResultAsync<string>();
            Assert.Equal("Order cancel-pending completed in state: Cancelled", result);
        });
    }

    // --- Cancellation from Confirmed ---

    [Fact]
    public async Task Cancel_FromConfirmed()
    {
        using var worker = CreateWorker();
        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartWorkflowAsync(worker, "cancel-confirmed");

            await handle.SignalAsync(wf => wf.SubmitOrderAsync());
            await AssertStateAsync(handle, OrderState.Confirmed);

            await handle.SignalAsync(wf => wf.CancelOrderAsync());

            var result = await handle.GetResultAsync<string>();
            Assert.Equal("Order cancel-confirmed completed in state: Cancelled", result);
        });
    }

    // --- Cancellation from PaymentProcessed (triggers refund + cancellation) ---

    [Fact]
    public async Task Cancel_FromPaymentProcessed()
    {
        using var worker = CreateWorker();
        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartWorkflowAsync(worker, "cancel-paid");

            await handle.SignalAsync(wf => wf.SubmitOrderAsync());
            await AssertStateAsync(handle, OrderState.Confirmed);

            await handle.SignalAsync(wf => wf.ProcessPaymentAsync());
            await AssertStateAsync(handle, OrderState.PaymentProcessed);

            await handle.SignalAsync(wf => wf.CancelOrderAsync());

            var result = await handle.GetResultAsync<string>();
            Assert.Equal("Order cancel-paid completed in state: Cancelled", result);
        });
    }

    // --- Delivery rejection returns to Shipped, then approve ---

    [Fact]
    public async Task DeliveryRejected_ReturnsToShipped_ThenApproved()
    {
        using var worker = CreateWorker();
        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartWorkflowAsync(worker, "reject-delivery");

            await handle.SignalAsync(wf => wf.SubmitOrderAsync());
            await AssertStateAsync(handle, OrderState.Confirmed);

            await handle.SignalAsync(wf => wf.ProcessPaymentAsync());
            await AssertStateAsync(handle, OrderState.PaymentProcessed);

            await handle.SignalAsync(wf => wf.ShipOrderAsync());
            await AssertStateAsync(handle, OrderState.Shipped);

            await handle.SignalAsync(wf => wf.DeliverOrderAsync());
            await AssertStateAsync(handle, OrderState.DeliveryPendingApproval);

            // Reject — should go back to Shipped
            await handle.SignalAsync(wf => wf.RejectDeliveryAsync());
            await AssertStateAsync(handle, OrderState.Shipped);

            // Retry delivery and approve
            await handle.SignalAsync(wf => wf.DeliverOrderAsync());
            await AssertStateAsync(handle, OrderState.DeliveryPendingApproval);

            await handle.SignalAsync(wf => wf.ApproveDeliveryAsync());

            var result = await handle.GetResultAsync<string>();
            Assert.Equal("Order reject-delivery completed in state: Delivered", result);
        });
    }

    // --- Query: initial state ---

    [Fact]
    public async Task QueryState_ReturnsPending_Initially()
    {
        using var worker = CreateWorker();
        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartWorkflowAsync(worker, "query-initial");
            await Task.Delay(300);

            var state = await handle.QueryAsync(wf => wf.GetCurrentState());
            Assert.Equal(OrderState.Pending, state);
        });
    }

    // --- Query: transition history ---

    [Fact]
    public async Task TransitionHistory_RecordsAllTransitions()
    {
        using var worker = CreateWorker();
        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartWorkflowAsync(worker, "history-test");

            await handle.SignalAsync(wf => wf.SubmitOrderAsync());
            await AssertStateAsync(handle, OrderState.Confirmed);

            await handle.SignalAsync(wf => wf.ProcessPaymentAsync());
            await AssertStateAsync(handle, OrderState.PaymentProcessed);

            await handle.SignalAsync(wf => wf.ShipOrderAsync());
            await AssertStateAsync(handle, OrderState.Shipped);

            var history = await handle.QueryAsync(wf => wf.GetTransitionHistory());

            Assert.Equal(3, history.Count);

            Assert.Equal(OrderState.Pending, history[0].FromState);
            Assert.Equal(OrderState.Confirmed, history[0].ToState);
            Assert.Equal("SubmitOrder", history[0].Signal);

            Assert.Equal(OrderState.Confirmed, history[1].FromState);
            Assert.Equal(OrderState.PaymentProcessed, history[1].ToState);
            Assert.Equal("ProcessPayment", history[1].Signal);

            Assert.Equal(OrderState.PaymentProcessed, history[2].FromState);
            Assert.Equal(OrderState.Shipped, history[2].ToState);
            Assert.Equal("ShipOrder", history[2].Signal);

            Assert.True(history[0].Timestamp <= history[1].Timestamp);
            Assert.True(history[1].Timestamp <= history[2].Timestamp);
        });
    }

    // --- Helpers ---

    private static async Task AssertStateAsync(WorkflowHandle<OrderWorkflow> handle, OrderState expected)
    {
        await Task.Delay(500);
        var state = await handle.QueryAsync(wf => wf.GetCurrentState());
        Assert.Equal(expected, state);
    }
}
