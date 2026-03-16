using Temporalio.Common;
using Temporalio.Exceptions;
using Temporalio.Workflows;

namespace WorkflowExperiment.Worker.Workflows.OrderProcessing;

[Workflow]
public class OrderWorkflow
{
    private static readonly ActivityOptions DefaultActivityOptions = new()
    {
        StartToCloseTimeout = TimeSpan.FromMinutes(5)
    };

    private static readonly Dictionary<(OrderState From, string Signal), OrderState> TransitionTable = new()
    {
        { (OrderState.Pending, "SubmitOrder"), OrderState.Confirmed },
        { (OrderState.Confirmed, "ProcessPayment"), OrderState.PaymentProcessed },
        { (OrderState.PaymentProcessed, "ShipOrder"), OrderState.Shipped },
        { (OrderState.Shipped, "DeliverOrder"), OrderState.DeliveryPendingApproval },
        { (OrderState.DeliveryPendingApproval, "ApproveDelivery"), OrderState.Delivered },
        { (OrderState.DeliveryPendingApproval, "RejectDelivery"), OrderState.Shipped },
        { (OrderState.Pending, "CancelOrder"), OrderState.Cancelled },
        { (OrderState.Confirmed, "CancelOrder"), OrderState.Cancelled },
        { (OrderState.PaymentProcessed, "CancelOrder"), OrderState.Cancelled },
        { (OrderState.Delivered, "RefundOrder"), OrderState.Refunded },
    };

    private OrderState _currentState;
    private readonly List<TransitionRecord> _transitionHistory = [];
    private OrderWorkflowInput _input = null!;

    [WorkflowRun]
    public async Task<string> RunAsync(OrderWorkflowInput input)
    {
        _input = input;
        _currentState = OrderState.Pending;

        await Workflow.WaitConditionAsync(() =>
            _currentState is OrderState.Delivered
                or OrderState.Cancelled
                or OrderState.Refunded);

        return $"Order {_input.OrderId} completed in state: {_currentState}";
    }

    [WorkflowSignal]
    public async Task SubmitOrderAsync() => await TransitionAsync("SubmitOrder");

    [WorkflowSignal]
    public async Task ProcessPaymentAsync() => await TransitionAsync("ProcessPayment");

    [WorkflowSignal]
    public async Task ShipOrderAsync() => await TransitionAsync("ShipOrder");

    [WorkflowSignal]
    public async Task DeliverOrderAsync() => await TransitionAsync("DeliverOrder");

    [WorkflowSignal]
    public async Task ApproveDeliveryAsync() => await TransitionAsync("ApproveDelivery");

    [WorkflowSignal]
    public async Task RejectDeliveryAsync() => await TransitionAsync("RejectDelivery");

    [WorkflowSignal]
    public async Task CancelOrderAsync() => await TransitionAsync("CancelOrder");

    [WorkflowSignal]
    public async Task RefundOrderAsync() => await TransitionAsync("RefundOrder");

    [WorkflowQuery]
    public OrderState GetCurrentState() => _currentState;

    [WorkflowQuery]
    public List<TransitionRecord> GetTransitionHistory() => _transitionHistory;

    private async Task TransitionAsync(string signal)
    {
        if (!TransitionTable.TryGetValue((_currentState, signal), out var targetState))
        {
            throw new ApplicationFailureException(
                $"Illegal transition: cannot apply '{signal}' in state '{_currentState}'",
                nonRetryable: true);
        }

        var fromState = _currentState;

        await ExecuteTransitionActivitiesAsync(fromState, targetState);

        _currentState = targetState;
        _transitionHistory.Add(new TransitionRecord(fromState, targetState, signal, Workflow.UtcNow));
    }

    private async Task ExecuteTransitionActivitiesAsync(OrderState from, OrderState to)
    {
        switch (from, to)
        {
            case (OrderState.Pending, OrderState.Confirmed):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.SendOrderConfirmationEmailAsync(_input.OrderId, _input.CustomerEmail),
                    DefaultActivityOptions);
                break;

            case (OrderState.Confirmed, OrderState.PaymentProcessed):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.ChargePaymentAsync(_input.OrderId, _input.Amount),
                    DefaultActivityOptions);
                break;

            case (OrderState.PaymentProcessed, OrderState.Shipped):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.NotifyShipmentAsync(_input.OrderId, _input.CustomerEmail),
                    DefaultActivityOptions);
                break;

            case (OrderState.Shipped, OrderState.DeliveryPendingApproval):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.RequestDeliveryApprovalAsync(_input.OrderId, _input.CustomerEmail),
                    DefaultActivityOptions);
                break;

            case (OrderState.DeliveryPendingApproval, OrderState.Delivered):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.SendDeliveryConfirmationAsync(_input.OrderId, _input.CustomerEmail),
                    DefaultActivityOptions);
                break;

            case (OrderState.Pending, OrderState.Cancelled):
            case (OrderState.Confirmed, OrderState.Cancelled):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.SendCancellationEmailAsync(_input.OrderId, _input.CustomerEmail),
                    DefaultActivityOptions);
                break;

            case (OrderState.PaymentProcessed, OrderState.Cancelled):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.RefundPaymentAsync(_input.OrderId, _input.Amount),
                    DefaultActivityOptions);
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.SendCancellationEmailAsync(_input.OrderId, _input.CustomerEmail),
                    DefaultActivityOptions);
                break;

            case (OrderState.Delivered, OrderState.Refunded):
                await Workflow.ExecuteActivityAsync(
                    (OrderActivities act) => act.RefundPaymentAsync(_input.OrderId, _input.Amount),
                    DefaultActivityOptions);
                break;
        }
    }
}
