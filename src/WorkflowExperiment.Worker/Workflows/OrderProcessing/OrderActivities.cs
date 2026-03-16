using Microsoft.Extensions.Logging;
using Temporalio.Activities;

namespace WorkflowExperiment.Worker.Workflows.OrderProcessing;

public class OrderActivities
{
    private readonly ILogger<OrderActivities> _logger;

    public OrderActivities(ILogger<OrderActivities> logger)
    {
        _logger = logger;
    }

    [Activity]
    public async Task SendOrderConfirmationEmailAsync(string orderId, string email)
    {
        _logger.LogInformation("Sending order confirmation email for {OrderId} to {Email}", orderId, email);
        await Task.Delay(100);
    }

    [Activity]
    public async Task<string> ChargePaymentAsync(string orderId, decimal amount)
    {
        _logger.LogInformation("Charging payment of {Amount:C} for order {OrderId}", amount, orderId);
        await Task.Delay(200);
        var transactionId = $"txn-{Guid.NewGuid():N}";
        _logger.LogInformation("Payment charged. Transaction ID: {TransactionId}", transactionId);
        return transactionId;
    }

    [Activity]
    public async Task NotifyShipmentAsync(string orderId, string email)
    {
        _logger.LogInformation("Sending shipment notification for {OrderId} to {Email}", orderId, email);
        await Task.Delay(100);
    }

    [Activity]
    public async Task RequestDeliveryApprovalAsync(string orderId, string email)
    {
        _logger.LogInformation("Requesting delivery approval for {OrderId} — notifying {Email}", orderId, email);
        await Task.Delay(100);
    }

    [Activity]
    public async Task SendDeliveryConfirmationAsync(string orderId, string email)
    {
        _logger.LogInformation("Sending delivery confirmation for {OrderId} to {Email}", orderId, email);
        await Task.Delay(100);
    }

    [Activity]
    public async Task SendCancellationEmailAsync(string orderId, string email)
    {
        _logger.LogInformation("Sending cancellation email for {OrderId} to {Email}", orderId, email);
        await Task.Delay(100);
    }

    [Activity]
    public async Task RefundPaymentAsync(string orderId, decimal amount)
    {
        _logger.LogInformation("Refunding {Amount:C} for order {OrderId}", amount, orderId);
        await Task.Delay(200);
        _logger.LogInformation("Refund processed for order {OrderId}", orderId);
    }
}
