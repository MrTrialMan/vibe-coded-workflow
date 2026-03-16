namespace WorkflowExperiment.Worker.Workflows.OrderProcessing;

public enum OrderState
{
    Pending,
    Confirmed,
    PaymentProcessed,
    Shipped,
    DeliveryPendingApproval,
    Delivered,
    Cancelled,
    Refunded
}
