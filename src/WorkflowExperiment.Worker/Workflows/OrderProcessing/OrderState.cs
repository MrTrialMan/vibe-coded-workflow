namespace WorkflowExperiment.Worker.Workflows.OrderProcessing;

public enum OrderState
{
    Pending,
    Confirmed,
    PaymentProcessed,
    Shipped,
    Delivered,
    Cancelled,
    Refunded
}
