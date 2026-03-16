namespace WorkflowExperiment.Worker.Workflows.OrderProcessing;

public record OrderWorkflowInput(
    string OrderId,
    string CustomerEmail,
    decimal Amount);
