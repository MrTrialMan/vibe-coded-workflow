namespace WorkflowExperiment.Worker.Workflows.OrderProcessing;

public record TransitionRecord(
    OrderState FromState,
    OrderState ToState,
    string Signal,
    DateTime Timestamp);
