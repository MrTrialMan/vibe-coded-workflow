# WorkflowExperiment

.NET 9 Aspire application with Temporal workflows and Azure Service Bus integration.

## Solution Structure

```
src/
  WorkflowExperiment.AppHost/       # Aspire orchestrator (entry point)
  WorkflowExperiment.ServiceDefaults/ # Shared Aspire defaults (OpenTelemetry, health checks)
  WorkflowExperiment.Worker/        # Temporal workflow worker + Service Bus consumer
  WorkflowExperiment.Api/           # API project
  WorkflowExperiment.Web/           # Web frontend
  WorkflowExperiment.Tests/         # Tests (xUnit)
```

## Build & Run

```bash
# Build the solution
dotnet build WorkflowExperiment.sln

# Run the Aspire AppHost (starts all services + containers)
dotnet run --project src/WorkflowExperiment.AppHost

# Run tests
dotnet test WorkflowExperiment.sln
```

## Key Dependencies

- **Aspire SDK 9.5.2** — orchestration, service defaults
- **Temporalio 1.11.1** — workflow engine (client + worker hosting)
- **InfinityFlow.Aspire.Temporal 0.6.2** — Temporal dev container for Aspire (0.7.0+ requires .NET 10)
- **Aspire.Azure.Messaging.ServiceBus 9.5.2** — Service Bus integration

## Development Notes

- Docker is required (Service Bus emulator + Temporal server run as containers)
- `AddTemporalServerContainer()` returns `Task<>` and must be awaited
- Use `AddServiceBusQueue()` instead of `AddQueue()` (obsolete in 9.5.2)
- AppHost uses `AppHost.cs` (not `Program.cs`)
