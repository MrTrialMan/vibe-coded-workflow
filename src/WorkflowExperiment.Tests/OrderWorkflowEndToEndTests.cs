using System.Net;
using System.Net.Http.Json;
using Aspire.Hosting.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace WorkflowExperiment.Tests;

public class OrderWorkflowEndToEndTests
{
    [Fact]
    public async Task FullOrderLifecycle_ThroughApi()
    {
        var appHost = await DistributedApplicationTestingBuilder
            .CreateAsync<Projects.WorkflowExperiment_AppHost>();

        await using var app = await appHost.BuildAsync();
        var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        await app.StartAsync(cts.Token);

        // Give services time to start and become healthy
        await Task.Delay(TimeSpan.FromSeconds(30), cts.Token);

        var httpClient = app.CreateHttpClient("api");

        var orderId = $"e2e-{Guid.NewGuid():N}"[..16];

        // 1. Create order
        var createResponse = await httpClient.PostAsJsonAsync("/api/orders", new
        {
            orderId,
            customerEmail = "e2e@test.com",
            amount = 42.00m
        }, cts.Token);
        Assert.Equal(HttpStatusCode.Accepted, createResponse.StatusCode);

        // 2. Submit → Confirmed
        await SendSignalAsync(httpClient, orderId, "SubmitOrder", cts.Token);
        await AssertStateAsync(httpClient, orderId, "Confirmed", cts.Token);

        // 3. ProcessPayment → PaymentProcessed
        await SendSignalAsync(httpClient, orderId, "ProcessPayment", cts.Token);
        await AssertStateAsync(httpClient, orderId, "PaymentProcessed", cts.Token);

        // 4. ShipOrder → Shipped
        await SendSignalAsync(httpClient, orderId, "ShipOrder", cts.Token);
        await AssertStateAsync(httpClient, orderId, "Shipped", cts.Token);

        // 5. DeliverOrder → DeliveryPendingApproval
        await SendSignalAsync(httpClient, orderId, "DeliverOrder", cts.Token);
        await AssertStateAsync(httpClient, orderId, "DeliveryPendingApproval", cts.Token);

        // 6. RejectDelivery → back to Shipped
        await SendSignalAsync(httpClient, orderId, "RejectDelivery", cts.Token);
        await AssertStateAsync(httpClient, orderId, "Shipped", cts.Token);

        // 7. DeliverOrder again → DeliveryPendingApproval
        await SendSignalAsync(httpClient, orderId, "DeliverOrder", cts.Token);
        await AssertStateAsync(httpClient, orderId, "DeliveryPendingApproval", cts.Token);

        // 8. ApproveDelivery → Delivered
        await SendSignalAsync(httpClient, orderId, "ApproveDelivery", cts.Token);
        await AssertStateAsync(httpClient, orderId, "Delivered", cts.Token);

        // 9. Verify full transition history
        var historyResponse = await httpClient.GetFromJsonAsync<HistoryPayload>(
            $"/api/orders/{orderId}/history", cts.Token);

        Assert.NotNull(historyResponse);
        Assert.Equal(7, historyResponse.Transitions.Count);

        Assert.Equal("Pending", historyResponse.Transitions[0].From);
        Assert.Equal("Confirmed", historyResponse.Transitions[0].To);
        Assert.Equal("Delivered", historyResponse.Transitions[^1].To);
    }

    private static async Task SendSignalAsync(
        HttpClient client, string orderId, string signal, CancellationToken ct)
    {
        var response = await client.PostAsync(
            $"/api/orders/{orderId}/signal/{signal}", null, ct);
        response.EnsureSuccessStatusCode();
    }

    private static async Task AssertStateAsync(
        HttpClient client, string orderId, string expected, CancellationToken ct)
    {
        // The signal endpoint already waits 200ms and queries state,
        // but give a little extra time for activity execution
        await Task.Delay(300, ct);

        var stateResponse = await client.GetFromJsonAsync<StatePayload>(
            $"/api/orders/{orderId}/state", ct);

        Assert.NotNull(stateResponse);
        Assert.Equal(expected, stateResponse.State);
    }

    private record StatePayload(string? OrderId, string? State);
    private record HistoryPayload(string? OrderId, List<TransitionPayload> Transitions);
    private record TransitionPayload(string? From, string? To, string? Signal, DateTime? Timestamp);
}
