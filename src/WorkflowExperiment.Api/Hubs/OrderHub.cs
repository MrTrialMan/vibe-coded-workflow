using Microsoft.AspNetCore.SignalR;

namespace WorkflowExperiment.Api.Hubs;

public class OrderHub : Hub
{
    public async Task WatchOrder(string orderId)
    {
        await Groups.AddToGroupAsync(Context.ConnectionId, $"order-{orderId}");
    }

    public async Task UnwatchOrder(string orderId)
    {
        await Groups.RemoveFromGroupAsync(Context.ConnectionId, $"order-{orderId}");
    }
}
