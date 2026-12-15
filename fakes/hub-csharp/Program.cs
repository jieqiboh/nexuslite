// fakehub in C#: the smallest real ASP.NET Core SignalR hub that nexuslite can talk to.
// Same contract as fakes/fakehub.py, but the SignalR framework does the protocol work
// (handshake, framing, pings, groups). Uses only the shared ASP.NET Core framework, no NuGet packages.
//
//   dotnet run -- --urls http://127.0.0.1:9000      then point nexuslite at ws://127.0.0.1:9000/hub

using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR();
builder.Services.AddSingleton<LastValues>();
var app = builder.Build();
app.UseWebSockets();
app.MapHub<TopicHub>("/hub");
app.Run();

/// Last value per topic, shared by every connection (a hub instance lives for one call only).
public class LastValues : ConcurrentDictionary<string, (JsonElement Value, long Ts, string From)> { }

/// One SignalR group per topic. Clients call these methods by name.
public class TopicHub(LastValues last, ILogger<TopicHub> log) : Hub
{
    public async Task Subscribe(string topic)
    {
        await Groups.AddToGroupAsync(Context.ConnectionId, topic);
        if (last.TryGetValue(topic, out var v)) // replay the last value straight away
            await Clients.Caller.SendAsync("ReceiveValue", topic, v.Value, v.Ts, v.From);
    }

    public Task Unsubscribe(string topic) => Groups.RemoveFromGroupAsync(Context.ConnectionId, topic);

    public Task Publish(string topic, JsonElement value, long ts)
    {
        last[topic] = (value, ts, Context.ConnectionId);
        return Clients.OthersInGroup(topic).SendAsync("ReceiveValue", topic, value, ts, Context.ConnectionId);
    }

    /// Test helper for the fault drills: send the caller every topic's last value.
    public Task AdminDump() => Clients.Caller.SendAsync("Dump", last.ToDictionary(kv => kv.Key, kv => kv.Value.Value));

    public override Task OnConnectedAsync() { log.LogInformation("{Id} connected", Context.ConnectionId); return Task.CompletedTask; }
    public override Task OnDisconnectedAsync(Exception? e) { log.LogInformation("{Id} disconnected", Context.ConnectionId); return Task.CompletedTask; }
}
