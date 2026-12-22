using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://0.0.0.0:14445");
var app = builder.Build();
app.UseWebSockets();

var players = new ConcurrentDictionary<int, Player>();
var nextId = 0;

app.MapGet("/", () => "Server dang chay");

app.Map("/ws", async context =>
{
    if (!context.WebSockets.IsWebSocketRequest)
    {
        context.Response.StatusCode = 400;
        return;
    }

    using var socket = await context.WebSockets.AcceptWebSocketAsync();
    var id = Interlocked.Increment(ref nextId);
    var player = new Player(socket);
    players[id] = player;
    Console.WriteLine($"Player {id} vao game");

    try
    {
        await player.Send(JsonSerializer.Serialize(new { type = "welcome", id }));

        var buffer = new byte[4096];
        while (socket.State == WebSocketState.Open)
        {
            var result = await socket.ReceiveAsync(buffer, CancellationToken.None);
            if (result.MessageType == WebSocketMessageType.Close) break;
            // Buoc 1: chi nhan goi tin nho, goi qua lon thi ngat
            if (!result.EndOfMessage) break;

            var text = Encoding.UTF8.GetString(buffer, 0, result.Count);
            try
            {
                if (JsonNode.Parse(text) is not JsonObject msg) continue;
                msg["id"] = id; // server tu gan id, khong tin client
                await Broadcast(msg.ToJsonString(), id);
            }
            catch (JsonException)
            {
                Console.WriteLine($"Player {id} gui goi tin loi");
            }
        }
    }
    catch (WebSocketException)
    {
        // client mat ket noi dot ngot
    }
    finally
    {
        players.TryRemove(id, out _);
        await Broadcast(JsonSerializer.Serialize(new { type = "leave", id }), id);
        Console.WriteLine($"Player {id} thoat");
    }
});

app.Run();

async Task Broadcast(string json, int exceptId)
{
    foreach (var (otherId, other) in players)
    {
        if (otherId == exceptId) continue;
        try { await other.Send(json); }
        catch (WebSocketException) { }
    }
}

class Player(WebSocket socket)
{
    private readonly SemaphoreSlim gate = new(1, 1);

    public async Task Send(string json)
    {
        await gate.WaitAsync(); // moi socket chi duoc gui 1 goi tai 1 thoi diem
        try
        {
            if (socket.State == WebSocketState.Open)
                await socket.SendAsync(Encoding.UTF8.GetBytes(json),
                    WebSocketMessageType.Text, true, CancellationToken.None);
        }
        finally { gate.Release(); }
    }
}