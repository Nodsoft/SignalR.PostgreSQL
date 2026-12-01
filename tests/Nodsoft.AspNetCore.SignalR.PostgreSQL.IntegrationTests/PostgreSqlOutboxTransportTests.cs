using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Nodsoft.AspNetCore.SignalR.PostgreSQL.IntegrationTests;

[ClassDataSource<PostgreSqlAspireFixture>(Shared = SharedType.PerTestSession)]
[NotInParallel]
public sealed class PostgreSqlOutboxTransportTests(PostgreSqlAspireFixture fixture)
{
    private const string OutboxTable = "signalr_transport_test_outbox";
    private const string ClientMethod = "ReceivePayload";
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(15);

    [Test]
    [Arguments(7500, false)]
    [Arguments(7501, true)]
    public async Task SerializedByteBoundary_SelectsExpectedTransport(int expectedSize, bool usesOutbox, CancellationToken cancellationToken)
    {
        await using var dataSource = await fixture.CreateDataSourceAsync(cancellationToken);
        await using var listener = await dataSource.OpenConnectionAsync(cancellationToken);
        await ListenAsync(listener, "signalr__outboxboundaryhub", cancellationToken);

        var options = Options.Create(new PostgreSqlBackplaneOptions { DataSource = dataSource, OutboxTableName = OutboxTable });
        await using var sender = new PostgreSqlHubLifetimeManager<OutboxBoundaryHub>(options,
            NullLogger<PostgreSqlHubLifetimeManager<OutboxBoundaryHub>>.Instance);

        // Measure the actual envelope overhead, including method, arguments, and routing fields.
        await sender.SendAllAsync(ClientMethod, [string.Empty], cancellationToken);
        string emptyEnvelope = await ReceiveNotificationAsync(listener, cancellationToken);
        string argument = new('a', expectedSize - Encoding.UTF8.GetByteCount(emptyEnvelope));

        await sender.SendAllAsync(ClientMethod, [argument], cancellationToken);
        string notification = await ReceiveNotificationAsync(listener, cancellationToken);
        using var wire = JsonDocument.Parse(notification);
        bool hasOutboxId = wire.RootElement.TryGetProperty("outboxId", out var outboxId);
        await Assert.That(hasOutboxId).IsEqualTo(usesOutbox);

        string payload = hasOutboxId
            ? await ReadOutboxPayloadAsync(dataSource, outboxId.GetString()!, cancellationToken)
            : notification;
        await Assert.That(Encoding.UTF8.GetByteCount(payload)).IsEqualTo(expectedSize);
        using var message = JsonDocument.Parse(payload);
        await Assert.That(message.RootElement.GetProperty("methodName").GetString()).IsEqualTo(ClientMethod);
        await Assert.That(message.RootElement.GetProperty("args")[0].GetString()).IsEqualTo(argument);
    }

    [Test]
    public async Task PayloadOverEightKiB_RoundTripsExactlyToClientsOnBothInstances(CancellationToken cancellationToken)
    {
        await using var publisherSource = await fixture.CreateDataSourceAsync(cancellationToken);
        await using var receiverSource = await fixture.CreateDataSourceAsync(cancellationToken);
        await using var observer = await publisherSource.OpenConnectionAsync(cancellationToken);
        await ListenAsync(observer, "signalr__outboxtransporthub", cancellationToken);

        var publisherLogger = new ListenerReadyLogger();
        var receiverLogger = new ListenerReadyLogger();
        await using var publisher = CreateServer(publisherSource, publisherLogger);
        await using var receiver = CreateServer(receiverSource, receiverLogger);
        await publisher.StartAsync(cancellationToken);
        await receiver.StartAsync(cancellationToken);

        await using var publisherClient = CreateClient(publisher);
        await using var receiverClient = CreateClient(receiver);
        var localDelivery = new TaskCompletionSource<(string Text, byte[] Bytes)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var remoteDelivery = new TaskCompletionSource<(string Text, byte[] Bytes)>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var localSubscription = publisherClient.On<string, byte[]>(ClientMethod, (text, bytes) => { localDelivery.TrySetResult((text, bytes)); });
        using var remoteSubscription = receiverClient.On<string, byte[]>(ClientMethod, (text, bytes) => { remoteDelivery.TrySetResult((text, bytes)); });

        await publisherClient.StartAsync(cancellationToken);
        await receiverClient.StartAsync(cancellationToken);
        // A completed invocation confirms that each client has been registered with its manager.
        await publisherClient.InvokeAsync(nameof(OutboxTransportHub.Ready), cancellationToken);
        await receiverClient.InvokeAsync(nameof(OutboxTransportHub.Ready), cancellationToken);
        await Task.WhenAll(publisherLogger.Ready, receiverLogger.Ready).WaitAsync(DeliveryTimeout, cancellationToken);

        string expectedText = new string('x', 9 * 1024) + "é 漢 🚀";
        byte[] expectedBytes = Enumerable.Range(0, 1024).Select(value => (byte)(value % 256)).ToArray();
        var hub = publisher.Services.GetRequiredService<IHubContext<OutboxTransportHub>>();
        await hub.Clients.All.SendAsync(ClientMethod, expectedText, expectedBytes, cancellationToken);

        string notification = await ReceiveNotificationAsync(observer, cancellationToken);
        using var marker = JsonDocument.Parse(notification);
        string id = marker.RootElement.GetProperty("outboxId").GetString()!;
        string stagedPayload = await ReadOutboxPayloadAsync(publisherSource, id, cancellationToken);
        await Assert.That(Encoding.UTF8.GetByteCount(stagedPayload) > 8192).IsTrue();

        var deliveries = await Task.WhenAll(localDelivery.Task, remoteDelivery.Task).WaitAsync(DeliveryTimeout, cancellationToken);
        foreach (var delivery in deliveries)
        {
            await Assert.That(delivery.Text).IsEqualTo(expectedText);
            await Assert.That(delivery.Bytes.SequenceEqual(expectedBytes)).IsTrue();
        }
    }

    private static async Task ListenAsync(NpgsqlConnection connection, string channel, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = $"LISTEN {channel}";
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<string> ReceiveNotificationAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        string? payload = null;
        void Capture(object _, NpgsqlNotificationEventArgs args) => payload = args.Payload;

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(DeliveryTimeout);
        connection.Notification += Capture;
        try
        {
            while (payload is null)
            {
                await connection.WaitAsync(timeout.Token);
            }

            return payload;
        }
        finally
        {
            connection.Notification -= Capture;
        }
    }

    private static async Task<string> ReadOutboxPayloadAsync(NpgsqlDataSource dataSource, string id, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand($"SELECT payload FROM {OutboxTable} WHERE id = @id");
        command.Parameters.AddWithValue("id", id);
        return (string?)await command.ExecuteScalarAsync(cancellationToken)
            ?? throw new InvalidOperationException($"Expected outbox row '{id}' to be visible after NOTIFY.");
    }

    private static WebApplication CreateServer(NpgsqlDataSource dataSource, ListenerReadyLogger listenerLogger)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Services.AddSingleton<ILogger<PostgreSqlHubLifetimeManager<OutboxTransportHub>>>(listenerLogger);
        builder.Services.AddSignalR().AddPostgreSqlBackplane(options =>
        {
            options.DataSource = dataSource;
            options.OutboxTableName = OutboxTable;
        });

        var app = builder.Build();
        app.MapHub<OutboxTransportHub>("/hub");
        return app;
    }

    private static HubConnection CreateClient(WebApplication app)
    {
        var server = app.GetTestServer();
        return new HubConnectionBuilder()
            .WithUrl(new Uri(server.BaseAddress, "/hub"), options =>
            {
                options.Transports = HttpTransportType.LongPolling;
                options.HttpMessageHandlerFactory = _ => server.CreateHandler();
            })
            .Build();
    }

    private sealed class ListenerReadyLogger : ILogger<PostgreSqlHubLifetimeManager<OutboxTransportHub>>
    {
        private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Ready => _ready.Task;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel == LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel) && formatter(state, exception).StartsWith("PostgreSQL backplane listening on channel ", StringComparison.Ordinal))
            {
                _ready.TrySetResult();
            }
        }
    }

    public sealed class OutboxBoundaryHub : Hub;

    public sealed class OutboxTransportHub : Hub
    {
        public Task Ready() => Task.CompletedTask;
    }
}
