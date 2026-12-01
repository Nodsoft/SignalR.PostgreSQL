using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace Nodsoft.AspNetCore.SignalR.PostgreSQL.IntegrationTests;

[ClassDataSource<PostgreSqlAspireFixture>(Shared = SharedType.PerTestSession)]
[NotInParallel]
public sealed class PostgreSqlOutboxLifecycleTests(PostgreSqlAspireFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(20);
    private static readonly string LargeArgument = new('x', 9_000);

    private readonly string _outboxTable = $"outbox_{Guid.NewGuid():N}";
    private NpgsqlDataSource? _database;

    [Test]
    public async Task OutboxTable_IsCreatedAsUnlogged(CancellationToken cancellationToken)
    {
        NpgsqlDataSource database = await OpenDatabaseAsync(cancellationToken);
        using CancellationTokenSource deadline = CreateDeadline(cancellationToken);
        CancellationToken token = deadline.Token;
        await using var manager = await StartManagerAsync(database, token);

        await using var command = database.CreateCommand("""
            SELECT relpersistence::text
            FROM pg_catalog.pg_class
            WHERE oid = pg_catalog.to_regclass(@outbox_table)
            """);
        command.Parameters.AddWithValue("outbox_table", _outboxTable);
        var persistence = (string?)await command.ExecuteScalarAsync(token);

        await Assert.That(persistence).IsEqualTo("u");
    }

    [Test]
    public async Task DelayedOutboxRead_PreservesNotificationOrder(CancellationToken cancellationToken)
    {
        NpgsqlDataSource database = await OpenDatabaseAsync(cancellationToken);
        await using NpgsqlDataSource peerSource = await CreatePeerDataSourceAsync(cancellationToken);
        using CancellationTokenSource deadline = CreateDeadline(cancellationToken);
        CancellationToken token = deadline.Token;
        await using var publisher = await StartManagerAsync(database, token);
        await using var peer = await StartManagerAsync(peerSource, token);
        var client = new OrderedClient();
        await peer.OnConnectedAsync(client);
        Task<InvocationMessage> firstDelivery = client.ReadAsync(token).AsTask();

        // LISTEN holds one pool slot. Borrowing the other prevents the peer's SELECT from running.
        await using (NpgsqlConnection fetchGate = await peerSource.OpenConnectionAsync(token))
        {
            await publisher.SendConnectionAsync(client.ConnectionId, "large", [LargeArgument], token);
            await publisher.SendConnectionAsync(client.ConnectionId, "inline", [], token);

            // Give the inline notification time to arrive while the earlier fetch is blocked.
            await Task.WhenAny(firstDelivery, Task.Delay(TimeSpan.FromSeconds(1), token));
        }

        InvocationMessage first = await firstDelivery;
        await Assert.That(first.Target).IsEqualTo("large");
        InvocationMessage second = await client.ReadAsync(token);
        await Assert.That(second.Target).IsEqualTo("inline");
    }

    [Test]
    public async Task PublisherShutdown_RetainsOutboxRowUntilExpiry(CancellationToken cancellationToken)
    {
        NpgsqlDataSource database = await OpenDatabaseAsync(cancellationToken);
        await using NpgsqlDataSource peerSource = await CreatePeerDataSourceAsync(cancellationToken);
        using CancellationTokenSource deadline = CreateDeadline(cancellationToken);
        CancellationToken token = deadline.Token;
        await using var peer = await StartManagerAsync(peerSource, token);
        var client = new OrderedClient();
        await peer.OnConnectedAsync(client);

        await using (NpgsqlConnection fetchGate = await peerSource.OpenConnectionAsync(token))
        {
            await using (var publisher = await StartManagerAsync(database, token, outboxExpiry: TimeSpan.FromSeconds(5)))
            {
                await publisher.SendConnectionAsync(client.ConnectionId, "large", [LargeArgument], token);
            }

            // Allow time for any cleanup triggered by disposal before the peer can fetch the row.
            await Task.Delay(TimeSpan.FromSeconds(1), token);
            await Assert.That(await CountRowsAsync(database, token)).IsEqualTo(1L);
        }

        InvocationMessage delivery = await client.ReadAsync(token);
        await Assert.That(delivery.Target).IsEqualTo("large");

        while (await CountRowsAsync(database, token) != 0)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(50), token);
        }
    }

    [Test]
    public async Task ListenerReconnect_ReceivesNewOutboxMessage(CancellationToken cancellationToken)
    {
        NpgsqlDataSource database = await OpenDatabaseAsync(cancellationToken);
        await using NpgsqlDataSource peerSource = await CreatePeerDataSourceAsync(cancellationToken);
        using CancellationTokenSource deadline = CreateDeadline(cancellationToken);
        CancellationToken token = deadline.Token;
        var peerLog = new LifecycleLogger();
        await using var publisher = await StartManagerAsync(database, token);
        await using var peer = await StartManagerAsync(peerSource, token, peerLog);
        var client = new OrderedClient();
        await peer.OnConnectedAsync(client);

        await publisher.SendConnectionAsync(client.ConnectionId, "beforeReconnect", [LargeArgument], token);
        InvocationMessage before = await client.ReadAsync(token);
        await Assert.That(before.Target).IsEqualTo("beforeReconnect");

        await using NpgsqlCommand terminate = database.CreateCommand("""
            SELECT pg_terminate_backend(pid, 5000)
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND application_name = @application_name
              AND query LIKE 'LISTEN %'
            """);
        terminate.Parameters.AddWithValue("application_name", _outboxTable);
        bool terminated = await terminate.ExecuteScalarAsync(token) is true;
        await Assert.That(terminated).IsTrue();
        await peerLog.Reconnecting.Task.WaitAsync(token);
        await peerLog.Listening.Reader.ReadAsync(token);

        await publisher.SendConnectionAsync(client.ConnectionId, "afterReconnect", [LargeArgument], token);
        InvocationMessage after = await client.ReadAsync(token);
        await Assert.That(after.Target).IsEqualTo("afterReconnect");
    }

    private async Task<NpgsqlDataSource> OpenDatabaseAsync(CancellationToken cancellationToken)
    {
        _database = await fixture.CreateDataSourceAsync(cancellationToken);
        return _database;
    }

    private Task<NpgsqlDataSource> CreatePeerDataSourceAsync(CancellationToken cancellationToken)
        => fixture.CreateDataSourceAsync(cancellationToken, settings =>
        {
            settings.ApplicationName = _outboxTable;
            settings.MaxPoolSize = 2;
            settings.Timeout = (int)TestTimeout.TotalSeconds;
        });

    private async Task<PostgreSqlHubLifetimeManager<OutboxLifecycleHub>> StartManagerAsync(
        NpgsqlDataSource source, CancellationToken cancellationToken, LifecycleLogger? logger = null, TimeSpan? outboxExpiry = null)
    {
        logger ??= new LifecycleLogger();
        var options = Options.Create(new PostgreSqlBackplaneOptions
        {
            DataSource = source,
            OutboxTableName = _outboxTable,
            OutboxExpiry = outboxExpiry ?? TimeSpan.FromMinutes(5),
        });
        var manager = new PostgreSqlHubLifetimeManager<OutboxLifecycleHub>(options, logger);
        try
        {
            await logger.OutboxReady.Task.WaitAsync(cancellationToken);
            await logger.Listening.Reader.ReadAsync(cancellationToken);
            return manager;
        }
        catch
        {
            await manager.DisposeAsync();
            throw;
        }
    }

    private static CancellationTokenSource CreateDeadline(CancellationToken cancellationToken)
    {
        var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TestTimeout);
        return deadline;
    }

    private async Task<long> CountRowsAsync(NpgsqlDataSource database, CancellationToken token)
    {
        await using NpgsqlCommand command = database.CreateCommand($"SELECT count(*) FROM {_outboxTable}");
        return (long)(await command.ExecuteScalarAsync(token))!;
    }

    public async ValueTask DisposeAsync()
    {
        if (_database is not { } database)
        {
            return;
        }

        await using (database)
        {
            using var timeout = new CancellationTokenSource(TestTimeout);
            await using NpgsqlCommand command = database.CreateCommand($"DROP TABLE IF EXISTS {_outboxTable}");
            await command.ExecuteNonQueryAsync(timeout.Token);
        }
    }

    private sealed class OutboxLifecycleHub : Hub;

    private sealed class OrderedClient()
        : HubConnectionContext(new DefaultConnectionContext("client"), new HubConnectionContextOptions(), NullLoggerFactory.Instance)
    {
        private readonly Channel<InvocationMessage> _messages = Channel.CreateUnbounded<InvocationMessage>();

        public ValueTask<InvocationMessage> ReadAsync(CancellationToken token) => _messages.Reader.ReadAsync(token);

        public override ValueTask WriteAsync(HubMessage message, CancellationToken cancellationToken = default)
            => _messages.Writer.WriteAsync((InvocationMessage)message, cancellationToken);
    }

    private sealed class LifecycleLogger : ILogger<PostgreSqlHubLifetimeManager<OutboxLifecycleHub>>
    {
        public Channel<bool> Listening { get; } = Channel.CreateUnbounded<bool>();
        public TaskCompletionSource OutboxReady { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Reconnecting { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            string message = formatter(state, exception);
            if (logLevel == LogLevel.Information && message.StartsWith("PostgreSQL backplane listening on channel ", StringComparison.Ordinal))
            {
                Listening.Writer.TryWrite(true);
            }
            else if (logLevel == LogLevel.Debug && message.StartsWith("Outbox table ", StringComparison.Ordinal))
            {
                OutboxReady.TrySetResult();
            }
            else if (logLevel == LogLevel.Error && message.StartsWith("PostgreSQL backplane listener encountered an error", StringComparison.Ordinal))
            {
                Reconnecting.TrySetResult();
            }
        }
    }
}
