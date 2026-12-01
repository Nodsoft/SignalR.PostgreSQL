using System.Text.Json;
using Microsoft.Extensions.Logging;

namespace Nodsoft.AspNetCore.SignalR.PostgreSQL.IntegrationTests;

/// <summary>
/// Integration tests for <see cref="PostgreSqlHubLifetimeManager{THub}"/> that exercise
/// the full LISTEN/NOTIFY round-trip using a real PostgreSQL instance provided by
/// <see cref="PostgreSqlAspireFixture"/>.
/// <para>
/// These tests verify:
/// <list type="bullet">
///   <item>Messages sent via <c>Send*</c> methods are delivered to the correct local connections.</item>
///   <item>Cross-instance delivery: a message published by one manager instance is received by another manager instance sharing the same channel.</item>
///   <item>Exclusion lists, group membership, and user routing all behave correctly end-to-end.</item>
/// </list>
/// </para>
/// </summary>
[ClassDataSource<PostgreSqlAspireFixture>(Shared = SharedType.PerTestSession)]
// The backplane derives its PostgreSQL channel from ChatHub, so these tests share it.
[NotInParallel]
public sealed class PostgreSqlBackplaneIntegrationTests(PostgreSqlAspireFixture fixture) : IAsyncDisposable
{
    /// <summary>
    /// Maximum time to wait for a PostgreSQL notification to be delivered to a local connection.
    /// In most environments notifications arrive within a few hundred milliseconds.
    /// </summary>
    private static readonly TimeSpan DeliveryTimeout = TimeSpan.FromSeconds(10);

    private readonly List<IAsyncDisposable> _resources = [];

    // ── Helpers ──────────────────────────────────────────────────────────────

    private async Task<PostgreSqlHubLifetimeManager<ChatHub>> CreateManagerAsync(CancellationToken cancellationToken)
    {
        var dataSource = await fixture.CreateDataSourceAsync(cancellationToken);
        _resources.Add(dataSource);

        var logger = new ListenerLogger();
        var options = Options.Create(new PostgreSqlBackplaneOptions { DataSource = dataSource });
        var manager = new PostgreSqlHubLifetimeManager<ChatHub>(options, logger);
        _resources.Add(manager);

        await logger.Ready.WaitAsync(DeliveryTimeout, cancellationToken);
        return manager;
    }

    private static CancellationTokenSource CreateDeliveryCancellation(CancellationToken cancellationToken)
    {
        var delivery = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        delivery.CancelAfter(DeliveryTimeout);
        return delivery;
    }

    private sealed class ListenerLogger : ILogger<PostgreSqlHubLifetimeManager<ChatHub>>
    {
        private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Ready => _ready.Task;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel == LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel) && formatter(state, exception)
                .StartsWith("PostgreSQL backplane listening on channel ", StringComparison.Ordinal))
            {
                _ready.TrySetResult();
            }
        }
    }

    // ── SendAllAsync ──────────────────────────────────────────────────────────

    [Test]
    public async Task SendAllAsync_DeliversToAllLocalConnections(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var conn1 = new FakeHubConnectionContext("sa-1");
        var conn2 = new FakeHubConnectionContext("sa-2");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);

        await manager.SendAllAsync("broadcast", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await conn1.WaitForMessageAsync(delivery.Token);
        await conn2.WaitForMessageAsync(delivery.Token);

        var message = await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).HasSingleItem();
        var inv = (await Assert.That(message).IsTypeOf<InvocationMessage>())!;
        await Assert.That(inv.Target).IsEqualTo("broadcast");
    }

    [Test]
    public async Task SendAllExceptAsync_ExcludesSpecifiedConnections(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var conn1 = new FakeHubConnectionContext("sae-1");
        var conn2 = new FakeHubConnectionContext("sae-2");
        var conn3 = new FakeHubConnectionContext("sae-3");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.OnConnectedAsync(conn3);

        await manager.SendAllExceptAsync("greet", [], ["sae-2"], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await conn1.WaitForMessageAsync(delivery.Token);
        await conn3.WaitForMessageAsync(delivery.Token);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).IsEmpty();
        await Assert.That(conn3.ReceivedMessages).HasSingleItem();
    }

    // ── SendConnectionAsync ───────────────────────────────────────────────────

    [Test]
    public async Task SendConnectionAsync_DeliversToSpecificConnection(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var target = new FakeHubConnectionContext("sc-target");
        var other = new FakeHubConnectionContext("sc-other");

        await manager.OnConnectedAsync(target);
        await manager.OnConnectedAsync(other);

        await manager.SendConnectionAsync("sc-target", "dm", ["hello"], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await target.WaitForMessageAsync(delivery.Token);

        await Assert.That(target.ReceivedMessages).HasSingleItem();
        await Assert.That(other.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task SendConnectionsAsync_DeliversToMultipleSpecificConnections(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var conn1 = new FakeHubConnectionContext("scs-1");
        var conn2 = new FakeHubConnectionContext("scs-2");
        var conn3 = new FakeHubConnectionContext("scs-3");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.OnConnectedAsync(conn3);

        await manager.SendConnectionsAsync(["scs-1", "scs-3"], "ping", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await conn1.WaitForMessageAsync(delivery.Token);
        await conn3.WaitForMessageAsync(delivery.Token);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).IsEmpty();
        await Assert.That(conn3.ReceivedMessages).HasSingleItem();
    }

    // ── SendGroupAsync ────────────────────────────────────────────────────────

    [Test]
    public async Task SendGroupAsync_DeliversToGroupMembers(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var member1 = new FakeHubConnectionContext("sg-m1");
        var member2 = new FakeHubConnectionContext("sg-m2");
        var nonMember = new FakeHubConnectionContext("sg-nm");

        await manager.OnConnectedAsync(member1);
        await manager.OnConnectedAsync(member2);
        await manager.OnConnectedAsync(nonMember);
        await manager.AddToGroupAsync("sg-m1", "room", cancellationToken);
        await manager.AddToGroupAsync("sg-m2", "room", cancellationToken);

        await manager.SendGroupAsync("room", "groupMsg", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await member1.WaitForMessageAsync(delivery.Token);
        await member2.WaitForMessageAsync(delivery.Token);

        await Assert.That(member1.ReceivedMessages).HasSingleItem();
        await Assert.That(member2.ReceivedMessages).HasSingleItem();
        await Assert.That(nonMember.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task SendGroupExceptAsync_ExcludesSpecifiedConnections(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var conn1 = new FakeHubConnectionContext("sge-1");
        var conn2 = new FakeHubConnectionContext("sge-2");
        var conn3 = new FakeHubConnectionContext("sge-3");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.OnConnectedAsync(conn3);
        await manager.AddToGroupAsync("sge-1", "room2", cancellationToken);
        await manager.AddToGroupAsync("sge-2", "room2", cancellationToken);
        await manager.AddToGroupAsync("sge-3", "room2", cancellationToken);

        await manager.SendGroupExceptAsync("room2", "groupMsg", [], ["sge-2"], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await conn1.WaitForMessageAsync(delivery.Token);
        await conn3.WaitForMessageAsync(delivery.Token);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).IsEmpty();
        await Assert.That(conn3.ReceivedMessages).HasSingleItem();
    }

    [Test]
    public async Task SendGroupsAsync_DeliversToMultipleGroups(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var connA = new FakeHubConnectionContext("sgs-a");
        var connB = new FakeHubConnectionContext("sgs-b");
        var connC = new FakeHubConnectionContext("sgs-c");

        await manager.OnConnectedAsync(connA);
        await manager.OnConnectedAsync(connB);
        await manager.OnConnectedAsync(connC);
        await manager.AddToGroupAsync("sgs-a", "alpha", cancellationToken);
        await manager.AddToGroupAsync("sgs-b", "beta", cancellationToken);

        await manager.SendGroupsAsync(["alpha", "beta"], "multiGroup", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await connA.WaitForMessageAsync(delivery.Token);
        await connB.WaitForMessageAsync(delivery.Token);

        await Assert.That(connA.ReceivedMessages).HasSingleItem();
        await Assert.That(connB.ReceivedMessages).HasSingleItem();
        await Assert.That(connC.ReceivedMessages).IsEmpty();
    }

    // ── SendUserAsync ─────────────────────────────────────────────────────────

    [Test]
    public async Task SendUserAsync_DeliversToAllConnectionsOfUser(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var alice1 = new FakeHubConnectionContext("su-alice-1", userId: "alice");
        var alice2 = new FakeHubConnectionContext("su-alice-2", userId: "alice");
        var bob = new FakeHubConnectionContext("su-bob", userId: "bob");

        await manager.OnConnectedAsync(alice1);
        await manager.OnConnectedAsync(alice2);
        await manager.OnConnectedAsync(bob);

        await manager.SendUserAsync("alice", "userMsg", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await alice1.WaitForMessageAsync(delivery.Token);
        await alice2.WaitForMessageAsync(delivery.Token);

        await Assert.That(alice1.ReceivedMessages).HasSingleItem();
        await Assert.That(alice2.ReceivedMessages).HasSingleItem();
        await Assert.That(bob.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task SendUsersAsync_DeliversToMultipleUsers(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var alice = new FakeHubConnectionContext("sus-alice", userId: "alice");
        var bob = new FakeHubConnectionContext("sus-bob", userId: "bob");
        var charlie = new FakeHubConnectionContext("sus-charlie", userId: "charlie");

        await manager.OnConnectedAsync(alice);
        await manager.OnConnectedAsync(bob);
        await manager.OnConnectedAsync(charlie);

        await manager.SendUsersAsync(["alice", "bob"], "multiUser", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await alice.WaitForMessageAsync(delivery.Token);
        await bob.WaitForMessageAsync(delivery.Token);

        await Assert.That(alice.ReceivedMessages).HasSingleItem();
        await Assert.That(bob.ReceivedMessages).HasSingleItem();
        await Assert.That(charlie.ReceivedMessages).IsEmpty();
    }

    // ── Cross-instance delivery ───────────────────────────────────────────────

    [Test]
    public async Task CrossInstance_SendAllAsync_DeliversToBothInstances(CancellationToken cancellationToken)
    {
        // Two independent manager instances sharing the same PostgreSQL channel.
        var sender = await CreateManagerAsync(cancellationToken);
        var receiver = await CreateManagerAsync(cancellationToken);

        var senderConn = new FakeHubConnectionContext("ci-sender-conn");
        var receiverConn = new FakeHubConnectionContext("ci-receiver-conn");

        await sender.OnConnectedAsync(senderConn);
        await receiver.OnConnectedAsync(receiverConn);

        await sender.SendAllAsync("crossBroadcast", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);

        // Both the sender's own connection and the receiver's connection should get the message,
        // because the backplane delivers through NOTIFY → LISTEN on each server instance.
        await senderConn.WaitForMessageAsync(delivery.Token);
        await receiverConn.WaitForMessageAsync(delivery.Token);

        await Assert.That(senderConn.ReceivedMessages).HasSingleItem();
        await Assert.That(receiverConn.ReceivedMessages).HasSingleItem();
    }

    [Test]
    public async Task CrossInstance_SendConnectionAsync_OnlyDeliveredOnHoldingInstance(CancellationToken cancellationToken)
    {
        // Instance A holds the connection; Instance B publishes a direct message.
        var instanceA = await CreateManagerAsync(cancellationToken);
        var instanceB = await CreateManagerAsync(cancellationToken);

        var conn = new FakeHubConnectionContext("ci-conn-1");
        var senderConn = new FakeHubConnectionContext("ci-sender-non-target");
        await instanceA.OnConnectedAsync(conn);
        await instanceB.OnConnectedAsync(senderConn);

        // Instance B sends directly to the connection that lives on Instance A.
        await instanceB.SendConnectionAsync("ci-conn-1", "remoteDm", ["from-B"], cancellationToken);
        // The sender processes this second inline notification after the direct message.
        await instanceB.SendConnectionAsync(senderConn.ConnectionId, "senderBarrier", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await conn.WaitForMessageAsync(delivery.Token);
        await senderConn.WaitForMessageAsync(delivery.Token);

        var message = await Assert.That(conn.ReceivedMessages).HasSingleItem();
        var inv = (await Assert.That(message).IsTypeOf<InvocationMessage>())!;
        await Assert.That(inv.Target).IsEqualTo("remoteDm");
        var senderMessage = await Assert.That(senderConn.ReceivedMessages).HasSingleItem();
        var senderInvocation = (await Assert.That(senderMessage).IsTypeOf<InvocationMessage>())!;
        await Assert.That(senderInvocation.Target).IsEqualTo("senderBarrier");
    }

    [Test]
    public async Task CrossInstance_SendGroupAsync_DeliversToGroupOnBothInstances(CancellationToken cancellationToken)
    {
        var instanceA = await CreateManagerAsync(cancellationToken);
        var instanceB = await CreateManagerAsync(cancellationToken);

        var connA = new FakeHubConnectionContext("cig-a");
        var connB = new FakeHubConnectionContext("cig-b");

        await instanceA.OnConnectedAsync(connA);
        await instanceA.AddToGroupAsync("cig-a", "shared-room", cancellationToken);

        await instanceB.OnConnectedAsync(connB);
        await instanceB.AddToGroupAsync("cig-b", "shared-room", cancellationToken);

        // Either instance sends to the group; both instances should deliver to their members.
        await instanceA.SendGroupAsync("shared-room", "roomMsg", [], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        await connA.WaitForMessageAsync(delivery.Token);
        await connB.WaitForMessageAsync(delivery.Token);

        await Assert.That(connA.ReceivedMessages).HasSingleItem();
        await Assert.That(connB.ReceivedMessages).HasSingleItem();
    }

    // ── Delivery content ──────────────────────────────────────────────────────

    [Test]
    public async Task SendAllAsync_DeliveredMessage_CarriesCorrectMethodNameAndArgs(CancellationToken cancellationToken)
    {
        var manager = await CreateManagerAsync(cancellationToken);
        var conn = new FakeHubConnectionContext("payload-conn");
        await manager.OnConnectedAsync(conn);

        await manager.SendAllAsync("greet", ["world", 42], cancellationToken);

        using var delivery = CreateDeliveryCancellation(cancellationToken);
        var msg = await conn.WaitForMessageAsync(delivery.Token);

        var inv = (await Assert.That(msg).IsTypeOf<InvocationMessage>())!;
        await Assert.That(inv.Target).IsEqualTo("greet");
        await Assert.That(inv.Arguments.Length).IsEqualTo(2);
        await Assert.That(((JsonElement)inv.Arguments[0]!).GetString()).IsEqualTo("world");
        await Assert.That(((JsonElement)inv.Arguments[1]!).GetInt32()).IsEqualTo(42);
    }

    // ── Disposal ──────────────────────────────────────────────────────────────

    public async ValueTask DisposeAsync()
    {
        foreach (var resource in _resources.AsEnumerable().Reverse())
        {
            await resource.DisposeAsync();
        }
    }
}
