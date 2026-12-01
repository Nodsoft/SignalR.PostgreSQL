namespace Nodsoft.AspNetCore.SignalR.PostgreSQL.Tests;

/// <summary>
/// Unit tests for <see cref="PostgreSqlHubLifetimeManager{THub}"/>.
/// <para>
/// Tests in this class exercise construction validation, connection/group lifecycle,
/// and internal message-routing helpers.  The background LISTEN task is started but
/// immediately encounters a refused connection; disposal cancels the retry delay so
/// each test completes in milliseconds.
/// </para>
/// </summary>
public sealed class PostgreSqlHubLifetimeManagerTests
{
    // ── Construction ─────────────────────────────────────────────────────────

    [Test]
    public async Task Constructor_ThrowsInvalidOperationException_WhenNeitherDataSourceNorConnectionStringIsConfigured()
    {
        IOptions<PostgreSqlBackplaneOptions> options = Options.Create(new PostgreSqlBackplaneOptions());

        await Assert.That(() => new PostgreSqlHubLifetimeManager<TestHub>(options, NullLogger<PostgreSqlHubLifetimeManager<TestHub>>.Instance))
            .ThrowsExactly<InvalidOperationException>();
    }

    [Test]
    public async Task Constructor_UsesDataSource_WhenDataSourceIsProvided()
    {
        // Should not throw; the manager starts successfully with a valid (even unreachable) data source.
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        await Assert.That(manager).IsNotNull();
    }

    [Test]
    public async Task Constructor_UsesConnectionString_WhenConnectionStringIsProvided()
    {
        IOptions<PostgreSqlBackplaneOptions> options = Options.Create(new PostgreSqlBackplaneOptions
        {
            ConnectionString = "Host=127.0.0.1;Port=9;Database=test;Timeout=1;"
        });

        await using PostgreSqlHubLifetimeManager<TestHub> manager = new(options, NullLogger<PostgreSqlHubLifetimeManager<TestHub>>.Instance);
        await Assert.That(manager).IsNotNull();
    }

    // ── Connection lifecycle ─────────────────────────────────────────────────

    [Test]
    public async Task OnConnectedAsync_TracksConnection()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-1");

        await manager.OnConnectedAsync(conn);

        // Verify by calling AddToGroupAsync – it only adds if the connection is tracked.
        await manager.AddToGroupAsync("conn-1", "group-a", TestContext.Current!.Execution.CancellationToken);

        // And verify by confirming the connection receives a message routed by connection ID.
        ManagerFactory.InvokeDeliverToConnection(manager, "conn-1", "ping", []);

        HubMessage message = await Assert.That(conn.ReceivedMessages).HasSingleItem();
        InvocationMessage invocation = (await Assert.That(message).IsTypeOf<InvocationMessage>())!;
        await Assert.That(invocation.Target).IsEqualTo("ping");
    }

    [Test]
    public async Task OnConnectedAsync_WithUserIdentifier_TracksUserConnection()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-user-1", userId: "alice");

        await manager.OnConnectedAsync(conn);

        ManagerFactory.InvokeDeliverToUser(manager, "alice", "ping", []);

        await Assert.That(conn.ReceivedMessages).HasSingleItem();
    }

    [Test]
    public async Task OnDisconnectedAsync_RemovesConnectionFromTracker()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-disc-1");

        await manager.OnConnectedAsync(conn);
        await manager.OnDisconnectedAsync(conn);

        ManagerFactory.InvokeDeliverToConnection(manager, "conn-disc-1", "ping", []);

        await Assert.That(conn.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task OnDisconnectedAsync_RemovesConnectionFromUserTracker()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-disc-user-1", userId: "bob");

        await manager.OnConnectedAsync(conn);
        await manager.OnDisconnectedAsync(conn);

        ManagerFactory.InvokeDeliverToUser(manager, "bob", "ping", []);

        await Assert.That(conn.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task OnDisconnectedAsync_RemovesConnectionFromAllGroups()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-grp-disc-1");

        await manager.OnConnectedAsync(conn);
        await manager.AddToGroupAsync("conn-grp-disc-1", "room-a", TestContext.Current!.Execution.CancellationToken);
        await manager.AddToGroupAsync("conn-grp-disc-1", "room-b", TestContext.Current!.Execution.CancellationToken);
        await manager.OnDisconnectedAsync(conn);

        ManagerFactory.InvokeDeliverToGroup(manager, "room-a", "ping", [], []);
        ManagerFactory.InvokeDeliverToGroup(manager, "room-b", "ping", [], []);

        await Assert.That(conn.ReceivedMessages).IsEmpty();
    }

    // ── Group management ─────────────────────────────────────────────────────

    [Test]
    public async Task AddToGroupAsync_AddsConnectionToGroup()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-grp-1");

        await manager.OnConnectedAsync(conn);
        await manager.AddToGroupAsync("conn-grp-1", "group-x", TestContext.Current!.Execution.CancellationToken);

        ManagerFactory.InvokeDeliverToGroup(manager, "group-x", "ping", [], []);

        await Assert.That(conn.ReceivedMessages).HasSingleItem();
    }

    [Test]
    public async Task AddToGroupAsync_IgnoresUnknownConnection()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();

        // Connection was never registered via OnConnectedAsync.
        await manager.AddToGroupAsync("unknown-conn", "group-x", TestContext.Current!.Execution.CancellationToken);

        ManagerFactory.InvokeDeliverToGroup(manager, "group-x", "ping", [], []);

        // No connections in group → nothing delivered, no exception.
    }

    [Test]
    public async Task RemoveFromGroupAsync_RemovesConnectionFromGroup()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-rm-grp-1");

        await manager.OnConnectedAsync(conn);
        await manager.AddToGroupAsync("conn-rm-grp-1", "group-y", TestContext.Current!.Execution.CancellationToken);
        await manager.RemoveFromGroupAsync("conn-rm-grp-1", "group-y", TestContext.Current!.Execution.CancellationToken);

        ManagerFactory.InvokeDeliverToGroup(manager, "group-y", "ping", [], []);

        await Assert.That(conn.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task RemoveFromGroupAsync_IgnoresUnknownGroup()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("conn-rm-no-grp-1");
        await manager.OnConnectedAsync(conn);

        // Should not throw even when the group does not exist.
        await manager.RemoveFromGroupAsync("conn-rm-no-grp-1", "nonexistent-group", TestContext.Current!.Execution.CancellationToken);
    }

    // ── Delivery helpers (routing logic) ─────────────────────────────────────

    [Test]
    public async Task DeliverToAll_DeliversToAllTrackedConnections()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn1 = new("c1");
        FakeHubConnectionContext conn2 = new("c2");
        FakeHubConnectionContext conn3 = new("c3");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.OnConnectedAsync(conn3);

        ManagerFactory.InvokeDeliverToAll(manager, "broadcast", [], []);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).HasSingleItem();
        await Assert.That(conn3.ReceivedMessages).HasSingleItem();
    }

    [Test]
    public async Task DeliverToAll_ExcludesSpecifiedConnectionIds()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn1 = new("d1");
        FakeHubConnectionContext conn2 = new("d2");
        FakeHubConnectionContext conn3 = new("d3");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.OnConnectedAsync(conn3);

        ManagerFactory.InvokeDeliverToAll(manager, "broadcast", [], ["d2"]);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).IsEmpty();
        await Assert.That(conn3.ReceivedMessages).HasSingleItem();
    }

    [Test]
    public async Task DeliverToConnection_DeliversToCorrectConnection()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn1 = new("e1");
        FakeHubConnectionContext conn2 = new("e2");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);

        ManagerFactory.InvokeDeliverToConnection(manager, "e1", "dm", []);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task DeliverToConnection_IgnoresUnknownConnectionId()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("f1");
        await manager.OnConnectedAsync(conn);

        // Should not throw.
        ManagerFactory.InvokeDeliverToConnection(manager, "nonexistent", "dm", []);

        await Assert.That(conn.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task DeliverToGroup_DeliversToAllGroupMembers()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn1 = new("g1");
        FakeHubConnectionContext conn2 = new("g2");
        FakeHubConnectionContext conn3 = new("g3");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.OnConnectedAsync(conn3);
        await manager.AddToGroupAsync("g1", "room", TestContext.Current!.Execution.CancellationToken);
        await manager.AddToGroupAsync("g2", "room", TestContext.Current!.Execution.CancellationToken);

        ManagerFactory.InvokeDeliverToGroup(manager, "room", "msg", [], []);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).HasSingleItem();
        await Assert.That(conn3.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task DeliverToGroup_ExcludesSpecifiedConnectionIds()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn1 = new("h1");
        FakeHubConnectionContext conn2 = new("h2");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.AddToGroupAsync("h1", "room2", TestContext.Current!.Execution.CancellationToken);
        await manager.AddToGroupAsync("h2", "room2", TestContext.Current!.Execution.CancellationToken);

        ManagerFactory.InvokeDeliverToGroup(manager, "room2", "msg", [], ["h1"]);

        await Assert.That(conn1.ReceivedMessages).IsEmpty();
        await Assert.That(conn2.ReceivedMessages).HasSingleItem();
    }

    [Test]
    public async Task DeliverToUser_DeliversToAllConnectionsOfUser()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn1 = new("i1", userId: "charlie");
        FakeHubConnectionContext conn2 = new("i2", userId: "charlie");
        FakeHubConnectionContext conn3 = new("i3", userId: "dave");

        await manager.OnConnectedAsync(conn1);
        await manager.OnConnectedAsync(conn2);
        await manager.OnConnectedAsync(conn3);

        ManagerFactory.InvokeDeliverToUser(manager, "charlie", "greet", []);

        await Assert.That(conn1.ReceivedMessages).HasSingleItem();
        await Assert.That(conn2.ReceivedMessages).HasSingleItem();
        await Assert.That(conn3.ReceivedMessages).IsEmpty();
    }

    [Test]
    public async Task DeliverToUser_IgnoresUnknownUserId()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();

        // Should not throw.
        ManagerFactory.InvokeDeliverToUser(manager, "unknown-user", "ping", []);
    }

    // ── Delivery content ──────────────────────────────────────────────────────

    [Test]
    public async Task DeliverToConnection_DeliveredInvocationMessage_HasCorrectMethodNameAndArgs()
    {
        await using PostgreSqlHubLifetimeManager<TestHub> manager = ManagerFactory.Create<TestHub>();
        FakeHubConnectionContext conn = new("j1");
        await manager.OnConnectedAsync(conn);

        ManagerFactory.InvokeDeliverToConnection(manager, "j1", "testMethod", ["hello", 42]);

        HubMessage msg = await Assert.That(conn.ReceivedMessages).HasSingleItem();
        InvocationMessage invocation = (await Assert.That(msg).IsTypeOf<InvocationMessage>())!;
        await Assert.That(invocation.Target).IsEqualTo("testMethod");
        await Assert.That(invocation.Arguments.Length).IsEqualTo(2);
    }
}
