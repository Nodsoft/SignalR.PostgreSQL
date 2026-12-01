using Microsoft.Extensions.DependencyInjection;

namespace Nodsoft.AspNetCore.SignalR.PostgreSQL.Tests;

/// <summary>
/// Unit tests for <see cref="PostgreSqlSignalRBuilderExtensions"/>.
/// Verifies guard clauses and that the correct <see cref="HubLifetimeManager{THub}"/>
/// implementation is registered in the DI container.
/// </summary>
public sealed class PostgreSqlSignalRBuilderExtensionsTests
{
    // ── AddPostgreSqlBackplane(dataSource) ────────────────────────────────────

    [Test]
    public async Task AddPostgreSqlBackplane_DataSource_Throws_WhenBuilderIsNull()
    {
        ISignalRServerBuilder builder = null!;
        using NpgsqlDataSource dataSource = NpgsqlDataSource.Create("Host=localhost");

        await Assert.That(() => builder.AddPostgreSqlBackplane(dataSource))
            .ThrowsExactly<ArgumentNullException>();
    }

    [Test]
    public async Task AddPostgreSqlBackplane_DataSource_Throws_WhenDataSourceIsNull()
    {
        ServiceCollection services = new();
        ISignalRServerBuilder builder = services.AddSignalR();

        await Assert.That(() => builder.AddPostgreSqlBackplane((NpgsqlDataSource)null!))
            .ThrowsExactly<ArgumentNullException>();
    }

    [Test]
    public async Task AddPostgreSqlBackplane_DataSource_RegistersHubLifetimeManager()
    {
        ServiceCollection services = new();
        using NpgsqlDataSource dataSource = NpgsqlDataSource.Create("Host=localhost");
        services.AddSignalR().AddPostgreSqlBackplane(dataSource);

        // The backplane appends an open-generic descriptor; LastOrDefault resolves
        // the one that the DI container will actually use.
        ServiceDescriptor? descriptor = services.LastOrDefault(
            d => d.ServiceType == typeof(HubLifetimeManager<>));

        await Assert.That(descriptor).IsNotNull();
        await Assert.That(descriptor!.Lifetime).IsEqualTo(ServiceLifetime.Singleton);
        await Assert.That(descriptor.ImplementationType).IsEqualTo(typeof(PostgreSqlHubLifetimeManager<>));
    }

    // ── AddPostgreSqlBackplane(connectionString) ──────────────────────────────

    [Test]
    public async Task AddPostgreSqlBackplane_ConnectionString_Throws_WhenBuilderIsNull()
    {
        ISignalRServerBuilder builder = null!;

        await Assert.That(() => builder.AddPostgreSqlBackplane("Host=localhost"))
            .ThrowsExactly<ArgumentNullException>();
    }

    [Test]
    [Arguments(null)]
    [Arguments("")]
    [Arguments("   ")]
    public async Task AddPostgreSqlBackplane_ConnectionString_Throws_WhenConnectionStringIsNullOrWhiteSpace(string? cs)
    {
        ServiceCollection services = new();
        ISignalRServerBuilder builder = services.AddSignalR();

        // null produces ArgumentNullException (subtype); empty/whitespace produces ArgumentException.
        await Assert.That(() => builder.AddPostgreSqlBackplane(cs!)).Throws<ArgumentException>();
    }

    [Test]
    public async Task AddPostgreSqlBackplane_ConnectionString_RegistersHubLifetimeManager()
    {
        ServiceCollection services = new();
        services.AddSignalR().AddPostgreSqlBackplane("Host=localhost;Database=test");

        ServiceDescriptor? descriptor = services.LastOrDefault(
            d => d.ServiceType == typeof(HubLifetimeManager<>));

        await Assert.That(descriptor).IsNotNull();
        await Assert.That(descriptor!.Lifetime).IsEqualTo(ServiceLifetime.Singleton);
        await Assert.That(descriptor.ImplementationType).IsEqualTo(typeof(PostgreSqlHubLifetimeManager<>));
    }

    // ── AddPostgreSqlBackplane(Action<options>) ───────────────────────────────

    [Test]
    public async Task AddPostgreSqlBackplane_Action_Throws_WhenBuilderIsNull()
    {
        ISignalRServerBuilder builder = null!;

        await Assert.That(() => builder.AddPostgreSqlBackplane(_ => { }))
            .ThrowsExactly<ArgumentNullException>();
    }

    [Test]
    public async Task AddPostgreSqlBackplane_Action_Throws_WhenActionIsNull()
    {
        ServiceCollection services = new();
        ISignalRServerBuilder builder = services.AddSignalR();

        await Assert.That(() => builder.AddPostgreSqlBackplane((Action<PostgreSqlBackplaneOptions>)null!))
            .ThrowsExactly<ArgumentNullException>();
    }

    [Test]
    public async Task AddPostgreSqlBackplane_Action_RegistersHubLifetimeManager()
    {
        ServiceCollection services = new();
        services.AddSignalR().AddPostgreSqlBackplane(o => o.ConnectionString = "Host=localhost;Database=test");

        ServiceDescriptor? descriptor = services.LastOrDefault(
            d => d.ServiceType == typeof(HubLifetimeManager<>));

        await Assert.That(descriptor).IsNotNull();
        await Assert.That(descriptor!.Lifetime).IsEqualTo(ServiceLifetime.Singleton);
        await Assert.That(descriptor.ImplementationType).IsEqualTo(typeof(PostgreSqlHubLifetimeManager<>));
    }

    // ── Open generic registration ─────────────────────────────────────────────

    [Test]
    public async Task AddPostgreSqlBackplane_RegistersOpenGenericLifetimeManager()
    {
        ServiceCollection services = new();
        services.AddSignalR().AddPostgreSqlBackplane("Host=localhost;Database=test");

        // There should be at least one descriptor for HubLifetimeManager<>
        // that points to PostgreSqlHubLifetimeManager<>.
        ServiceDescriptor? descriptor = services.LastOrDefault(
            d => d.ServiceType == typeof(HubLifetimeManager<>));

        await Assert.That(descriptor).IsNotNull();
        await Assert.That(descriptor!.Lifetime).IsEqualTo(ServiceLifetime.Singleton);
        await Assert.That(descriptor.ImplementationType).IsEqualTo(typeof(PostgreSqlHubLifetimeManager<>));
    }
}
