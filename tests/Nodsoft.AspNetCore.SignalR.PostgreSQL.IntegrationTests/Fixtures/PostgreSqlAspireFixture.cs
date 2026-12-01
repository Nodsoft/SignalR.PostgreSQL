using Aspire.Hosting;
using Microsoft.Extensions.Hosting;
using SignalR.PostgreSQL.TestAppHost;
using TUnit.Aspire;

namespace Nodsoft.AspNetCore.SignalR.PostgreSQL.IntegrationTests.Fixtures;

/// <summary>
/// Starts the PostgreSQL AppHost for the integration test session.
/// </summary>
public sealed class PostgreSqlAspireFixture : AspireFixture<AppHost>
{
    protected override bool EnableTelemetryCollection => false;
    protected override TimeSpan ResourceTimeout => TimeSpan.FromMinutes(2);

    protected override void ConfigureAppHost(DistributedApplicationOptions options, HostApplicationBuilderSettings settings)
        => options.DisableDashboard = true;

    protected override async Task WaitForResourcesAsync(DistributedApplication app, CancellationToken cancellationToken)
    {
        await base.WaitForResourcesAsync(app, cancellationToken);
        await app.ResourceNotifications.WaitForResourceHealthyAsync(AppHost.DatabaseResourceName, cancellationToken);
    }

    public async Task<NpgsqlDataSource> CreateDataSourceAsync(
        CancellationToken cancellationToken, Action<NpgsqlConnectionStringBuilder>? configure = null)
    {
        var connectionString = await GetConnectionStringAsync(AppHost.DatabaseResourceName, cancellationToken)
            ?? throw new InvalidOperationException("The Aspire AppHost did not provide a PostgreSQL connection string.");

        var settings = new NpgsqlConnectionStringBuilder(connectionString);
        configure?.Invoke(settings);
        return NpgsqlDataSource.Create(settings.ConnectionString);
    }
}
