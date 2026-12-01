using Aspire.Hosting;

namespace SignalR.PostgreSQL.TestAppHost;

public sealed class AppHost
{
    public const string DatabaseResourceName = "signalr-test";

    public static Task Main(string[] args)
    {
        var builder = DistributedApplication.CreateBuilder(args);

        builder.AddPostgres("postgres")
            .WithImageTag("16-alpine")
            .AddDatabase(DatabaseResourceName, "signalr_test");

        return builder.Build().RunAsync();
    }
}
