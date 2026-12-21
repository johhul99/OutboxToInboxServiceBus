using Azure.Messaging.ServiceBus;
using Npgsql;

internal static class Connections
{
    public static void AddConnections(this HostApplicationBuilder builder)
    {
        string Connection(string name)
        {
            var value = builder.Configuration.GetConnectionString(name)
                ?? throw new InvalidOperationException($"Missing connection string {name}");
            return builder.Configuration["LocalHost"] is { } host
                ? value.Replace("localhost", host, StringComparison.OrdinalIgnoreCase)
                : value;
        }

        builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(Connection("Postgres")));
        builder.Services.AddSingleton(_ => new ServiceBusClient(Connection("ServiceBus")));
    }
}
