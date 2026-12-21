var builder = Host.CreateApplicationBuilder(args);
builder.AddConnections();
builder.Services.AddHostedService<InboxWorker>();

await builder.Build().RunAsync();

internal static class Inbox
{
    public const string Table = "inbox_b";
}
