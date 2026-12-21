using Azure.Messaging.ServiceBus;
using Npgsql;

internal sealed class InboxWorker(ServiceBusClient bus, NpgsqlDataSource db, IConfiguration config,
    ILogger<InboxWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using var processor = bus.CreateProcessor(
            config["ServiceBus:Topic"], config["ServiceBus:Subscription"]);
        processor.ProcessMessageAsync += SaveAsync;
        processor.ProcessErrorAsync += error =>
        {
            logger.LogError(error.Exception, "Failed processing messages for {Table}", Inbox.Table);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private async Task SaveAsync(ProcessMessageEventArgs args)
    {
        // The processor completes the message only after this handler succeeds.
        await using var insert = CreateInsert(db, args.Message);
        await insert.ExecuteNonQueryAsync(args.CancellationToken);
    }

    internal static NpgsqlCommand CreateInsert(NpgsqlDataSource db, ServiceBusReceivedMessage message)
    {
        var bookingId = Guid.Parse(message.MessageId);
        var insert = db.CreateCommand(
            $"INSERT INTO public.{Inbox.Table} (id, data) VALUES ($1, $2::jsonb) ON CONFLICT (id) DO NOTHING");
        insert.Parameters.AddWithValue(bookingId);
        insert.Parameters.AddWithValue(message.Body.ToString());
        return insert;
    }
}
