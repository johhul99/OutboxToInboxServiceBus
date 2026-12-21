using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Npgsql;
using Producer.Contracts;

namespace Producer;

public sealed class Worker(NpgsqlDataSource db, ServiceBusSender sender, ILogger<Worker> logger)
    : BackgroundService
{
    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNameCaseInsensitive = true,
        RespectRequiredConstructorParameters = true,
        RespectNullableAnnotations = true
    };

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                foreach (var row in await GetBatchAsync(stoppingToken))
                {
                    try
                    {
                        await PublishAsync(row, stoppingToken);
                    }
                    catch (JsonException ex)
                    {
                        logger.LogError(ex, "Invalid outbox data for {Id}", row.OutboxId);
                    }
                }
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogError(ex, "Outbox poll failed");
            }

            await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
        }
    }

    private sealed record OutboxRow(Guid OutboxId, string Data);

    private async Task<List<OutboxRow>> GetBatchAsync(CancellationToken ct)
    {
        await using var query = db.CreateCommand("""
            SELECT id, data FROM (
                SELECT id, data, COALESCE(data->>'MessageCreatedAt', data->>'messageCreatedAt') AS created
                FROM public.outbox WHERE NOT is_sent
            ) pending
            ORDER BY CASE WHEN pg_input_is_valid(created, 'timestamptz') THEN created::timestamptz END, id
            LIMIT 500
            """);
        await using var rows = await query.ExecuteReaderAsync(ct);
        var batch = new List<OutboxRow>();
        while (await rows.ReadAsync(ct))
            batch.Add(new OutboxRow(rows.GetGuid(0), rows.GetString(1)));
        return batch;
    }

    private async Task PublishAsync(OutboxRow row, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        // Claim the row until acknowledgement. Disposing without commit rolls back the claim.
        await using var update = new NpgsqlCommand("""
            UPDATE public.outbox SET is_sent = TRUE WHERE id = $1 AND NOT is_sent
            """, connection, transaction);
        update.Parameters.AddWithValue(row.OutboxId);
        if (await update.ExecuteNonQueryAsync(ct) == 0)
            return;

        await SendAsync(row.Data, sender, () => transaction.CommitAsync(ct), ct);
    }

    public static async Task SendAsync(string data, ServiceBusSender sender, Func<Task> markSent, CancellationToken ct)
    {
        var message = JsonSerializer.Deserialize<Message>(data, Json);
        if (message is null || message.BookingId == Guid.Empty)
            throw new JsonException("Invalid BookingId");

        await sender.SendMessageAsync(new ServiceBusMessage(BinaryData.FromObjectAsJson(message))
        {
            MessageId = message.BookingId.ToString(),
            ContentType = "application/json"
        }, ct);
        await markSent();
    }
}
