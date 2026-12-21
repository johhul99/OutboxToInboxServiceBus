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
                foreach (var id in await GetBatchAsync(stoppingToken))
                {
                    try
                    {
                        await PublishAsync(id, stoppingToken);
                    }
                    catch (JsonException ex)
                    {
                        logger.LogError(ex, "Invalid outbox data for {Id}", id);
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

    private async Task<List<Guid>> GetBatchAsync(CancellationToken ct)
    {
        await using var query = db.CreateCommand("""
            SELECT id FROM (
                SELECT id, COALESCE(data->>'MessageCreatedAt', data->>'messageCreatedAt') AS created
                FROM public.outbox WHERE NOT is_sent
            ) pending
            ORDER BY CASE WHEN pg_input_is_valid(created, 'timestamptz') THEN created::timestamptz END, id
            LIMIT 500
            """);
        await using var rows = await query.ExecuteReaderAsync(ct);
        var ids = new List<Guid>();
        while (await rows.ReadAsync(ct))
            ids.Add(rows.GetGuid(0));
        return ids;
    }

    private async Task PublishAsync(Guid id, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using var read = new NpgsqlCommand("""
            SELECT data FROM public.outbox
            WHERE id = $1 AND NOT is_sent FOR UPDATE SKIP LOCKED
            """, connection, transaction);
        read.Parameters.AddWithValue(id);
        if (await read.ExecuteScalarAsync(ct) is not string data)
            return;

        await SendAsync(data, sender, async () =>
        {
            await using var update = new NpgsqlCommand(
                "UPDATE public.outbox SET is_sent = TRUE WHERE id = $1", connection, transaction);
            update.Parameters.AddWithValue(id);
            await update.ExecuteNonQueryAsync(ct);
            await transaction.CommitAsync(ct);
        }, ct);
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
