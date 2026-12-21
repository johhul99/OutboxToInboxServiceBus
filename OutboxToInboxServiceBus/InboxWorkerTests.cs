using Azure.Messaging.ServiceBus;
using Npgsql;
using Xunit;

public class InboxWorkerTests
{
    [Fact]
    public void UsesBookingIdAndPreservesJsonBody()
    {
        // Arrange
        using var db = NpgsqlDataSource.Create("Host=localhost");
        var bookingId = Guid.NewGuid();
        var body = BinaryData.FromObjectAsJson(new { BookingId = bookingId, GateId = "A'1" });
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(body, bookingId.ToString());

        // Act
        using var insert = InboxWorker.CreateInsert(db, message);

        // Assert
        Assert.Equal(bookingId, insert.Parameters[0].Value);
        Assert.Equal(body.ToString(), insert.Parameters[1].Value);
        Assert.DoesNotContain(body.ToString(), insert.CommandText);
    }

    [Fact]
    public void IgnoresDuplicateBookingWithoutResettingReadStatus()
    {
        // Arrange
        using var db = NpgsqlDataSource.Create("Host=localhost");
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(new BinaryData("{}"), Guid.NewGuid().ToString());

        // Act
        using var insert = InboxWorker.CreateInsert(db, message);

        // Assert
        Assert.Contains("ON CONFLICT (id) DO NOTHING", insert.CommandText);
        Assert.DoesNotContain("is_read", insert.CommandText);
    }

    [Fact]
    public void RejectsInvalidBookingId()
    {
        // Arrange
        using var db = NpgsqlDataSource.Create("Host=localhost");
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "invalid");

        // Act
        var error = Record.Exception(() => InboxWorker.CreateInsert(db, message));

        // Assert
        Assert.IsType<FormatException>(error);
    }
}
