using Azure.Messaging.ServiceBus;
using Npgsql;
using Xunit;

namespace ConsumerB.Tests;

public class RoutingTests
{
    [Fact]
    public void RoutesToInboxB()
    {
        // Arrange
        using var db = NpgsqlDataSource.Create("Host=localhost");
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(new BinaryData("{}"), Guid.NewGuid().ToString());

        // Act
        using var insert = InboxWorker.CreateInsert(db, message);

        // Assert
        Assert.StartsWith("INSERT INTO public.inbox_b ", insert.CommandText);
    }
}
