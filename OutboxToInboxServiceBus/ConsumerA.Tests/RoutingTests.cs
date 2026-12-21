using Azure.Messaging.ServiceBus;
using Npgsql;
using Xunit;

namespace ConsumerA.Tests;

public class RoutingTests
{
    [Fact]
    public void RoutesToInboxA()
    {
        // Arrange
        using var db = NpgsqlDataSource.Create("Host=localhost");
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(new BinaryData("{}"), Guid.NewGuid().ToString());

        // Act
        using var insert = InboxWorker.CreateInsert(db, message);

        // Assert
        Assert.StartsWith("INSERT INTO public.inbox_a ", insert.CommandText);
    }
}
