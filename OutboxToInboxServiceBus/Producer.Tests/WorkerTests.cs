using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Producer.Contracts;
using Xunit;

namespace Producer.Tests;

public class WorkerTests
{
    private const string Data = """
        {
          "bookingId": "19b0aa83-0592-4821-8c34-b9e169370d6d",
          "customerId": "customer",
          "gateId": "gate",
          "cargoArrivedAt": "2026-01-01T10:00:00Z",
          "messageCreatedAt": "2026-01-01T10:01:00Z",
          "id": "ignored",
          "is_sent": false
        }
        """;

    [Fact]
    public async Task SendsOnlyContractAndWaitsForAcknowledgement()
    {
        // Arrange
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sender = new TestSender(ack.Task);
        var marked = 0;

        // Act
        var pending = Worker.SendAsync(Data, sender, () =>
        {
            marked++;
            return Task.CompletedTask;
        }, CancellationToken.None);

        var markedBeforeAck = marked;
        ack.SetResult();
        await pending;

        // Assert
        Assert.Equal(0, markedBeforeAck);
        Assert.Equal(1, marked);
        var sent = Assert.IsType<ServiceBusMessage>(sender.Sent);
        Assert.Equal("19b0aa83-0592-4821-8c34-b9e169370d6d", sent.MessageId);
        Assert.Equal("application/json", sent.ContentType);
        var expected = new Message(Guid.Parse(sent.MessageId), "customer", "gate",
            new DateTime(2026, 1, 1, 10, 0, 0, DateTimeKind.Utc),
            new DateTime(2026, 1, 1, 10, 1, 0, DateTimeKind.Utc));
        Assert.Equal(expected, sent.Body.ToObjectFromJson<Message>());
        Assert.Equal(5, sent.Body.ToObjectFromJson<JsonElement>().EnumerateObject().Count());
    }

    [Fact]
    public async Task FailedSendDoesNotMarkSent()
    {
        // Arrange
        var sender = new TestSender(Task.FromException(new TimeoutException()));

        // Act
        Task Send() => Worker.SendAsync(Data, sender, UnexpectedCommit, CancellationToken.None);

        // Assert
        await Assert.ThrowsAsync<TimeoutException>(Send);
    }

    [Fact]
    public async Task CancelledSendDoesNotMarkSent()
    {
        // Arrange
        var token = new CancellationToken(true);
        var sender = new TestSender(Task.FromCanceled(token));

        // Act
        Task Send() => Worker.SendAsync(Data, sender, UnexpectedCommit, token);

        // Assert
        await Assert.ThrowsAnyAsync<OperationCanceledException>(Send);
    }

    [Theory]
    [InlineData("{}")]
    [InlineData("null")]
    [InlineData("invalid")]
    public async Task RejectsInvalidDataBeforeSending(string data)
    {
        // Arrange
        var sender = new TestSender(Task.CompletedTask);

        // Act
        Task Send() => Worker.SendAsync(data, sender, UnexpectedCommit, CancellationToken.None);

        // Assert
        await Assert.ThrowsAsync<JsonException>(Send);
        Assert.Null(sender.Sent);
    }

    private static Task UnexpectedCommit() => throw new InvalidOperationException("Unexpected commit");

    private sealed class TestSender(Task acknowledgement) : ServiceBusSender
    {
        public ServiceBusMessage? Sent { get; private set; }

        public override Task SendMessageAsync(ServiceBusMessage message, CancellationToken cancellationToken = default)
        {
            Sent = message;
            return acknowledgement;
        }
    }
}
