namespace Producer.Contracts;

public record Message(Guid BookingId, string CustomerId, string GateId, DateTime CargoArrivedAt, DateTime MessageCreatedAt);
