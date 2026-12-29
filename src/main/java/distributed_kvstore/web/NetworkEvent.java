package distributed_kvstore.web;

public record NetworkEvent(
    long sequence,
    long timestampMillis,
    String phase,
    String sender,
    String target,
    String messageType,
    String details) {}
