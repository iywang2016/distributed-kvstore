package distributed_kvstore.web;

import java.util.Map;

public record SimulationResult(
    String id,
    String status,
    PartitionMode partitionOption,
    int completedRequests,
    int expectedRequests,
    Map<String, String> values,
    String error) {}