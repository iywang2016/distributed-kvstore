package distributed_kvstore.web;

public record SimulationRequest(
    int replicaGroups,
    int serversPerGroup,
    int aliveServersPerGroup,
    int shardMasters,
    int aliveShardMasters,
    int shards,
    int concurrentClients,
    int requestsPerClient,
    double messageDropPercent,
    double messageDuplicationPercent,
    int averageMessageDelayMillis,
    PartitionMode partitionOption) {}
