package distributed_kvstore.web;

public enum PartitionMode {
  // Note: isolated replicas cannot communicate with the rest of their
  // replica group, but can communicate with other isolated replicas
  NONE, // No partitioning, all nodes can communicate with each other
  ISOLATE_ONE_REPLICA, // One replica is isolated per group
  ISOLATE_REPLICA_MINORITY, // The largest minority of replicas is isolated per group
  ISOLATE_MASTER_MINORITY, // The largest minority of shard masters is isolated
  ISOLATE_MULTIPLE_MINORITIES // Combines ISOLATE_REPLICA_MINORITY and ISOLATE_MASTER_MINORITY
}