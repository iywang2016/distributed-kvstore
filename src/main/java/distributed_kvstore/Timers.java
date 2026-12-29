package distributed_kvstore;

import distributed_kvstore.ShardStoreServer.TransactionStuff;
import distributed_kvstore.framework.Timer;
import lombok.Data;

@Data
final class ClientTimer implements Timer {
  static final int CLIENT_RETRY_MILLIS = 50;
  final ShardStoreRequest request;
}

@Data
final class QueryTimer implements Timer {
  static final int QUERY_RETRY_MILLIS = 25;
}

@Data
final class ShardMoveTimer implements Timer {
  static final int SHARD_MOVE_RETRY_MILLIS = 50;
}

// client transaction command requests
@Data
final class TransTimer implements Timer {
  static final int TRANS_RETRY_MILLIS = 100;
  private final ShardStoreRequest request;
}

@Data
final class ServerTransTimer implements Timer {
  static final int SERVER_TRANS_RETRY_MILLIS = 200;
  private final TransactionStuff ts;
  private int attemptId;
}
