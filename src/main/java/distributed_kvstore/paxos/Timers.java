package distributed_kvstore.paxos;

import distributed_kvstore.framework.Timer;
import lombok.Data;

@Data
final class ClientTimer implements Timer {
  static final int CLIENT_RETRY_MILLIS = 50;
  private final PaxosRequest currRequest;
}

@Data
final class HeartbeatTimer implements Timer {
  static final int HEARTBEAT_RETRY_MILLIS = 25;
}

@Data
final class HeartbeatCheckTimer implements Timer {
  static final int HEARTBEAT_CHECK_RETRY_MILLIS = 75;
}

@Data
final class P2aTimer implements Timer {
  static final int P2A_RETRY_MILLIS = 25;
}
