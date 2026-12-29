package distributed_kvstore.paxos;

import distributed_kvstore.paxos.PaxosServer.Ballot;
import distributed_kvstore.paxos.PaxosServer.LogEntry;
import distributed_kvstore.framework.Message;

import java.util.Map;
import lombok.Data;

@Data
class P1a implements Message {
  private final Ballot senderBallot;
}

@Data
class P1b implements Message {
  private final Map<Integer, LogEntry> senderLog;
  private final Ballot receiverBallot;
}

@Data
class P2a implements Message {
  private final Ballot senderBallot;
  private final int slotNum;
  private final LogEntry le;
}

@Data
class P2b implements Message {
  private final Ballot leaderBallot;
  private final int acceptedSlotNum;
  private final LogEntry le;
}

@Data
class Heartbeat implements Message {
  private final Ballot leaderBallot;
  private final Map<Integer, LogEntry> leaderLog;
  private final int slotAllExecuted;
}

@Data
class HeartbeatReply implements Message {
  private final int lastExecuted;
}
