package distributed_kvstore.paxos;

import distributed_kvstore.framework.Command;
import distributed_kvstore.framework.Message;
import lombok.Data;

@Data
public final class PaxosDecision implements Message {
  private final Command command;
}
