package distributed_kvstore.paxos;

import distributed_kvstore.atmostonce.AMOCommand;
import distributed_kvstore.framework.Message;
import lombok.Data;

@Data
public final class PaxosRequest implements Message {
  private final AMOCommand command;
}
