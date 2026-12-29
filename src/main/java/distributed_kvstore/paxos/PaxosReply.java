package distributed_kvstore.paxos;

import distributed_kvstore.atmostonce.AMOResult;
import distributed_kvstore.framework.Message;
import lombok.Data;

@Data
public final class PaxosReply implements Message {
  private final AMOResult result;
}
