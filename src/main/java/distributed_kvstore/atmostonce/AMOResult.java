package distributed_kvstore.atmostonce;

import distributed_kvstore.framework.Result;
import lombok.Data;

@Data
public final class AMOResult implements Result {
  private final Result result;
  private final int seqId;
}
