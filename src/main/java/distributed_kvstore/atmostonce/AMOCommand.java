package distributed_kvstore.atmostonce;

import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Command;
import lombok.Data;
import lombok.EqualsAndHashCode;

@Data
@EqualsAndHashCode
public final class AMOCommand implements Command {
  private final Address address;
  private final Command command;
  private final int seqId;
}
