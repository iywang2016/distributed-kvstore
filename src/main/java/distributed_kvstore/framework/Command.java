package distributed_kvstore.framework;

import java.io.Serializable;

public interface Command extends Serializable {
  default boolean readOnly() {
    return false;
  }
}
