package distributed_kvstore.framework;

import java.io.Serializable;

public interface Application extends Serializable {
  Result execute(Command command) throws IllegalArgumentException;
}
