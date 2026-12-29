package distributed_kvstore.framework;

import java.io.Serializable;

public interface Address extends Serializable, Comparable<Address> {
  default Address rootAddress() {
    return this;
  }

  static Address subAddress(Address address, String id) {
    return new SubAddress(address, id);
  }
}
