package distributed_kvstore.web;

import distributed_kvstore.framework.Address;

public record SimulationAddress(String id) implements Address {
  @Override
  public int compareTo(Address other) {
    if (!(other instanceof SimulationAddress that)) {
      return toString().compareTo(other.toString());
    }
    return id.compareTo(that.id);
  }

  @Override
  public String toString() {
    return id;
  }
}
