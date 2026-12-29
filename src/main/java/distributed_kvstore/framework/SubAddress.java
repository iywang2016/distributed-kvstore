package distributed_kvstore.framework;

import java.util.Objects;
import org.apache.commons.lang3.builder.CompareToBuilder;

final class SubAddress implements Address {
  private final Address parentAddress;
  private final String id;

  SubAddress(Address parentAddress, String id) {
    this.parentAddress = Objects.requireNonNull(parentAddress, "parentAddress");
    this.id = Objects.requireNonNull(id, "id");
  }

  @Override
  public int compareTo(Address other) {
    if (!(other instanceof SubAddress)) {
      return Objects.equals(parentAddress, other) ? -1 : parentAddress.compareTo(other);
    }

    SubAddress that = (SubAddress) other;
    return new CompareToBuilder()
        .append(parentAddress, that.parentAddress)
        .append(id, that.id)
        .toComparison();
  }

  @Override
  public Address rootAddress() {
    return parentAddress.rootAddress();
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof SubAddress)) {
      return false;
    }
    SubAddress that = (SubAddress) other;
    return Objects.equals(parentAddress, that.parentAddress) && Objects.equals(id, that.id);
  }

  @Override
  public int hashCode() {
    return Objects.hash(parentAddress, id);
  }

  @Override
  public String toString() {
    return String.format("%s/%s", parentAddress, id);
  }
}
