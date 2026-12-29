package distributed_kvstore;

import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import lombok.extern.java.Log;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;

import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Application;
import distributed_kvstore.framework.Command;
import distributed_kvstore.framework.Result;

@ToString
@EqualsAndHashCode
@Log
public final class ShardMaster implements Application {
  public static final int INITIAL_CONFIG_NUM = 0;

  private final int numShards;
  private final Map<Integer, ShardConfig> configs = new TreeMap<>();
  private int currConfigNum = INITIAL_CONFIG_NUM - 1;

  public ShardMaster(int numShards) {
    this.numShards = numShards;
  }

  public interface ShardMasterCommand extends Command {}

  @Data
  public static final class Join implements ShardMasterCommand {
    private final int groupId;
    private final Set<Address> servers;
  }

  @Data
  public static final class Leave implements ShardMasterCommand {
    private final int groupId;
  }

  @Data
  public static final class Move implements ShardMasterCommand {
    private final int groupId;
    private final int shardNum;
  }

  @Data
  public static final class Query implements ShardMasterCommand {
    private final int configNum;

    @Override
    public boolean readOnly() {
      return true;
    }
  }

  public interface ShardMasterResult extends Result {}

  @Data
  public static final class Ok implements ShardMasterResult {}

  @Data
  public static final class Error implements ShardMasterResult {}

  @Data
  public static final class ShardConfig implements ShardMasterResult {
    private final int configNum;

    // groupId -> <group members, shard numbers>
    private final Map<Integer, Pair<Set<Address>, Set<Integer>>> groupInfo;

    private Map<Integer, Pair<Set<Address>, Set<Integer>>> duplicateGroupInfo() {
      Map<Integer, Pair<Set<Address>, Set<Integer>>> newGroupInfo = new TreeMap<>();
      for (int id : groupInfo.keySet()) {
        Pair<Set<Address>, Set<Integer>> pair = groupInfo.get(id);
        Pair<Set<Address>, Set<Integer>> pairCopy =
            new ImmutablePair<>(new TreeSet<>(pair.getLeft()), new TreeSet<>(pair.getRight()));
        newGroupInfo.put(id, pairCopy);
      }
      return newGroupInfo;
    }
  }

  @Override
  public Result execute(Command command) {
    if (command instanceof Join) {
      Join join = (Join) command;

      int groupId = join.groupId();
      Set<Address> addresses = join.servers();
      // If we have no current configs, just add this new group
      if (configs.isEmpty()) {
        Map<Integer, Pair<Set<Address>, Set<Integer>>> newGroupInfo = new TreeMap<>();
        Set<Integer> allShards = new TreeSet<>();
        for (int i = 1; i <= numShards; i++) {
          allShards.add(i);
        }
        newGroupInfo.put(groupId, new ImmutablePair<>(addresses, allShards));
        nextConfig(newGroupInfo);
        return new Ok();
      }

      ShardConfig currConfig = configs.get(currConfigNum);
      if (currConfig.groupInfo().containsKey(groupId)) {
        // Group IDs must be unique
        return new Error();
      }
      Map<Integer, Pair<Set<Address>, Set<Integer>>> newGroupInfo = currConfig.duplicateGroupInfo();
      newGroupInfo.put(groupId, new ImmutablePair<>(addresses, new TreeSet<>()));
      redistribute(newGroupInfo, new TreeSet<>());
      nextConfig(newGroupInfo);

      return new Ok();
    } else if (command instanceof Leave) {
      Leave leave = (Leave) command;

      int leavingId = leave.groupId();

      ShardConfig currConfig = configs.get(currConfigNum);
      if (!currConfig.groupInfo().containsKey(leavingId)) {
        return new Error();
      }
      Map<Integer, Pair<Set<Address>, Set<Integer>>> newGroupInfo = currConfig.duplicateGroupInfo();
      // Remove leaving group from config
      Set<Integer> shardsToMove = newGroupInfo.remove(leavingId).getRight();
      redistribute(newGroupInfo, shardsToMove);
      nextConfig(newGroupInfo);

      return new Ok();
    } else if (command instanceof Move) {
      Move move = (Move) command;

      int shardToMove = move.shardNum();
      int receivingId = move.groupId();
      ShardConfig currConfig = configs.get(currConfigNum);
      if (!currConfig.groupInfo().containsKey(receivingId)) {
        return new Error();
      }
      Map<Integer, Pair<Set<Address>, Set<Integer>>> newGroupInfo = currConfig.duplicateGroupInfo();

      // If shard number is invalid, error
      if (shardToMove < 1 || shardToMove > numShards) {
        return new Error();
      }

      // Add the shard to the receiving group
      if (!newGroupInfo.get(receivingId).getRight().add(shardToMove)) {
        // If the receiving group already had the shard, error
        return new Error();
      }

      // Remove the shard from the group that used to have it
      for (int groupId : newGroupInfo.keySet()) {
        Set<Integer> shards = newGroupInfo.get(groupId).getRight();
        if (shards.remove(shardToMove)) {
          nextConfig(newGroupInfo);
          return new Ok();
        }
      }

      throw new IllegalStateException("Did not find a group that already had shard " + shardToMove);
    } else if (command instanceof Query) {
      Query query = (Query) command;

      // If we don't have a config yet, return error
      if (currConfigNum < INITIAL_CONFIG_NUM) {
        return new Error();
      }
      int configNum = query.configNum();
      // If configNum is -1 or greater than our current config,
      // return the latest
      if (configNum == -1 || configNum > currConfigNum) {
        return configs.get(currConfigNum);
      } else {
        // We increase config nums by 1, so it should always
        // exist as a key
        return configs.get(configNum);
      }
    }

    throw new IllegalArgumentException("Unsupported operation");
  }

  private void redistribute(
      Map<Integer, Pair<Set<Address>, Set<Integer>>> newGroupInfo, Set<Integer> shardsToMove) {
    // Approximate how many shards we want in the new group
    int numGroups = newGroupInfo.size();
    int numShardsPerGroup = numShards / numGroups;
    // Determine how many groups should have numShardsPerGroup and
    // how many should have numShardsPerGroup + 1
    int numGroupsWithMore = numShards % numGroups;

    // Cycle through each existing group, removing shards
    // that we need to redistribute
    for (int id : newGroupInfo.keySet()) {
      Set<Integer> currShards = newGroupInfo.get(id).getRight();
      // Determine how many shards this group should have
      int targetSize = numShardsPerGroup;
      if (numGroupsWithMore > 0) {
        targetSize++;
        numGroupsWithMore--;
      }
      Iterator<Integer> currShardIt = currShards.iterator();
      // If this group has too many, take away some
      while (currShardIt.hasNext() && currShards.size() > targetSize) {
        shardsToMove.add(currShardIt.next());
        currShardIt.remove();
      }
    }

    // Reinitialize so we can get the first n groups with
    // more
    numGroupsWithMore = numShards % numGroups;
    // Redistribute shards to groups that don't have enough
    for (int id : newGroupInfo.keySet()) {
      Set<Integer> currShards = newGroupInfo.get(id).getRight();
      // Determine how many shards this group should have
      int targetSize = numShardsPerGroup;
      if (numGroupsWithMore > 0) {
        targetSize++;
        numGroupsWithMore--;
      }
      // Distribute shards to this group
      Iterator<Integer> shardIt = shardsToMove.iterator();
      while (currShards.size() < targetSize) {
        if (!shardIt.hasNext()) {
          // If we're out of shards to distribute, something is wrong
          throw new IllegalStateException("Ran out of shards to distribute");
        }
        currShards.add(shardIt.next());
        shardIt.remove();
      }
    }
  }

  // Updates the curr config num (increments by 1) and creates a new config
  // with the given group info and the updated config num. Adds the new config
  // into the map of all existing configs.
  private void nextConfig(Map<Integer, Pair<Set<Address>, Set<Integer>>> groupInfo) {
    // Update config num
    currConfigNum++;
    ShardConfig newConfig = new ShardConfig(currConfigNum, groupInfo);
    // Put new config in map
    configs.put(currConfigNum, newConfig);
  }
}
