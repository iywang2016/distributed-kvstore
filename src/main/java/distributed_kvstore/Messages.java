package distributed_kvstore;

import distributed_kvstore.atmostonce.AMOApplication;
import distributed_kvstore.atmostonce.AMOCommand;
import distributed_kvstore.atmostonce.AMOResult;
import distributed_kvstore.framework.Application;
import distributed_kvstore.framework.Message;

import java.util.Map;
import java.util.Set;
import lombok.Data;

@Data
final class ShardStoreRequest implements Message {
  private final AMOCommand command;
}

@Data
final class ShardStoreReply implements Message {
  private final AMOResult result;
}

@Data
final class ShardMoveRequest implements Message {
  private final Map<Integer, AMOApplication<Application>> shardApps;
  private final int configNum;
}

@Data
final class ShardMoveReply implements Message {
  private final Map<Integer, AMOApplication<Application>> shardApps;
  private final int configNum;
}

@Data
final class TransPrepare implements Message {
  private final AMOCommand transaction;
  private final int configNum;
  private final int coordId;
  private final Set<Integer> participatingGroup;
  private final int attemptId;
}

@Data
final class TransPrepareReply implements Message {
  private final boolean isOk;
  private final AMOCommand transaction;
  private final int configNum;
  private final int coordId;
  private final int myId;
  private final int attemptId;
  private final Map<String, String> read;
}

@Data
final class TransCommit implements Message {
  private final AMOCommand transaction;
  private final int configNum;
  private final int coordId;
  private final int attemptId;
  private final Map<String, String> updated;
}

@Data
final class TransCommitReply implements Message {
  private final boolean isOk;
  private final AMOCommand transaction;
  private final int configNum;
  private final int myId;
  private final int attemptId;
}

@Data
final class TransAbort implements Message {
  private final AMOCommand transaction;
  private final int configNum;
  private final int coordId;
  private final int attemptId;
}
