package distributed_kvstore.atmostonce;

import java.util.*;

import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Application;
import distributed_kvstore.framework.Command;
import distributed_kvstore.framework.Result;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.ToString;

@EqualsAndHashCode
@ToString
@RequiredArgsConstructor
public final class AMOApplication<T extends Application> implements Application {
  @Getter @NonNull private final T application;

  private final Map<Address, Integer> recentExecutedSeq = new HashMap<>();
  private final Map<Address, Map<Integer, Result>> recentExecutedResult = new HashMap<>();

  @Override
  public AMOResult execute(Command command) {
    if (!(command instanceof AMOCommand)) {
      throw new IllegalArgumentException();
    }

    AMOCommand amoCommand = (AMOCommand) command;
    Address clientAdd = amoCommand.address();
    int seqId = amoCommand.seqId();
    if (alreadyExecuted(amoCommand)) {
      Result res = recentExecutedResult.get(clientAdd).get(seqId);
      return new AMOResult(res, seqId);
    }

    Result res = application.execute(amoCommand.command());
    recentExecutedSeq.put(clientAdd, seqId);
    if (!recentExecutedResult.containsKey(clientAdd)) {
      recentExecutedResult.put(clientAdd, new HashMap<>());
    }
    recentExecutedResult.get(clientAdd).put(seqId, res);
    if (recentExecutedResult.get(clientAdd).size() > 1) {
      Iterator<Integer> itr = recentExecutedResult.get(clientAdd).keySet().iterator();
      while (itr.hasNext()) {
        int id = itr.next();
        if (id < seqId) {
          itr.remove();
        }
      }
    }

    return new AMOResult(res, seqId);
  }

  public Result executeReadOnly(Command command) {
    if (!command.readOnly()) {
      throw new IllegalArgumentException();
    }

    if (command instanceof AMOCommand) {
      return execute(command);
    }

    return application.execute(command);
  }

  public boolean alreadyExecuted(AMOCommand amoCommand) {
    Address clientAdd = amoCommand.address();
    int seqId = amoCommand.seqId();
    int recentId = -1;
    if (recentExecutedSeq.containsKey(clientAdd)) {
      recentId = recentExecutedSeq.get(clientAdd);
    }
    return recentId + 1 > seqId;
  }
}
