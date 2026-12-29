package distributed_kvstore;

import distributed_kvstore.atmostonce.AMOCommand;
import distributed_kvstore.kvstore.KVStore.SingleKeyCommand;
import distributed_kvstore.kvstore.TransactionalKVStore.Transaction;
import distributed_kvstore.paxos.PaxosReply;
import distributed_kvstore.paxos.PaxosRequest;
import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Client;
import distributed_kvstore.framework.Command;
import distributed_kvstore.framework.Result;
import distributed_kvstore.ShardMaster;
import distributed_kvstore.ShardMaster.ShardConfig;
import java.util.HashSet;
import java.util.Set;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import lombok.extern.java.Log;
import org.apache.commons.lang3.tuple.Pair;

@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
@Log
public class ShardStoreClient extends ShardStoreNode implements Client {
  private ShardStoreRequest currRequest;
  private ShardStoreReply currReply;
  private int sequenceId;
  private ShardConfig config;

  /* -----------------------------------------------------------------------------------------------
   *  Construction and Initialization
   * ---------------------------------------------------------------------------------------------*/
  public ShardStoreClient(Address address, Address[] shardMasters, int numShards) {
    super(address, shardMasters, numShards);
  }

  @Override
  public synchronized void init() {
    updateQuery();
    set(new QueryTimer(), QueryTimer.QUERY_RETRY_MILLIS);
  }

  /* -----------------------------------------------------------------------------------------------
   *  Client Methods
   * ---------------------------------------------------------------------------------------------*/
  @Override
  public synchronized void sendCommand(Command command) {
    if (!(command instanceof SingleKeyCommand) && !(command instanceof Transaction)) {
      return;
    }

    //    System.out.println("new command currReply was " + currReply);
    //    System.out.println("new command currComand was " + currRequest);
    currRequest = new ShardStoreRequest(new AMOCommand(address(), command, sequenceId++));
    currReply = null;

    if (config == null) {
      updateQuery();
    }

    if (command instanceof Transaction) {
      set(new TransTimer(currRequest), TransTimer.TRANS_RETRY_MILLIS);
    } else {
      set(new ClientTimer(currRequest), ClientTimer.CLIENT_RETRY_MILLIS);
    }

    LOG.fine(address() + " is sending " + currRequest);

    Set<Address> targets = getAddressesToSendTo(command);
    if (targets != null) {
      for (Address a : targets) {
        send(currRequest, a);
      }
    }
  }

  @Override
  public synchronized boolean hasResult() {
    return currReply != null;
  }

  @Override
  public synchronized Result getResult() throws InterruptedException {
    while (!this.hasResult()) {
      this.wait();
    }
    //    LOG.fine(address() + " got result for " + currReply.result().seqId());
    return currReply.result().result();
  }

  /* -----------------------------------------------------------------------------------------------
   *  Message Handlers
   * ---------------------------------------------------------------------------------------------*/
  private synchronized void handleShardStoreReply(ShardStoreReply m, Address sender) {
    // check if they gave us an error meanie
    if (m.result().result() instanceof Error) {
      // give up until the next query update?
      return;
    }

    // check if commands match
    if (m.result().seqId() == currRequest.command().seqId()) {
      this.currReply = m;
      this.notify();
    }
    LOG.fine(address() + " GOT RESPONSE FOR " + m + " and the response was " + m.result());
  }

  private void handlePaxosReply(PaxosReply m, Address sender) {
    // in theory only reply is config changes? so true me the append/puts go to handle shard store
    // thanks me
    if (!(m.result().result() instanceof ShardConfig)) {
      return;
    }

    ShardConfig sc = (ShardConfig) m.result().result();
    if (config == null || sc.configNum() > this.config.configNum()) {
      LOG.fine(address() + " is moving to config " + sc.configNum());
      config = sc;
    }
  }

  /* -----------------------------------------------------------------------------------------------
   *  Timer Handlers
   * ---------------------------------------------------------------------------------------------*/
  private synchronized void onClientTimer(ClientTimer t) {
    updateQuery();
    if (currReply == null && t.request().command().seqId() == currRequest.command().seqId()) {
      Set<Address> addressesToSendTo = getAddressesToSendTo(t.request().command().command());
      if (addressesToSendTo != null) {
        // Resend request
        /* 🆁 ⚜️*/
        for (Address add /* ➕ ± pm */ : addressesToSendTo) {
          send(t.request(), add);
        }
      }
      set(t, ClientTimer.CLIENT_RETRY_MILLIS);
    }
  }

  private synchronized void onQueryTimer(QueryTimer t) {
    updateQuery();
    set(t, QueryTimer.QUERY_RETRY_MILLIS);
  }

  private synchronized void onTransTimer(TransTimer t) {
    updateQuery();
    if (!t.request().equals(this.currRequest)) {
      return;
    }

    if (currReply != null && currReply.result().seqId() == t.request().command().seqId()) {
      return;
    }

    Set<Address> addressesToSentTo = getAddressesToSendTo(t.request().command().command());
    if (addressesToSentTo != null) {
      for (Address a : addressesToSentTo) {
        send(t.request(), a);
      }
    }

    LOG.fine("⏰⏰⏰⏰⏰ FIRE " + address() + " FOR " + t + " currReply is " + currReply);
    set(t, TransTimer.TRANS_RETRY_MILLIS);
  }

  /* -----------------------------------------------------------------------------------------------
   *  Utils
   * ---------------------------------------------------------------------------------------------*/

  private Set<Address> getAddressesToSendTo(Command c) {
    if (config == null) return null;

    Set<Address> addresses = new HashSet<>();

    if (c instanceof SingleKeyCommand skc) {
      int shardNum = keyToShard(skc.key());
      for (Pair<Set<Address>, Set<Integer>> info : config.groupInfo().values()) {
        if (info.getRight().contains(shardNum)) {
          addresses.addAll(info.getLeft());
          break;
        }
      }
    } else if (c instanceof Transaction t) {
      for (String key : t.keySet()) {
        int shardNum = keyToShard(key);
        for (Pair<Set<Address>, Set<Integer>> info : config.groupInfo().values()) {
          if (info.getRight().contains(shardNum)) {
            addresses.addAll(info.getLeft());
          }
        }
      }
    }
    return addresses;
  }

  private void updateQuery() {
    // i love code quality
    // and hardcoding
    PaxosRequest pr =
        new PaxosRequest(new AMOCommand(this.address(), new ShardMaster.Query(-1), -1));
    this.broadcastToShardMasters(pr);
  }
}
