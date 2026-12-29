package distributed_kvstore;

import distributed_kvstore.atmostonce.AMOApplication;
import distributed_kvstore.atmostonce.AMOCommand;
import distributed_kvstore.atmostonce.AMOResult;
import distributed_kvstore.kvstore.KVStore.KVStoreResult;
import distributed_kvstore.kvstore.KVStore.SingleKeyCommand;
import distributed_kvstore.kvstore.TransactionalKVStore;
import distributed_kvstore.kvstore.TransactionalKVStore.Transaction;
import distributed_kvstore.paxos.PaxosDecision;
import distributed_kvstore.paxos.PaxosReply;
import distributed_kvstore.paxos.PaxosRequest;
import distributed_kvstore.paxos.PaxosServer;
import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Application;
import distributed_kvstore.framework.Command;
import distributed_kvstore.framework.Message;
import distributed_kvstore.ShardMaster;
import distributed_kvstore.ShardMaster.ShardConfig;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import lombok.extern.java.Log;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;

@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
@Log
public class ShardStoreServer extends ShardStoreNode {
  private static final String PAXOS_ADDRESS_ID = "paxos";
  private final Address[] group;
  private final int groupId;
  private Address paxosAddress;
  // im going to scream claude is ahaving a field day with this one
  private Map<Integer, Pair<Set<Address>, ShardMoveRequest>> groupsThatIAmWaitingReply;
  private Set<Integer> shardsThatINeed;
  private int configNum; // this is technically redundant but im scared
  private ShardConfig currentShardConfig;
  private ShardConfig nextShardConfig;
  private Map<Integer, AMOApplication<Application>> shardsApps;
  private boolean reconfiguringQuestionMark;

  // trans stuff
  // map transaction to the keys they are locking
  private Map<AMOCommand, Set<String>>
      keysLocked; // TODO finish moving to commands instead of trans
  private Map<AMOCommand, TransactionStuff> currentTrans;
  // i hate pairs nvm it's a map
  // left is attempt id, right is transaction
  private Map<AMOCommand, Integer> preparedTrans;
  // client adress -> highest seqeuence id gotten
  private Map<Address, Integer> highestClientExe;

  // store old replies
  // command --> reply
  private Map<AMOCommand, KVStoreResult> oldResults;
  // store old trans
  // command -> last highest known attempt id if it comes back
  private Map<AMOCommand, Integer> highestAttemptId;

  /* -----------------------------------------------------------------------------------------------
   *  Construction and Initialization
   * ---------------------------------------------------------------------------------------------*/
  public ShardStoreServer(
      Address address, Address[] shardMasters, int numShards, Address[] group, int groupId) {
    super(address, shardMasters, numShards);
    this.group = group;
    this.groupId = groupId;
    groupsThatIAmWaitingReply = new HashMap<>();
    shardsThatINeed = new TreeSet<>();
    configNum = -1;
    shardsApps = new HashMap<>();

    keysLocked = new HashMap<>();
    currentTrans = new HashMap<>();
    preparedTrans = new HashMap<>();
    highestClientExe = new HashMap<>();
    oldResults = new HashMap<>();
    highestAttemptId = new HashMap<>();
  }

  @Override
  public void init() {
    // Setup Paxos
    paxosAddress = Address.subAddress(address(), PAXOS_ADDRESS_ID);

    Address[] paxosAddresses = new Address[group.length];
    for (int i = 0; i < paxosAddresses.length; i++) {
      paxosAddresses[i] = Address.subAddress(group[i], PAXOS_ADDRESS_ID);
    }

    PaxosServer paxosServer = new PaxosServer(paxosAddress, paxosAddresses, address());
    addSubNode(paxosServer);
    paxosServer.init();

    updateQuery();
    // set query timer
    set(new QueryTimer(), QueryTimer.QUERY_RETRY_MILLIS);
    // set shard move timer
    set(new ShardMoveTimer(), ShardMoveTimer.SHARD_MOVE_RETRY_MILLIS);
  }

  /* -----------------------------------------------------------------------------------------------
   *  Message Handlers
   * ---------------------------------------------------------------------------------------------*/
  private void handleShardStoreRequest(ShardStoreRequest m, Address sender) {
    process(m.command(), false);
  }

  private void handlePaxosDecision(PaxosDecision m, Address sender) {
    process(m.command(), true);
  }

  private void handleShardMoveRequest(ShardMoveRequest m, Address sender) {
    process(new ShardMove(m.shardApps(), m.configNum(), sender), false);
  }

  private void handleShardMoveReply(ShardMoveReply m, Address sender) {
    process(new ShardMoveAck(m.shardApps(), m.configNum(), sender), false);
  }

  private void handlePaxosReply(PaxosReply m, Address sender) {
    // in case we get error config from shardmaster
    if (!(m.result().result() instanceof ShardConfig sc)) return;
    process(new NewConfig(sc), false);
  }

  // part 3 stuff
  private void handleTransPrepare(TransPrepare m, Address sender) {
    process(new ServerTransPrepare(m, sender), false);
  }

  private void handleTransPrepareReply(TransPrepareReply m, Address sender) {
    process(new ServerTransPrepareReply(m), false);
  }

  private void handleTransCommit(TransCommit m, Address sender) {
    process(new ServerTransCommit(m, sender), false);
  }

  private void handleTransCommitReply(TransCommitReply m, Address sender) {
    process(new ServerTransCommitReply(m), false);
  }

  private void handleTransAbort(TransAbort m, Address sender) {
    process(new ServerTransAbort(m), false);
  }

  /* -----------------------------------------------------------------------------------------------
   *  Timer Handlers
   * ---------------------------------------------------------------------------------------------*/
  private synchronized void onQueryTimer(QueryTimer t) {
    if (!reconfiguringQuestionMark) {
      // only query again if we're done with current one
      updateQuery();
    }

    set(t, QueryTimer.QUERY_RETRY_MILLIS);
  }

  private synchronized void onShardMoveTimer(ShardMoveTimer t) {
    if (!preparedTrans.isEmpty()) {
      set(t, ShardMoveTimer.SHARD_MOVE_RETRY_MILLIS);
      return;
    }
    // resend all shard move reqs
    for (Pair<Set<Address>, ShardMoveRequest> pear : groupsThatIAmWaitingReply.values()) {
      Set<Address> groupsToSend = pear.getLeft();
      for (Address addr : groupsToSend) {
        send(pear.getRight(), addr);
      }
    }
    // reset timer
    set(t, ShardMoveTimer.SHARD_MOVE_RETRY_MILLIS);
  }

  private synchronized void onServerTransTimer(ServerTransTimer t) {
    // check if waiting on prepareReplies
    if (t.ts().groupsInvolved().size() != t.ts().prepareGroupsIWait().size()) {

      // unless i make another field have to recalc max maybe i should helper
      int max = -1;
      for (int id : t.ts().groupsInvolved()) {
        if (id > max) max = id;
      }
      // in theory shouldn't have a timer for this trans if im not the leader but in case
      if (groupId != max) return;

      if (!preparedTrans.containsKey(t.ts().clientCommand())) {
        return;
      }

      // increment the attemptId for prepares only
      //      LOG.fine(" 🏳️‍🌈 TIMER HAS FIRED FOR trans " + t.ts().clientCommand().address() + "
      // for the trans " + t.ts() + " with prpeared tras " + preparedTrans + " client command " +
      // t.ts().clientCommand());

      highestAttemptId.put(
          t.ts().clientCommand(),
          Math.max(t.attemptId(), highestAttemptId.get(t.ts().clientCommand())));
      t.attemptId(highestAttemptId.get(t.ts().clientCommand()));

      TransPrepare tp =
          new TransPrepare(
              t.ts().clientCommand(), configNum, max, t.ts().groupsInvolved(), t.attemptId());
      TransAbort ta =
          new TransAbort(t.ts().clientCommand(), t.ts().transConfigNum(), max, t.attemptId() - 1);

      for (int g : t.ts().groupsInvolved()) {
        //        broadcastToGroup(g, ta);
        broadcastToGroup(g, tp);
      }

      set(t, ServerTransTimer.SERVER_TRANS_RETRY_MILLIS);

      // otherwise are we waiting on commitreplies?
    } else if (t.ts().groupsInvolved.size() != t.ts().commitGroupsIWait().size()) {

      int max = -1;
      for (int id : t.ts().groupsInvolved()) {
        if (id > max) max = id;
      }
      // in theory shouldn't have a timer for this trans if im not the leader but in case
      if (groupId != max) return;

      // they cannot say no to anything just keep sending the exact same commit until
      // they say yes

      if (!currentTrans.containsKey(t.ts().clientCommand())
          || currentTrans.get(t.ts().clientCommand()) != t.ts()) {
        return;
      }

      TransCommit tc =
          new TransCommit(
              t.ts().clientCommand(), t.ts().transConfigNum(), max, t.attemptId(), t.ts().merged());

      for (int group : t.ts().groupsInvolved()) {
        broadcastToGroup(group, tc);
      }
      set(t, ServerTransTimer.SERVER_TRANS_RETRY_MILLIS);
      // otherwise let the timer fall through

    } else {
      return;
    }

    // check if we have gotten all replies we need
    // if not check if we are sending prepares again
    // if if not then send commits again
    // don't reset timer if so
  }

  /* -----------------------------------------------------------------------------------------------
   *  Utils
   * ---------------------------------------------------------------------------------------------*/

  private void process(Command command, boolean replicated) {
    //    System.out.println("processing " + command.toString().substring(0, 30) + "repliaced " +
    // replicated);
    //    if (replicated) command = ((AMOCommand)command).command();

    if (command instanceof ShardMove sm) {
      processShardMove(sm, replicated);
    } else if (command instanceof ShardMoveAck sma /*🥚*/) {
      processShardMoveAck(sma, replicated);
    } else if (command instanceof NewConfig nc) {
      processNewConfig(nc, replicated);
    } else if (command instanceof ServerTransPrepare tp) {
      processTransPrepare(tp, replicated);
    } else if (command instanceof ServerTransPrepareReply tpr) {
      processTransPrepareReply(tpr, replicated);
    } else if (command instanceof ServerTransCommit tc) {
      processTransCommit(tc, replicated);
    } else if (command instanceof ServerTransCommitReply tcr) {
      processTransCommitReply(tcr, replicated);
    } else if (command instanceof ServerTransAbort ta) {
      processTransAbort(ta, replicated);
    } else if (command instanceof AMOCommand c) {
      processAMOCommand(c, replicated);
    } else {
      throw new IllegalArgumentException(
          "got a command i no know what do " + command + " was it replicated?: " + replicated);
    }
  }

  private void processTransAbort(ServerTransAbort ta, boolean replicated) {
    if (!replicated) {
      handleMessage(new PaxosRequest(new AMOCommand(address(), ta, -1)), paxosAddress);
      return;
    }
    TransAbort msgTa = ta.ta();

    if (configNum != msgTa.configNum()) return;

    // check if already aborted
    if (!preparedTrans.containsKey(msgTa.transaction())) return;

    LOG.fine(" 👶👴 " + address() + " is gonna abort " + msgTa.transaction());
    if (currentTrans.get(msgTa.transaction()) != null)
      LOG.fine(
          " prepare groups were " + currentTrans.get(msgTa.transaction()).prepareGroupsIWait());

    if (preparedTrans.get(msgTa.transaction()) <= msgTa.attemptId()) {
      Transaction trans = (Transaction) msgTa.transaction().command();
      for (String key : trans.keySet()) {
        int shardNum = keyToShard(key);
        if (shardsApps.containsKey(shardNum)) {
          keysLocked.remove(msgTa.transaction());
        }
      }
      preparedTrans.remove(msgTa.transaction());
    }
    //    else if (preparedTrans.get(msgTa.transaction()) < msgTa.attemptId()) {
    //      System.out.println("ATTEMPT ID WAS WRONG WAS " + msgTa.attemptId() + " but expected " +
    // preparedTrans.get(msgTa.transaction()));
    //      System.exit(1);
    //    }

    if (ta.ta().coordId() != groupId) currentTrans.remove(msgTa.transaction());
  }

  private void processTransCommitReply(ServerTransCommitReply tcr, boolean replicated) {
    if (oldResults.containsKey(tcr.tcr().transaction())) {
      AMOResult amoResult =
          new AMOResult(oldResults.get(tcr.tcr().transaction()), tcr.tcr().transaction().seqId());
      //      LOG.fine("🫡  sending repeat reply which is " +
      // oldResults.get(tcr.tcr().transaction()) + " for the command " + tcr.tcr().transaction());
      send(new ShardStoreReply(amoResult), tcr.tcr().transaction().address());
      return;
    }

    if (!replicated) {
      handleMessage(new PaxosRequest(new AMOCommand(address(), tcr, -1)), paxosAddress);
      return;
    }

    TransCommitReply msgTcr = tcr.tcr();
    TransactionStuff currTrans = currentTrans.get(msgTcr.transaction());
    if (currTrans == null || currTrans.transConfigNum() != msgTcr.configNum()) {
      if (currTrans != null) {
        AMOResult amoResult = new AMOResult(currTrans.finalRes, currTrans.clientCommand().seqId());
        send(new ShardStoreReply(amoResult), currTrans.clientCommand().address());
        LOG.fine("💎 i just sent an out of date config num uwu " + amoResult);
      }
      return;
    }

    if (currTrans.commitGroupsIWait().containsKey(msgTcr.myId())) {
      return;
    }

    // add responding server to groups that responded to commit
    currTrans.commitGroupsIWait().put(msgTcr.myId(), msgTcr);

    // if everyone responded we can check if we can send back
    //    System.out.println("IWIWI" + currTrans.groupsInvolved());
    //    System.out.println("UEUEUEU" + currTrans.commitGroupsIWait().keySet());
    //    System.exit(1);
    if (currTrans.commitGroupsIWait().keySet().equals(currTrans.groupsInvolved())
        && currentTrans.containsKey(msgTcr.transaction())) {
      //      if (currTrans.commitGroupsIWait().isEmpty()) {
      //        System.out.println("really bad again");
      //        System.exit(1);
      //      }
      //      System.out.println("final result is " + currTrans.finalRes + " command/transaction is
      // " + currTrans.clientCommand() +" keys and values were" + currTrans.merged());
      AMOResult amoResult = new AMOResult(currTrans.finalRes, currTrans.clientCommand().seqId());
      LOG.fine(
          address()
              + " sending to "
              + currTrans.clientCommand().address()
              + " the result "
              + currTrans.finalRes
              + " for the command "
              + currTrans.clientCommand()
              + "||");
      LOG.fine("🎰 the oldResults was " + oldResults);
      if (currTrans.finalRes == null) {
        LOG.fine(" 🌝 current trans was " + currentTrans);
      }
      send(new ShardStoreReply(amoResult), currTrans.clientCommand().address());

      currentTrans.remove(msgTcr.transaction());

      //      LOG.fine("now currentTrans looks like " + currentTrans);
    } else {
      if (!currentTrans.containsKey(msgTcr.transaction())) LOG.fine(" we do not own that message");
    }
  }

  private void processTransCommit(ServerTransCommit tc, boolean replicated) {
    //    System.out.println("BBBBBBBBBBBB");
    if (!replicated) {
      handleMessage(new PaxosRequest(new AMOCommand(address(), tc, -1)), paxosAddress);
      return;
    }

    TransCommit msgTc = tc.tc();

    // wrong config possibly old message
    if (configNum != msgTc.configNum()) {
      // why aare there so many eception i can choose whatever sounds the most fun
      //      System.out.println("something really really bad happened");
      //      System.exit(1);
      //      throw new IllegalMonitorStateException("COMMIT FAILED BAD CONFIG NUM SHOULD NOT
      // OCCUR");
      //      send(new TransCommitReply(false, msgTc.transaction(), msgTc.configNum(), groupId,
      //          msgTc.attemptId()), tc.sender());
      return;
    }

    // we are still sending OK here since it's most likely already done
    if (!preparedTrans.containsKey(msgTc.transaction())) {
      keysLocked.remove(msgTc.transaction());
      send(
          new TransCommitReply(
              true, msgTc.transaction(), msgTc.configNum(), groupId, msgTc.attemptId()),
          tc.sender());
      //      LOG.fine("💔 someone already did this" + msgTc.transaction());
      return;
    }

    // get only keys relevant to our shards
    Set<String> myGroupKey = new HashSet<>();
    Transaction trans = (Transaction) msgTc.transaction().command();
    for (String key : trans.keySet()) {
      int shardNum = keyToShard(key);
      if (shardsApps.containsKey(shardNum)) {
        myGroupKey.add(key);
      }
    }

    // override our keys with what coord gave us
    Map<String, String> updatedValues = msgTc.updated();
    for (String key : trans.writeSet()) {
      if (myGroupKey.contains(key)) {
        int shardNum = keyToShard(key);
        TransactionalKVStore store = (TransactionalKVStore) shardsApps.get(shardNum).application();

        if (updatedValues.containsKey(key)) {
          String res = store.storage.put(key, updatedValues.get(key));
          if (res != null && !res.equals(store.storage.get(key))) {
            LOG.fine(
                address()
                    + " replaced"
                    + key
                    + " key value of "
                    + res
                    + " with "
                    + store.storage.get(key));
          } else {
            LOG.fine(address() + " added key value" + key + store.storage.get(key));
          }
        } else {
          LOG.fine(address() + " just removed key value" + key + store.storage.get(key));
          store.storage.remove(key);
        }
      }
    }

    // free locks
    keysLocked.remove(msgTc.transaction());
    //    for (String key : msgTc.transaction().keySet()) {
    //      if (shardsApps.containsKey(keyToShard(key))) {
    //        keysLocked.remove(key);
    //      }
    //    }
    // no longer working with this transaction
    preparedTrans.remove(msgTc.transaction());

    sendToGroupButNotMe(
        new TransCommitReply(
            true, msgTc.transaction(), msgTc.configNum(), groupId, msgTc.attemptId()),
        tc.sender());
  }

  private void processTransPrepareReply(ServerTransPrepareReply tpr, boolean replicated) {
    TransPrepareReply msgTrp = tpr.tpr();
    TransactionStuff currTrans = currentTrans.get(msgTrp.transaction());
    if (currTrans == null || currTrans.transConfigNum() != msgTrp.configNum()) {
      //      if (currTrans != null ) System.out.println("something extra bad happened");
      return;
    }
    // duplicate reply ignore
    if (currTrans.prepareGroupsIWait().containsKey(msgTrp.myId())) {
      //      System.out.println("IGNORING DUPE REPLY from " + msgTrp.myId());
      return;
    }

    // if attempt id wrong no count
    if (preparedTrans.get(msgTrp.transaction()) != null
        && preparedTrans.get(msgTrp.transaction()) != msgTrp.attemptId()) {
      return;
    }

    //    System.out.println("AAAAAAAAA");
    if (!replicated) {
      handleMessage(new PaxosRequest(new AMOCommand(address(), tpr, -1)), paxosAddress);
      return;
    }

    LOG.fine(
        "🧑‍🏫" + address() + " accepting a prepareReply with attemptID " + msgTrp.attemptId());

    // combine what we just got into the master updated list
    if (msgTrp.read() != null) {
      currTrans.merged().putAll(msgTrp.read());
    }

    // add that sender to the servers that have replied
    currTrans.prepareGroupsIWait().put(msgTrp.myId(), msgTrp);

    // double safety check if we already executed this trans
    if (currTrans.finalRes != null) return;

    // if everyone has replied try to execute and commit
    if (currTrans.prepareGroupsIWait().size() == currTrans.groupsInvolved().size()) {
      boolean allOk = true;
      // check no one said no
      for (TransPrepareReply t : currTrans.prepareGroupsIWait.values()) {
        if (!t.isOk()) {
          allOk = false;
          break;
        }
      }

      if (allOk) {
        // execute all of the changes locally on the master list
        Transaction trans = (Transaction) msgTrp.transaction().command();
        KVStoreResult fs = trans.run(currTrans.merged());
        //        LOG.fine("final result for " + currTrans.clientCommand().address() + " is " + fs +
        // " for the command " + currTrans.clientCommand());

        //        System.out.println("final result is " + fs + " command is " +
        // currTrans.clientCommand() +" keys and values were" + currTrans.merged() +  " transaction
        // was " + msgTrp.transaction());
        currTrans.finalRes = fs;
        oldResults.put(msgTrp.transaction(), fs);
        if (fs == null) throw new IllegalStateException("NULL RESULT");

        // send the results to everyone to grab their relevant data from the execution
        TransCommit tc =
            new TransCommit(
                msgTrp.transaction(),
                msgTrp.configNum(),
                msgTrp.coordId(),
                msgTrp.attemptId(),
                currTrans.merged());

        for (int group : currTrans.groupsInvolved) {
          broadcastToGroup(group, tc);
        }
      } else {
        // someone did an oopsie and we don't execute anything and tell everyone to drop locks
        //        System.out.println("giving up because not all okay");
        TransAbort ta =
            new TransAbort(
                msgTrp.transaction(), msgTrp.configNum(), msgTrp.coordId(), msgTrp.attemptId());

        for (int group : currTrans.groupsInvolved) {
          broadcastToGroup(group, ta);
        }

        currentTrans.remove(msgTrp.transaction());
        currTrans.prepareGroupsIWait.clear();
        currTrans.merged().clear();
      }
    }
  }

  private void processTransPrepare(ServerTransPrepare tp, boolean replicated) {
    if (!replicated) {
      handleMessage(new PaxosRequest(new AMOCommand(address(), tp, -1)), paxosAddress);
      return;
    }
    TransPrepare msgTp = tp.tp();

    // need to abort current one
    if (preparedTrans.containsKey(msgTp.transaction())
        && preparedTrans.get(msgTp.transaction()) < msgTp.attemptId()) {
      //      handleMessage(new TransAbort(msgTp.transaction(), msgTp.configNum(),
      //          msgTp.coordId(), preparedTrans.get(msgTp.transaction())));
      LOG.fine(
          "📝"
              + address()
              + " is aborting bc higher num of "
              + msgTp.attemptId()
              + " but was "
              + preparedTrans.get(msgTp.transaction()));
      processTransAbort(
          new ServerTransAbort(
              new TransAbort(
                  msgTp.transaction(),
                  msgTp.configNum(),
                  msgTp.coordId(),
                  preparedTrans.get(msgTp.transaction()))),
          false);
      // keep going after aborting with this new one
    }

    // configs no match
    if (configNum != msgTp.configNum()) {
      sendToGroupButNotMe(
          new TransPrepareReply(
              false,
              msgTp.transaction(),
              msgTp.configNum(),
              msgTp.coordId(),
              groupId,
              msgTp.attemptId(),
              null),
          tp.sender());
      return;
    }

    // currently reconfig
    if (reconfiguringQuestionMark) {
      sendToGroupButNotMe(
          new TransPrepareReply(
              false,
              msgTp.transaction(),
              msgTp.configNum(),
              msgTp.coordId(),
              groupId,
              msgTp.attemptId(),
              null),
          tp.sender());
      return;
    }

    // if msg duped and we already done with that ignore
    //    if (highestAttemptId.get(msgTp.transaction()) != null
    //        && highestAttemptId.get(msgTp.transaction()) < msgTp.attemptId()) {
    //      return;
    //    }

    Transaction trans = (Transaction) msgTp.transaction().command();
    // TODO
    // if msg equal then resend req?
    if (highestAttemptId.get(msgTp.transaction()) != null
        && highestAttemptId.get(msgTp.transaction()) == msgTp.attemptId()
        // checking if we happened to not execute already
        && (keysLocked.get(msgTp.transaction()) != null
            && keysLocked.containsKey(msgTp.transaction()))) {
      Map<String, String> read = new HashMap<>();
      for (String key : trans.readSet()) {
        int shardNum = keyToShard(key);
        if (shardsApps.containsKey(shardNum)) {
          TransactionalKVStore store =
              (TransactionalKVStore) shardsApps.get(shardNum).application();
          if (store.storage.containsKey(key)) {
            read.put(key, store.storage.get(key));
          }
        }
      }
      sendToGroupButNotMe(
          new TransPrepareReply(
              true,
              msgTp.transaction(),
              msgTp.configNum(),
              msgTp.coordId(),
              groupId,
              msgTp.attemptId(),
              read),
          tp.sender());
      //      LOG.fine("🦈 duped message " + msgTp);
      return;
    }

    // if message was duped resend okay don't try to lock again
    if (preparedTrans.containsKey(msgTp.transaction())
        && msgTp.attemptId() == preparedTrans.get(msgTp.transaction())) {
      Map<String, String> read = new HashMap<>();
      for (String key : trans.readSet()) {
        int shardNum = keyToShard(key);
        if (shardsApps.containsKey(shardNum)) {
          TransactionalKVStore store =
              (TransactionalKVStore) shardsApps.get(shardNum).application();
          if (store.storage.containsKey(key)) {
            read.put(key, store.storage.get(key));
          }
        }
      }
      sendToGroupButNotMe(
          new TransPrepareReply(
              true,
              msgTp.transaction(),
              msgTp.configNum(),
              msgTp.coordId(),
              groupId,
              msgTp.attemptId(),
              read),
          tp.sender());
      //      LOG.fine("🦈 duped message " + msgTp);
      return;
    }

    // if this clint 🪨 has already seen a higher seq id give up
    if (highestClientExe.get(msgTp.transaction().address()) != null
        && highestClientExe.get(msgTp.transaction().address()) > msgTp.transaction().seqId()) {
      return;
    }

    // TODO maybe put this earlier
    highestAttemptId.put(
        msgTp.transaction(),
        Math.max(highestAttemptId.getOrDefault(msgTp.transaction(), 0), msgTp.attemptId()));

    // find from all keys involved which ones belong to us
    Set<String> keyReq = trans.keySet();
    Set<String> myGroupKey = new HashSet<>();
    for (String key : keyReq) {
      int shardNum = keyToShard(key);
      if (shardsApps.containsKey(shardNum)) {
        myGroupKey.add(key);
      }
    }

    // make sure nothing is locked
    for (String key : myGroupKey) {
      for (Set<String> transKeyLock : keysLocked.values()) {
        if (transKeyLock.contains(key)) {

          //          LOG.fine("🪢🪢 intersecting locked keys that " + address() + " wants: ");
          //          LOG.fine(" for the transaction " + msgTp.transaction() + " the attempt id is "
          // + msgTp.attemptId());
          //          LOG.fine(" the prepared trans is " + preparedTrans);
          //          for (String k : myGroupKey) {
          //            for (AMOCommand c : keysLocked.keySet()) {
          //              Set<String> locked = keysLocked.get(c);
          //              if (locked.contains(k)) LOG.fine("  " + k + " is held by " + c);
          //            }
          //          }

          sendToGroupButNotMe(
              new TransPrepareReply(
                  false,
                  msgTp.transaction(),
                  msgTp.configNum(),
                  msgTp.coordId(),
                  groupId,
                  msgTp.attemptId(),
                  null),
              tp.sender());
          return;
        }
      }
    }

    //    LOG.fine("" + msgTp.transaction().command());
    //    LOG.fine("  START OF 🔑 ");
    //    for (AMOCommand a : keysLocked.keySet()) {
    //      LOG.fine(" key is \n " + a + " value is " + keysLocked.get(a));
    //    }
    //    LOG.fine(" END OF  🔑 ");

    //    AMOCommand client = currentTrans.get(msgTp.transaction()).clientCommand();
    // lock those keys
    keysLocked.put(msgTp.transaction(), new HashSet<>(myGroupKey));
    //    LOG.fine("🏧🏧 I AM QUITE LITERALLY JUST PUT THIS TRANSACTION WITH THIS KEY" +
    // msgTp.transaction() + " THES EKEYS " + keysLocked.get(msgTp.transaction()));

    // send all relevant data to coord so they can execute
    Map<String, String> read = new HashMap<>();
    for (String key : trans.keySet()) {
      int shardNum = keyToShard(key);
      if (shardsApps.containsKey(shardNum)) {
        TransactionalKVStore store = (TransactionalKVStore) shardsApps.get(shardNum).application();
        if (store.storage.containsKey(key)) {
          read.put(key, store.storage.get(key));
        }
      }
    }

    preparedTrans.put(msgTp.transaction(), msgTp.attemptId());
    sendToGroupButNotMe(
        new TransPrepareReply(
            true,
            msgTp.transaction(),
            msgTp.configNum(),
            msgTp.coordId(),
            groupId,
            msgTp.attemptId(),
            read),
        tp.sender());
  }

  private void processNewConfig(NewConfig m, boolean replicated) {
    // dont reconfigure if currently trans
    if (!keysLocked.isEmpty()) return;
    if (reconfiguringQuestionMark) return;
    ShardConfig sc = m.sc();
    if (this.configNum != -1 && this.configNum + 1 != sc.configNum()) return;

    if (replicated) {
      Pair<Set<Address>, Set<Integer>> shards = sc.groupInfo().get(groupId);
      nextShardConfig = m.sc();
      if (shards == null) {
        shards = new ImmutablePair<>(null, new HashSet<>());
      }
      //      LOG.fine(
      //          address()
      //              + " getting a new config "
      //              + sc.configNum()
      //              + " with shards "
      //              + shards.getRight()
      //              + "AAAA");
      if (this.configNum == -1) {
        // first config #selfie
        //        LOG.fine("and this is our first config ever");

        // Create AMOApplication for each shard
        Set<Integer> shardNums = shards.getRight();
        for (int shardNum : shardNums) {
          this.shardsApps.put(shardNum, new AMOApplication<>(new TransactionalKVStore()));
        }
      } else {
        //        LOG.fine("and we were on config " + configNum);
        // we love variables in this household
        Set<Integer> currShards = shardsApps.keySet();
        Set<Integer> upcomingShards = shards.getRight();

        // group id -> (map of shards -> applications)
        Map<Integer, Map<Integer, AMOApplication<Application>>> toMove = null;
        // if we are losing shards
        for (int shard : currShards) {
          if (upcomingShards.contains(shard)) continue;
          // We are reconfiguring (transitioning)!! uwu
          this.reconfiguringQuestionMark = true;

          if (toMove == null) toMove = new HashMap<>();

          // figure out which group this is going to
          for (int group : sc.groupInfo().keySet()) {
            if (sc.groupInfo().get(group).getRight().contains(shard)) {
              toMove.putIfAbsent(group, new HashMap<>());
              toMove.get(group).put(shard, shardsApps.get(shard));
              break; /*💔*/
            }
          }
        }

        // create new shardmovereqs (map with only the requested keys)
        if (toMove != null) {
          for (int group : toMove.keySet()) {
            //            LOG.fine(
            //                address()
            //                    + " is moving "
            //                    + toMove.get(group).keySet()
            //                    + " to group "
            //                    + group
            //                    + " based on config "
            //                    + configNum);
            ShardMoveRequest smr = new ShardMoveRequest(toMove.get(group), configNum);
            Set<Address> groupAddressesToSend = sc.groupInfo().get(group).getLeft();
            // add that server to servers we are sending to
            groupsThatIAmWaitingReply.put(group, new ImmutablePair<>(groupAddressesToSend, smr));
            for (Address addr : groupAddressesToSend) {
              send(smr, addr);
            }
          }
        }

        // if we are againinig sahrsd
        for (int shard : upcomingShards) {
          if (currShards.contains(shard)) continue;

          // We are reconfiguring (transitioning)!! uwu
          this.reconfiguringQuestionMark = true;

          shardsThatINeed.add(shard);
        }

        //        LOG.fine(address() + " needs to gain shards " + shardsThatINeed);
      }

      if (!reconfiguringQuestionMark) {
        configNum = sc.configNum();
        currentShardConfig = sc;
        nextShardConfig = null;
      }
    } else {
      handleMessage(new PaxosRequest(new AMOCommand(address(), m, -1)), paxosAddress);
    }
  }

  private void processAMOCommand(AMOCommand m, boolean replicated) {
    //    System.out.print(" what am i " + m);
    // denied
    if (reconfiguringQuestionMark) {
      return;
    }

    if (replicated) {

      // update client's highest execute if not a skc or trans then it's gonna crash anyways
      highestClientExe.put(
          m.address(), Math.max(highestClientExe.getOrDefault(m.address(), m.seqId()), m.seqId()));

      if ((m.command() instanceof SingleKeyCommand skc)) {
        // deepseek??????

        // Determine which shard takes care of this key
        int shardNum = keyToShard(skc.key());

        // If we aren't responsible for this shard, ignore it
        if (!shardsApps.containsKey(shardNum)) {
          //          LOG.fine(
          //              "I got a client request but im ignoring it "
          //                  + m
          //                  + " with shard num "
          //                  + shardNum
          //                  + " my shards are "
          //                  + shardsApps);
          //      System.out.println(address() + "  responsible for " + shardNum + ",  for " +
          // shardsApps);
          return;
        }

        // part 3
        // if the key is locked don't edit it
        for (Set<String> keysSet : keysLocked.values()) {
          if (keysSet.contains(skc.key())) {
            LOG.fine("stopping " + skc + " bc someone locked it");
            return;
          }
        }

        AMOResult res = shardsApps.get(shardNum).execute(m);
        //        LOG.fine(address() + " is sending basic reply to " +m.address() + " with command "
        // + m.command() + "--");
        send(new ShardStoreReply(res), m.address());
      } else if (m.command() instanceof Transaction t) {

        // if we already done cut it early
        if (oldResults.containsKey(m)) {
          AMOResult amoResult = new AMOResult(oldResults.get(m), m.seqId());
          LOG.fine(
              "🏵️  sending repeat reply which is " + oldResults.get(m) + " for the command " + m);
          send(new ShardStoreReply(amoResult), m.address());
          return;
        }

        //        System.out.println("CCCCCCCCCC");
        Set<Integer> groupsInvolved = new TreeSet<>();

        for (String key : t.keySet()) {
          int shardNum = keyToShard(key);
          if (currentShardConfig != null) {
            // haaha entryset
            for (Map.Entry<Integer, Pair<Set<Address>, Set<Integer>>> entry :
                currentShardConfig.groupInfo().entrySet()) {
              if (entry.getValue().getRight().contains(shardNum)) {
                groupsInvolved.add(entry.getKey());
                break;
              }
            }
          }
        }

        if (groupsInvolved.isEmpty()) return;

        int max = -1;
        for (int id : groupsInvolved) {
          if (id > max) max = id;
        }
        if (groupId != max) return;

        if (!currentTrans.containsKey(m)) {
          TransactionStuff ts =
              new TransactionStuff(
                  true, groupsInvolved, configNum, new HashMap<>(), new HashMap<>(), m);
          currentTrans.put(m, ts);

          // create a timer to fire if preparesreplies or commitreplies are delayed
          ServerTransTimer timer = new ServerTransTimer(ts);
          // if this trans failed before and client retry, keep old attempt id + 1
          int currAttemptId = highestAttemptId.getOrDefault(m, 0);
          currAttemptId++;
          highestAttemptId.put(m, currAttemptId);
          timer.attemptId(currAttemptId);
          set(timer, ServerTransTimer.SERVER_TRANS_RETRY_MILLIS);

          TransPrepare tp = new TransPrepare(m, configNum, max, groupsInvolved, currAttemptId);
          for (int group : groupsInvolved) {
            broadcastToGroup(group, tp);
          }
        }

      } else {
        throw new IllegalStateException("Not a command i know " + m.command().getClass());
      }
    } else {
      // pass down to paxos subnode
      //      System.out.println("sending down to paxos");
      handleMessage(new PaxosRequest(new AMOCommand(address(), m, -1)), paxosAddress);
    }
  }

  private void processShardMove(ShardMove m, boolean replicated) {
    //    System.out.println("getting shard move for " + m.configNum() + " with config num " +
    // configNum + " is repliaced " + replicated);
    //    System.out.println("shard move has " + m.shardApps.keySet());
    // they are too advanced for us
    if (m.configNum() > configNum) return;
    // ack got lost somewhere so reply
    if (m.configNum() < configNum) {
      send(new ShardMoveReply(m.shardApps(), m.configNum()), m.sender());
      return;
    }

    // should come after reply to old configs because we should ack
    // even if we aren't currently reconfiging oh wait ummmm this might be 100% nmy bad
    // like something i just introduced::/
    if (!reconfiguringQuestionMark) return;

    // only reach this point if confignum = ours
    //    System.out.println("i got that shard move tho");
    // denied
    if (shardsThatINeed.isEmpty()) return;

    if (replicated) {
      // move that shard so true
      //      System.out.println("OMG LOOK AT THESE SHARD APPS" + m.shardApps.keySet() +
      // "AAAAAAAAAAAAAAAAAAAAAAAAAAAA");
      for (int sNail : m.shardApps().keySet()) {
        //        System.out.println("im gonna take this shard out of my waiting streak " + sNail);
        if (!shardsThatINeed.remove(sNail)) /* 🐌 */ {
          //          System.out.println("removing this shard " + sNail + " i am server " +
          // address());
          continue;
        }
        shardsApps.put(sNail, m.shardApps().get(sNail));
      }
      send(new ShardMoveReply(m.shardApps(), m.configNum()), m.sender());

      if (shardsThatINeed.isEmpty() && groupsThatIAmWaitingReply.isEmpty()) {
        //        LOG.fine("done reconfig " + address() + " now has shards " + shardsApps.keySet());

        reconfiguringQuestionMark = false;
        configNum++;
        currentShardConfig = nextShardConfig;
        nextShardConfig = null;
      }
    } else {
      // pass down to paxos subnode (seq id doesnt matter?)
      handleMessage(new PaxosRequest(new AMOCommand(address(), m, -1)), paxosAddress);
    }
  }

  private void processShardMoveAck(ShardMoveAck m, boolean replicated) {
    if (!reconfiguringQuestionMark) return;
    // they are too smart or stupid for us
    if (m.configNum() != configNum) return;

    // only reach this point if confignum = ours

    // denied
    if (groupsThatIAmWaitingReply.isEmpty()) return;

    if (replicated) {
      // remove that shard from ours
      for (int sNail : m.shardApps().keySet()) {
        shardsApps.remove(sNail /* 🐌 */);
      }

      Iterator<Integer> groupIt = groupsThatIAmWaitingReply.keySet().iterator();
      while (groupIt.hasNext()) {
        int group = groupIt.next();
        Pair<Set<Address>, /*🍐🧋*/ ShardMoveRequest> pear = groupsThatIAmWaitingReply.get(group);
        // If someone from this group has acked us, we are good to go
        if (pear.getLeft().contains(m.sender())) {
          groupIt.remove();
        }
      }

      //      System.out.println(address() + " still needs shards " + shardsThatINeed + " and ack
      // from " + groupsThatIAmWaitingReply);

      if (shardsThatINeed.isEmpty() && groupsThatIAmWaitingReply.isEmpty()) {
        //        LOG.fine("done reconfig " + address() + " now has shardnouwus " +
        // shardsApps.keySet());

        reconfiguringQuestionMark = false;
        configNum++;
        currentShardConfig = nextShardConfig;
        nextShardConfig = null;
      }
    } else {
      // pass down to paxos subnode (seq id doesnt matter?)
      handleMessage(new PaxosRequest(new AMOCommand(address(), m, -1)), paxosAddress);
    }
  }

  private void updateQuery() {
    // TODO only query if currentTrans is empty?
    if (!keysLocked.isEmpty()) return;
    if (!currentTrans.isEmpty()) return;
    int configToQuery = configNum + 1;
    PaxosRequest pr =
        new PaxosRequest(new AMOCommand(this.address(), new ShardMaster.Query(configToQuery), -1));
    this.broadcastToShardMasters(pr);
  }

  private void broadcastToGroup(int targetGroupId, Message m) {
    if (currentShardConfig == null) return;

    Pair<Set<Address>, Set<Integer>> groupData = currentShardConfig.groupInfo().get(targetGroupId);

    if (groupData != null && groupData.getLeft() != null) {
      for (Address serverAddress : groupData.getLeft()) {
        if (address().equals(serverAddress)) {
          handleMessage(m);
          continue;
        }
        send(m, serverAddress);
      }
    }
  }

  private void sendToGroupButNotMe(Message m, Address toSendTo) {
    if (toSendTo.equals(address())) {
      handleMessage(m);
    } else {
      send(m, toSendTo);
    }
  }

  @Data
  static final class ShardMove implements Command {
    private final Map<Integer, AMOApplication<Application>> shardApps;
    private final int configNum;
    private final Address sender;
  }

  @Data
  static final class ShardMoveAck implements Command {
    private final Map<Integer, AMOApplication<Application>> shardApps;
    private final int configNum;
    private final Address sender;
  }

  @Data
  static final class NewConfig implements Command {
    private final ShardConfig sc;
  }

  @Data
  public static class TransactionStuff {
    // im like 90% sure i don't need this but im scared
    private final boolean isICoord;
    // total number of shards needed
    private final Set<Integer> groupsInvolved;
    // config num when trans was created could be changed due to a change
    private final int transConfigNum;
    // group id to their response for both prepare/commmit phases
    private final Map<Integer, TransPrepareReply> prepareGroupsIWait;
    private final Map<Integer, TransCommitReply> commitGroupsIWait;
    private final AMOCommand clientCommand;
    // have to store bc we commit right away but wait to send until everyone
    private KVStoreResult finalRes;
    // get all the participating keys and values together to execute locally and then tell client
    // and tell the participating sss' for them new stuff
    private final Map<String, String> merged = new HashMap<>();
    // this feels like extra fields but like it's also not my problem
  }

  // everything here feels so wrong
  @Data
  static final class ServerTransPrepare implements Command {
    private final TransPrepare tp;
    private final Address sender;
  }

  @Data
  static final class ServerTransPrepareReply implements Command {
    private final TransPrepareReply tpr;
  }

  @Data
  static final class ServerTransCommit implements Command {
    private final TransCommit tc;
    private final Address sender;
  }

  @Data
  static final class ServerTransCommitReply implements Command {
    private final TransCommitReply tcr;
  }

  @Data
  static final class ServerTransAbort implements Command {
    private final TransAbort ta;
  }
}
