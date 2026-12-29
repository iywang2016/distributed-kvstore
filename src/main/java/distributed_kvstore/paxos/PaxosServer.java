package distributed_kvstore.paxos;

import static distributed_kvstore.paxos.PaxosLogSlotStatus.ACCEPTED;
import static distributed_kvstore.paxos.PaxosLogSlotStatus.CHOSEN;
import static distributed_kvstore.paxos.PaxosLogSlotStatus.CLEARED;
import static distributed_kvstore.paxos.PaxosLogSlotStatus.EMPTY;

import distributed_kvstore.atmostonce.AMOApplication;
import distributed_kvstore.atmostonce.AMOCommand;
import distributed_kvstore.atmostonce.AMOResult;
import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Application;
import distributed_kvstore.framework.Command;
import distributed_kvstore.framework.Node;
import distributed_kvstore.framework.Result;
import distributed_kvstore.ShardMaster.Query;
import java.io.Serializable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.ToString;
import lombok.extern.java.Log;

@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
@Log
public class PaxosServer extends Node {
  /** All servers in the Paxos group, including this one. */
  private final Address[] servers;

  private final AMOApplication<Application> application;
  private Ballot ballot;
  private int lastExecuted;
  private int lastNonEmpty;
  private int lastThingWeTrashed;
  private final Map<Address, Integer> eachServerHighestExecuted;
  private boolean isITheLeader;
  private boolean isThatOneLeaderGuyAlive;
  private Map<Integer, LogEntry> logEntries;
  private final Map<Integer, Set<Address>> logAddressesThatHaveAccepted;
  private final Set<Address> letsMeBeLeader;
  private Map<Integer, LogEntry> tempLog;

  private Address sendHereNoExecute;

  /* -----------------------------------------------------------------------------------------------
   *  Construction and Initialization
   * ---------------------------------------------------------------------------------------------*/
  public PaxosServer(Address address, Address[] servers, Application app) {
    super(address);
    this.servers = servers;
    this.application = new AMOApplication<>(app);
    this.ballot = new Ballot(this.address());
    this.logEntries = new TreeMap<>();
    this.logAddressesThatHaveAccepted = new HashMap<>();
    this.eachServerHighestExecuted = new HashMap<>();
    this.letsMeBeLeader = new HashSet<>();
  }

  public PaxosServer(Address address, Address[] servers, Address toSendTo) {
    super(address);
    this.servers = servers;
    this.ballot = new Ballot(this.address());
    this.logEntries = new TreeMap<>();
    this.logAddressesThatHaveAccepted = new HashMap<>();
    this.eachServerHighestExecuted = new HashMap<>();
    this.letsMeBeLeader = new HashSet<>();
    this.application = null;

    this.sendHereNoExecute = toSendTo;
  }

  @Override
  public void init() {
    set(new P2aTimer(), P2aTimer.P2A_RETRY_MILLIS);
    set(new HeartbeatCheckTimer(), HeartbeatCheckTimer.HEARTBEAT_CHECK_RETRY_MILLIS);
    for (Address server : servers) {
      eachServerHighestExecuted.put(server, 0);
    }
    // Try to get elected on startup: send out P1as
    runForElection();
  }

  /* -----------------------------------------------------------------------------------------------
   *  Interface Methods
   *
   *  Be sure to implement the following methods correctly. The test code uses them to check
   *  correctness more efficiently.
   * ---------------------------------------------------------------------------------------------*/

  /**
   * Return the status of a given slot in the server's local log.
   *
   * <p>If this server has garbage-collected this slot, it should return {@link
   * PaxosLogSlotStatus#CLEARED} even if it has previously accepted or chosen command for this slot.
   * If this server has both accepted and chosen a command for this slot, it should return {@link
   * PaxosLogSlotStatus#CHOSEN}.
   *
   * <p>Log slots are numbered starting with 1.
   *
   * @param logSlotNum the index of the log slot
   * @return the slot's status
   * @see PaxosLogSlotStatus
   */
  public PaxosLogSlotStatus status(int logSlotNum) {
    if (!this.logEntries.containsKey(logSlotNum)) {
      if (logSlotNum <= lastThingWeTrashed) return CLEARED;
      return EMPTY;
    }
    return this.logEntries.get(logSlotNum).status();
  }

  /**
   * Return the command associated with a given slot in the server's local log.
   *
   * <p>If the slot has status {@link PaxosLogSlotStatus#CLEARED} or {@link
   * PaxosLogSlotStatus#EMPTY}, this method should return {@code null}. Otherwise, return the
   * command this server has chosen or accepted, according to {@link PaxosServer#status}.
   *
   * <p>If clients wrapped commands in {@link distributed_kvstore.atmostonce.AMOCommand}, this method should
   * unwrap them before returning.
   *
   * <p>Log slots are numbered starting with 1.
   *
   * @param logSlotNum the index of the log slot
   * @return the slot's contents or {@code null}
   * @see PaxosLogSlotStatus
   */
  public Command command(int logSlotNum) {
    if (!this.logEntries.containsKey(logSlotNum)) {
      return null;
    }
    //    System.out.println("\nabout to call command on " + logSlotNum + " with log " + logEntries
    // + "\n");
    if (this.logEntries.get(logSlotNum).status().equals(EMPTY)
        || this.logEntries.get(logSlotNum).status().equals(CLEARED)
        || (this.logEntries.get(logSlotNum).status().equals(ACCEPTED)
            && this.logEntries.get(logSlotNum).command() == null)) {
      return null;
    }
    return this.logEntries.get(logSlotNum).command().command();
  }

  /**
   * Return the index of the first non-cleared slot in the server's local log. The first non-cleared
   * slot is the first slot which has not yet been garbage-collected. By default, the first
   * non-cleared slot is 1.
   *
   * <p>Log slots are numbered starting with 1.
   *
   * @return the index in the log
   * @see PaxosLogSlotStatus
   */
  public int firstNonCleared() {
    return lastThingWeTrashed + 1;
    //    if (logEntries.isEmpty()) return 1;
    //    return logEntries.keySet().iterator().next();
  }

  /**
   * Return the index of the last non-empty slot in the server's local log, according to the defined
   * states in {@link PaxosLogSlotStatus}. If there are no non-empty slots in the log, this method
   * should return 0.
   *
   * <p>Log slots are numbered starting with 1.
   *
   * @return the index in the log
   * @see PaxosLogSlotStatus
   */
  public int lastNonEmpty() {
    if (logEntries.isEmpty() && lastThingWeTrashed == 0) {
      return 0;
    }
    return lastNonEmpty;
  }

  /* -----------------------------------------------------------------------------------------------
   *  Message Handlers
   * ---------------------------------------------------------------------------------------------*/
  private void handlePaxosRequest(PaxosRequest m, Address sender) {
    if (!isITheLeader) {
      return;
    }

    // LAB 4 ADDITIONS
    if (application != null && m.command().command() instanceof Query) {
      // read execution to not mess with state
      Result res = application.executeReadOnly(m.command().command());
      //      System.out.println("THIS ONE");
      this.send(new PaxosReply(new AMOResult(res, m.command().seqId())), sender);
      return;
    }

    // optimize if already in our app, resend paxosreply to client
    if (application != null && application.alreadyExecuted(m.command())) {
      //      System.out.println("this second");
      send(new PaxosReply(application.execute(m.command())), sender);
      return;
    }

    // if already in our log with exact command and stuff ignore to keep our logs clear
    //    for (int slotNum : logEntries.keySet()) {
    //      System.out.println("ignoring" + m);
    //      System.out.println(logEntries);
    //      if (Objects.equals(logEntries.get(slotNum).command(), m.command())) return;
    //    }
    lastNonEmpty++;
    // Put request in our log
    LogEntry le = new LogEntry(m.command(), ACCEPTED, this.ballot);
    P2a p2a = new P2a(this.ballot, lastNonEmpty, le);
    logEntries.put(lastNonEmpty, le);
    sendP2aToAll(p2a);
  }

  private void handleP2a(P2a m, Address sender) {
    // If the received P2a's ballot is lower than what
    // we've agreed not to accept, ignore it
    if (m.senderBallot().compareTo(ballot) < 0) return;
    // If the ballot is greater than ours,
    // step down
    if (m.senderBallot().compareTo(ballot) > 0) {
      stepDown(m.senderBallot());
    }

    // If we get a P2a for something we trashed
    // ignore it
    if (m.slotNum() <= lastThingWeTrashed) return;

    // If this slot isn't already CHOSEN, accept it
    if (!logEntries.containsKey(m.slotNum()) || logEntries.get(m.slotNum()).status() != CHOSEN) {
      LogEntry le = new LogEntry(m.le().command(), ACCEPTED, m.le().ballot());
      logEntries.put(m.slotNum(), le);
      // Update our last filled slot if applicable
      this.lastNonEmpty = Math.max(this.lastNonEmpty, m.slotNum());
    }

    // If this slot is now ACCEPTED, respond with P2b to leader
    if (logEntries.get(m.slotNum()).status() == ACCEPTED) {
      send(new P2b(m.le().ballot(), m.slotNum(), m.le()), sender);
    }
  }

  private void handleP2b(P2b m, Address sender) {
    // If we're not the leader anymore, ignore
    if (!isITheLeader) return;
    // If this slot does not exist (e.g., already
    // garbage collected), ignore
    if (!logEntries.containsKey(m.acceptedSlotNum())) return;
    // If this slot has already been chosen, ignore
    if (logEntries.get(m.acceptedSlotNum()).status().equals(CHOSEN)) return;
    // If P2b's ballot doesn't match log entry's, ignore
    if (!m.le().ballot().equals(logEntries.get(m.acceptedSlotNum()).ballot())) return;
    // If P2b command doesn't match what we have accepted
    // in this slot (i.e., P2b is outdated), ignore
    if (!Objects.equals(m.le().command(), logEntries.get(m.acceptedSlotNum()).command())) return;
    // If we get a P2b for something we trashed already
    // ignore it
    if (m.acceptedSlotNum() <= lastThingWeTrashed) return;

    //    LOG.fine(address() + " is getting a p2b from " + sender);

    logAddressesThatHaveAccepted.putIfAbsent(m.acceptedSlotNum(), new HashSet<>());
    // Add this P2b responder to the set of accepted servers
    logAddressesThatHaveAccepted.get(m.acceptedSlotNum()).add(sender);
    // If a majority of servers have accepted, then we can mark
    // this slot as CHOSEN
    if (logAddressesThatHaveAccepted.get(m.acceptedSlotNum()).size() > (servers.length / 2)) {
      // Mark this slot as chosen
      LogEntry le = new LogEntry(m.le().command(), CHOSEN, m.le().ballot());
      logEntries.put(m.acceptedSlotNum(), le);

      // execute as much as possible
      executeAllPossible();
    }
  }

  private void handleHeartbeat(Heartbeat m, Address sender) {
    // If the ballot number is lower than ours, it must be
    // outdated; ignore it
    if (m.leaderBallot().compareTo(ballot) < 0) return;
    // If the ballot number is higher than ours, OR
    // If the ballot number is equal to ours but the address
    // is different:
    // Step down for the server who sent out the heartbeat
    if (m.leaderBallot().compareTo(ballot) > 0) {
      stepDown(m.leaderBallot());
    }
    isThatOneLeaderGuyAlive = true;
    if (!isITheLeader) {
      // Merge CHOSEN entries and no-ops into ours
      Map<Integer, LogEntry> leaderLog = m.leaderLog();
      for (int logSlotNum : leaderLog.keySet()) {
        // If we've already garbage collected this
        // then don't put it back
        if (logSlotNum <= lastThingWeTrashed) continue;
        if (logEntries.containsKey(logSlotNum)
            && logEntries.get(logSlotNum).status().equals(CHOSEN)) continue;
        LogEntry curr = leaderLog.get(logSlotNum);

        if (curr.status().equals(CHOSEN)) {
          logEntries.put(logSlotNum, new LogEntry(curr.command(), curr.status(), curr.ballot()));
        }
      }
    }

    for (int logSlutNum : logEntries.keySet()) {
      if (logEntries.get(logSlutNum).status() != EMPTY) {
        lastNonEmpty = logSlutNum;
      }
    }

    // Execute as many slots as possible, since new slots
    // may have been CHOSEN
    executeAllPossible();
    // Garbage collect all the slots the leader tells us to
    garbageCollect(m.slotAllExecuted());

    // Send HeartbeatReply to leader
    HeartbeatReply hr = new HeartbeatReply(this.lastExecuted);
    if (sender.equals(address())) {
      handleHeartbeatReply(hr, address());
      return;
    }
    send(hr, sender);
  }

  private void handleHeartbeatReply(HeartbeatReply m, Address sender) {
    if (!isITheLeader) return;
    if (!eachServerHighestExecuted.containsKey(sender)) {
      throw new IllegalStateException("No information about " + sender + "'s executed slot");
    }
    // Update lowest executed slots for each server
    // If server has already told us about a highest-executed slot,
    // only update if the slot number is higher this time
    if (eachServerHighestExecuted.get(sender) < m.lastExecuted()) {
      eachServerHighestExecuted.put(sender, m.lastExecuted());
    }
    int garbageable = findGarbageable();
    garbageCollect(garbageable);
  }

  private void handleP1a(P1a m, Address sender) {
    //    System.out.println("Server " + address() + " getting p1a from " + sender);
    // If ballot is lower than ours, ignore
    if (m.senderBallot().compareTo(ballot) < 0) return;
    // If ballot was higher than ours, step down
    if (m.senderBallot().compareTo(ballot) > 0) {
      stepDown(m.senderBallot());
    }
    isThatOneLeaderGuyAlive = true;

    // If the sender was ourselves, just call
    // our own handler\
    P1b p1b = new P1b(logEntries, ballot);
    if (sender.equals(address())) {
      handleP1b(p1b, sender);
      return;
    }
    send(p1b, sender);
  }

  private void handleP1b(P1b m, Address sender) {
    // If already the leader, ignore the p1b
    if (isITheLeader) return;
    // check if ballot matches me
    if (!m.receiverBallot().equals(this.ballot)) return;

    // update servers that have responded
    this.letsMeBeLeader.add(sender);

    Map<Integer, LogEntry> receivedLog = m.senderLog();
    // merge received log into temp
    if (tempLog == null) tempLog = new TreeMap<>();
    //    int firstNonCleared = firstNonCleared();
    // starting from our last executed to Math.max(receievedLog, our temp log highest)
    // find max of both

    //    int recMax = 0;
    //    for (Integer slotNum : receivedLog.keySet()) {
    //      recMax = slotNum;
    //    }
    //
    //    int tempMax = 0;
    //    for (Integer slotNum : tempLog.keySet()) {
    //      tempMax = slotNum;
    //    }

    for (int slotNum : receivedLog.keySet()) {
      if (slotNum <= lastThingWeTrashed) continue;

      // If we don't have this slot yet, just take whatever they sent
      if (!tempLog.containsKey(slotNum)) {
        tempLog.put(slotNum, receivedLog.get(slotNum));
        continue;
      }

      LogEntry myEntry = tempLog.get(slotNum);
      LogEntry otherEntry = receivedLog.get(slotNum);

      if (myEntry.status() == CHOSEN) {
        // We already know this is CHOSEN, keep ours
        continue;
      } else if (otherEntry.status() == CHOSEN) {
        // They know it's CHOSEN, take theirs
        tempLog.put(slotNum, otherEntry);
      } else if (myEntry.status() == ACCEPTED && otherEntry.status() == ACCEPTED) {
        // Both accepted, keep the one with the higher ballot
        if (myEntry.ballot().compareTo(otherEntry.ballot()) < 0) {
          tempLog.put(slotNum, otherEntry);
        }
      } else if (myEntry.status() == EMPTY && otherEntry.status() == ACCEPTED) {
        // We are empty, they have an ACCEPTED value, take theirs
        tempLog.put(slotNum, otherEntry);
      }
      // If otherEntry is EMPTY, do nothing (we keep our ACCEPTED or EMPTY status)
    }

    // Check if we have majority to become leader
    if (this.letsMeBeLeader.size() > (this.servers.length / 2)) {
      // Merge temp log into main and null
      // the temp log
      this.logEntries = this.tempLog;
      this.tempLog = null;

      for (int slotNum : this.logEntries.keySet()) {
        LogEntry entry = this.logEntries.get(slotNum);
        if (entry.status() == ACCEPTED) {
          this.logEntries.put(slotNum, new LogEntry(entry.command(), ACCEPTED, this.ballot));
        }
      }

      // Check if we can no-op any slots
      if (!this.logEntries.isEmpty()) {
        // Update the last non-empty slot
        for (int logSlot : this.logEntries.keySet()) {
          //          System.out.println("loopy 1");
          if (this.logEntries.get(logSlot).status() != EMPTY) {
            lastNonEmpty = logSlot;
          }
        }
        int firstLogSlot = 1;
        if (!logEntries.isEmpty()) {
          firstLogSlot = logEntries.keySet().iterator().next();
        }
        for (int i = firstLogSlot; i <= lastNonEmpty; i++) {
          //          System.out.println("loopy 2");
          // If we have a gap between log slot nums,
          // set that gap to no-op
          if (!logEntries.containsKey(i)) {
            logEntries.put(i, new LogEntry(null, ACCEPTED, ballot));
          }
          // Set any ballots that aren't ours to ours
          if (!logEntries.get(i).ballot().equals(ballot)
              && !logEntries.get(i).status().equals(CHOSEN)) {
            logEntries.put(
                i, new LogEntry(logEntries.get(i).command(), logEntries.get(i).status(), ballot));
          }
        }
      }
      // Set ourselves as leader
      isITheLeader = true;
      logAddressesThatHaveAccepted.clear();

      // send initial round of heartbeats
      // set heartbeat timer
      // haha can do both of these with onHeartbeatTimer call
      onHeartbeatTimer(new HeartbeatTimer());
    }
  }

  /* -----------------------------------------------------------------------------------------------
   *  Timer Handlers
   * ---------------------------------------------------------------------------------------------*/
  private void onP2aTimer(P2aTimer t) {
    // If we're not the leader we shouldn't
    // be sending out P2as
    if (!isITheLeader) {
      set(t, P2aTimer.P2A_RETRY_MILLIS);
      return;
    }
    for (int logSlotNum : logEntries.keySet()) {
      //      System.out.println("loopy 3");
      LogEntry entry = logEntries.get(logSlotNum);
      if (entry.status().equals(ACCEPTED)) {
        P2a p2a = new P2a(this.ballot, logSlotNum, entry);
        // Resend P2a for every accepted-but-not-chosen command
        sendP2aToAll(p2a);
      }
    }
    set(t, P2aTimer.P2A_RETRY_MILLIS);
  }

  private void onHeartbeatTimer(HeartbeatTimer t) {
    // If we're not the leader we shouldn't be
    // sending out heartbeats; drop timer
    // so we can reset when we become leader
    if (!isITheLeader) return;
    int slotAllExecuted = findGarbageable();
    Heartbeat heartbeat = new Heartbeat(this.ballot, this.logEntries, slotAllExecuted);
    for (Address server : servers) {
      //      System.out.println("loopy 4");
      if (server.equals(this.address())) {
        handleHeartbeat(heartbeat, this.address());
        continue;
      }
      send(heartbeat, server);
    }
    set(t, HeartbeatTimer.HEARTBEAT_RETRY_MILLIS);
  }

  private void onHeartbeatCheckTimer(HeartbeatCheckTimer t) {
    // If we are the leader, ignore and reset
    if (isITheLeader) {
      set(t, HeartbeatCheckTimer.HEARTBEAT_CHECK_RETRY_MILLIS);
      return;
    }
    // If leader is still alive, set that state to false and reset
    // timer
    if (isThatOneLeaderGuyAlive) {
      isThatOneLeaderGuyAlive = false;
    } else {
      runForElection();
    }
    set(t, HeartbeatCheckTimer.HEARTBEAT_CHECK_RETRY_MILLIS);
  }

  /* -----------------------------------------------------------------------------------------------
   *  Utils
   * ---------------------------------------------------------------------------------------------*/
  private void sendP2aToAll(P2a p2a) {
    // Instead of calling P2a handler
    // and sending P2b, just call P2b
    // handler
    handleP2b(new P2b(p2a.le().ballot(), p2a.slotNum(), p2a.le()), address());
    for (Address server : servers) {
      //      System.out.println("loopy 5");
      // Don't send to ourselves
      if (server.equals(this.address())) {
        continue; // bu
      }
      send(p2a, server);
    }
  }

  private void executeAllPossible() {
    for (int i = lastExecuted + 1; i <= lastNonEmpty; i++) {
      // If there is no slot at this number, we don't
      // know if something should be accepted here,
      // so give up
      if (!logEntries.containsKey(i)) {
        return;
      }
      // No-op: keep looking to execute
      if (logEntries.get(i).status().equals(EMPTY)) {
        return;
      }
      if (!logEntries.get(i).status().equals(CHOSEN)) return;
      if (logEntries.get(i).command() == null) {
        lastExecuted = i;
        continue;
      }

      if (application != null) {
        AMOResult res = application.execute(logEntries.get(i).command());
        lastExecuted = i;
        Address client = logEntries.get(i).command().address();
        // if we the leader, let client know we gucci
        if (isITheLeader) {
          send(new PaxosReply(res), client);
        }
      } else {
        PaxosDecision pd = new PaxosDecision(logEntries.get(i).command().command());
        lastExecuted = i;
        handleMessage(pd, sendHereNoExecute);
      }
    }
  }

  private void garbageCollect(int lastSlot) {
    // Garbage collect if possible
    if (lastSlot <= 0) return;
    Iterator<Integer> logSlotIterator = logEntries.keySet().iterator();
    while (logSlotIterator.hasNext()) {
      int logSlotNum = logSlotIterator.next();
      if (logSlotNum <= lastSlot) {
        logSlotIterator.remove();
        lastThingWeTrashed = Math.max(lastThingWeTrashed, logSlotNum);
      } else {
        break;
      }
    }
  }

  private void runForElection() {
    // Clear the set of servers that have accepted
    // us as leader
    this.letsMeBeLeader.clear();
    ballot = new Ballot(ballot.ballotNum() + 1, address());
    P1a p1a = new P1a(this.ballot);
    for (Address server : servers) {
      // Call our handler directly
      if (server.equals(this.address())) {
        handleP1a(p1a, this.address());
      } else {
        send(p1a, server);
      }
    }
  }

  private void stepDown(Ballot newBallot) {
    isITheLeader = false;
    ballot = new Ballot(newBallot);
    this.logAddressesThatHaveAccepted.clear();
    this.letsMeBeLeader.clear();
    this.tempLog = null;
    this.isThatOneLeaderGuyAlive = true;
  }

  private int findGarbageable() {
    int garbageable = Integer.MAX_VALUE;
    // Iterate through last executed slots and find where we can garbage collect
    for (Address server : servers) {
      if (!eachServerHighestExecuted.containsKey(server)) {
        throw new IllegalStateException("No information about " + server + "'s executed slot");
      }
      int highestExecuted = eachServerHighestExecuted.get(server);
      if (highestExecuted < garbageable) garbageable = highestExecuted;
    }
    return garbageable;
  }

  @Data
  @EqualsAndHashCode
  public static class Ballot implements Serializable, Comparable<Ballot> {
    private final int ballotNum;
    private final Address address;

    public Ballot(Address addr) {
      this(0, addr);
    }

    public Ballot(int ballotNum, Address address) {
      this.ballotNum = ballotNum;
      this.address = address;
    }

    public Ballot(Ballot other) {
      this(other.ballotNum, other.address);
    }

    public int compareTo(Ballot other) {
      if (this.ballotNum == other.ballotNum) {
        return this.address.compareTo(other.address);
      }
      return this.ballotNum - other.ballotNum;
    }
  }

  @Data
  @EqualsAndHashCode
  public static class LogEntry implements Serializable {
    private final AMOCommand command;
    private final PaxosLogSlotStatus status;
    private final Ballot ballot;
  }
}
