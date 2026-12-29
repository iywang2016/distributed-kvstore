package distributed_kvstore.web;

import distributed_kvstore.ShardMaster;
import distributed_kvstore.ShardStoreClient;
import distributed_kvstore.ShardStoreServer;
import distributed_kvstore.atmostonce.AMOCommand;
import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Node;
import distributed_kvstore.framework.Result;
import distributed_kvstore.kvstore.KVStore.Get;
import distributed_kvstore.kvstore.KVStore.GetResult;
import distributed_kvstore.kvstore.KVStore.Put;
import distributed_kvstore.paxos.PaxosReply;
import distributed_kvstore.paxos.PaxosRequest;
import distributed_kvstore.paxos.PaxosServer;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@Service
public class SimulationService {
  private final ExecutorService runner = Executors.newCachedThreadPool();
  private final Map<String, MutableResult> results = new ConcurrentHashMap<>();
  private final Map<String, NetworkEventStream> eventStreams = new ConcurrentHashMap<>();

  public SimulationResult start(SimulationRequest request) {
    SimulationConfig config = toConfig(request);
    validate(config);
    String id = UUID.randomUUID().toString();
    MutableResult state =
        new MutableResult(
            id,
            "RUNNING",
            config.partitionMode(),
            config.concurrentClients() * config.requestsPerClient(),
            0,
            Map.of(),
            null);
    results.put(id, state);
    eventStreams.put(id, new NetworkEventStream());
    runner.execute(() -> run(config, state));
    return snapshot(state);
  }

  public SimulationResult get(String id) {
    MutableResult state = results.get(id);
    return state == null ? null : snapshot(state);
  }

  public void closeNetworkEvents(String id) {
    NetworkEventStream stream = eventStreams.remove(id);
    if (stream != null) {
      stream.close();
    }
  }

  public SseEmitter subscribeToNetworkEvents(String id) {
    NetworkEventStream stream = eventStreams.get(id);
    if (stream == null) {
      throw new IllegalArgumentException("Unknown simulation");
    }
    return stream.subscribe();
  }

  private void run(SimulationConfig config, MutableResult state) {
    List<Address> rootAddresses = buildRootAddresses(config);
    NetworkEventStream eventStream = eventStreams.get(state.id);
    try (SimulationNetwork network =
        new SimulationNetwork(config, rootAddresses, eventStream)) {
      Address[] masterAddresses = createMasterAddresses(config);
      List<PaxosServer> masters = new ArrayList<>();
      for (Address masterAddress : masterAddresses) {
        PaxosServer master =
            new PaxosServer(
                masterAddress,
                masterAddresses,
                new ShardMaster(config.shards()));
        network.register(master);
        master.init();
        network.refresh(master);
        masters.add(master);
      }

      JoinCoordinator coordinator =
          new JoinCoordinator(new SimulationAddress("simulation-coordinator"));
      network.register(coordinator);
      network.refresh(coordinator);

      List<List<Address>> replicaGroups = createReplicaGroups(config);
      for (int groupId = 0; groupId < replicaGroups.size(); groupId++) {
        coordinator.join(
            network,
            masterAddresses,
            new ShardMaster.Join(groupId, Set.copyOf(replicaGroups.get(groupId))));
      }

      List<ShardStoreServer> servers = new ArrayList<>();
      for (int groupId = 0; groupId < replicaGroups.size(); groupId++) {
        Address[] group = replicaGroups.get(groupId).toArray(Address[]::new);
        for (Address serverAddress : group) {
          ShardStoreServer server =
              new ShardStoreServer(
                  serverAddress, masterAddresses, config.shards(), group, groupId);
          network.register(server);
          server.init();
          network.refresh(server);
          servers.add(server);
        }
      }

      AtomicInteger completed = new AtomicInteger();
      ExecutorService clientExecutor = Executors.newFixedThreadPool(config.concurrentClients());
      List<Future<?>> clientFutures = new ArrayList<>();
      List<ShardStoreClient> clients = new ArrayList<>();
      for (int clientId = 0; clientId < config.concurrentClients(); clientId++) {
        Address clientAddress = new SimulationAddress("client-" + clientId);
        ShardStoreClient client =
            new ShardStoreClient(clientAddress, masterAddresses, config.shards());
        network.register(client);
        client.init();
        network.refresh(client);
        clients.add(client);

        clientFutures.add(
            clientExecutor.submit(
                () -> {
                  for (int requestNumber = 1;
                      requestNumber <= config.requestsPerClient();
                      requestNumber++) {
                    client.sendCommand(
                        new Put(String.valueOf(requestNumber), clientAddress.toString()));
                    try {
                      client.getResult();
                    } catch (InterruptedException exception) {
                      Thread.currentThread().interrupt();
                      throw new IllegalStateException("Client simulation interrupted", exception);
                    }
                    completed.incrementAndGet();
                    state.completedRequests = completed.get();
                  }
                }));
      }

      try {
        for (Future<?> future : clientFutures) {
          future.get(120, TimeUnit.SECONDS);
        }
      } finally {
        clientExecutor.shutdownNow();
      }

      ShardStoreClient observer =
          new ShardStoreClient(
              new SimulationAddress("simulation-observer"),
              masterAddresses,
              config.shards());
      network.register(observer);
      observer.init();
      network.refresh(observer);

      Map<String, String> values = new LinkedHashMap<>();
      for (int key = 1; key <= config.requestsPerClient(); key++) {
        observer.sendCommand(new Get(String.valueOf(key)));
        Result result = observer.getResult();
        if (result instanceof GetResult getResult) {
          values.put(String.valueOf(key), getResult.value());
        } else {
          values.put(String.valueOf(key), "NOT_FOUND");
        }
      }

      state.status = "COMPLETE";
      state.values = Map.copyOf(values);
      state.error = null;
    } catch (Exception exception) {
      state.status = "FAILED";
      state.error = exception.getMessage();
    } finally {
      closeNetworkEvents(state.id);
    }
  }

  private Address[] createMasterAddresses(SimulationConfig config) {
    Address[] addresses = new Address[config.aliveShardMasters()];
    for (int i = 0; i < addresses.length; i++) {
      addresses[i] =
          Address.subAddress(new SimulationAddress("master-" + i), "paxos");
    }
    return addresses;
  }

  private List<List<Address>> createReplicaGroups(SimulationConfig config) {
    List<List<Address>> groups = new ArrayList<>();
    for (int groupId = 0; groupId < config.replicaGroups(); groupId++) {
      List<Address> group = new ArrayList<>();
      for (int serverId = 0; serverId < config.aliveServersPerGroup(); serverId++) {
        group.add(
            new SimulationAddress(
                "group-" + groupId + "-server-" + serverId));
      }
      groups.add(group);
    }
    return groups;
  }

  private List<Address> buildRootAddresses(SimulationConfig config) {
    List<Address> addresses = new ArrayList<>();
    for (int i = 0; i < config.aliveShardMasters(); i++) {
      addresses.add(new SimulationAddress("master-" + i));
    }
    for (int group = 0; group < config.replicaGroups(); group++) {
      for (int server = 0; server < config.aliveServersPerGroup(); server++) {
        addresses.add(new SimulationAddress("group-" + group + "-server-" + server));
      }
    }
    return addresses;
  }

  private SimulationConfig toConfig(SimulationRequest request) {
    PartitionMode partitionMode =
        request.partitionOption() == null ? PartitionMode.NONE : request.partitionOption();
    return new SimulationConfig(
        request.replicaGroups(),
        request.serversPerGroup(),
        request.aliveServersPerGroup(),
        request.shardMasters(),
        request.aliveShardMasters(),
        request.shards(),
        request.concurrentClients(),
        request.requestsPerClient(),
        request.messageDropPercent(),
        request.messageDuplicationPercent(),
        request.averageMessageDelayMillis(),
        partitionMode);
  }

  private void validate(SimulationConfig config) {
    if (config.replicaGroups() < 1
        || config.serversPerGroup() < 1
        || config.aliveServersPerGroup() < 1
        || config.aliveServersPerGroup() > config.serversPerGroup()
        || config.shardMasters() < 1
        || config.aliveShardMasters() < 1
        || config.aliveShardMasters() > config.shardMasters()
        || config.shards() < 1
        || config.concurrentClients() < 1
        || config.requestsPerClient() < 1) {
      throw new IllegalArgumentException("Counts must be positive");
    }
    if (config.aliveServersPerGroup() <= config.serversPerGroup() / 2) {
      throw new IllegalArgumentException("Too few servers are alive for a replica-group majority");
    }
    if (config.aliveShardMasters() <= config.shardMasters() / 2) {
      throw new IllegalArgumentException("Too few shard masters are alive for a Paxos majority");
    }
    if (config.messageDropPercent() < 0
        || config.messageDropPercent() > 100
        || config.messageDuplicationPercent() < 0
        || config.messageDuplicationPercent() > 100
        || config.averageMessageDelayMillis() < 0) {
      throw new IllegalArgumentException("Network rates and delay are out of range");
    }
    if (config.partitionMode() != PartitionMode.NONE
        && (config.aliveServersPerGroup() < 3
            || (config.partitionMode() == PartitionMode.ISOLATE_MASTER_MINORITY
                && config.aliveShardMasters() < 3)
            || (config.partitionMode() == PartitionMode.ISOLATE_MULTIPLE_MINORITIES
                && (config.aliveServersPerGroup() < 3
                    || config.aliveShardMasters() < 3)))) {
      throw new IllegalArgumentException(
          "Partition modes require at least three live replicas or masters");
    }

    if (config.partitionMode() == PartitionMode.ISOLATE_REPLICA_MINORITY
        || config.partitionMode() == PartitionMode.ISOLATE_MULTIPLE_MINORITIES) {
      int isolatedServers = minoritySize(config.aliveServersPerGroup());
      int communicatingServers = config.aliveServersPerGroup() - isolatedServers;
      if (communicatingServers <= config.serversPerGroup() / 2) {
        throw new IllegalArgumentException(
        "Partition leaves no replica-group majority able to communicate");
      }
    }

    if (config.partitionMode() == PartitionMode.ISOLATE_MASTER_MINORITY
        || config.partitionMode() == PartitionMode.ISOLATE_MULTIPLE_MINORITIES) {
      int isolatedMasters = minoritySize(config.aliveShardMasters());
      int communicatingMasters = config.aliveShardMasters() - isolatedMasters;
      if (communicatingMasters <= config.shardMasters() / 2) {
        throw new IllegalArgumentException(
        "Partition leaves no shard-master majority able to communicate");
      }
    }
  }

  private int minoritySize(int aliveCount) {
    return (aliveCount - 1) / 2;
  }

  private SimulationResult snapshot(MutableResult state) {
    return new SimulationResult(
        state.id,
        state.status,
        state.partitionOption,
        state.completedRequests,
        state.expectedRequests,
        state.values,
        state.error);
  }

  @PreDestroy
  void shutdown() {
    runner.shutdownNow();
  }

  private static final class MutableResult {
    private final String id;
    private volatile String status;
    private final PartitionMode partitionOption;
    private final int expectedRequests;
    private volatile int completedRequests;
    private volatile Map<String, String> values;
    private volatile String error;

    private MutableResult(
        String id,
        String status,
        PartitionMode partitionOption,
        int expectedRequests,
        int completedRequests,
        Map<String, String> values,
        String error) {
      this.id = id;
      this.status = status;
      this.partitionOption = partitionOption;
      this.expectedRequests = expectedRequests;
      this.completedRequests = completedRequests;
      this.values = values;
      this.error = error;
    }
  }

  private static final class JoinCoordinator extends Node {
    private final AtomicInteger sequence = new AtomicInteger();
    private final Map<Integer, CompletableFuture<Boolean>> replies =
        new ConcurrentHashMap<>();

    private JoinCoordinator(Address address) {
      super(address);
    }

    @Override
    public void init() {}

    private void join(
        SimulationNetwork network, Address[] masters, ShardMaster.Join join) {
      for (int attempt = 0; attempt < 20; attempt++) {
        int seq = sequence.incrementAndGet();
        CompletableFuture<Boolean> reply = new CompletableFuture<>();
        replies.put(seq, reply);
        PaxosRequest request =
            new PaxosRequest(new AMOCommand(address(), join, seq));
        for (Address master : masters) {
          network.send(request, master, address());
        }
        try {
          if (reply.get(750, TimeUnit.MILLISECONDS)) {
            replies.remove(seq);
            return;
          }
        } catch (Exception ignored) {
          replies.remove(seq);
        }
      }
      throw new IllegalStateException("Shard master did not accept replica-group join");
    }

    public void handlePaxosReply(PaxosReply reply, Address sender) {
      int seq = reply.result().seqId();
      CompletableFuture<Boolean> future = replies.get(seq);
      if (future != null) {
        Result result = reply.result().result();
        future.complete(
            result instanceof ShardMaster.Ok
                || result instanceof ShardMaster.Error);
      }
    }
  }
}