package distributed_kvstore.web;

import distributed_kvstore.framework.Address;
import distributed_kvstore.framework.Message;
import distributed_kvstore.framework.Node;
import distributed_kvstore.framework.Timer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

final class SimulationNetwork implements AutoCloseable {
  private final ScheduledExecutorService executor =
      Executors.newScheduledThreadPool(Math.max(4, Runtime.getRuntime().availableProcessors()));
  private final Random random = new Random();
  private final Map<Address, Node> nodes = new HashMap<>();
  private final Map<Address, Integer> components = new HashMap<>();
  private final SimulationConfig config;
  private final NetworkEventStream eventStream;

  SimulationNetwork(
      SimulationConfig config,
      List<Address> rootAddresses,
      NetworkEventStream eventStream) {
    this.config = config;
    this.eventStream = eventStream;
    configurePartition(rootAddresses);
  }

  void register(Node node) {
    node.configAll(
        this::deliver,
        (batch) -> {
          for (Address target : batch.getMiddle()) {
            deliver(Triple.of(batch.getLeft(), target, batch.getRight()));
          }
        },
        this::scheduleTimer,
        throwable -> {
          throw new IllegalStateException("Distributed system callback failed", throwable);
        },
        false);
    refresh(node);
  }

  void refresh(Node node) {
    node.forEachNode(current -> nodes.put(current.address(), current));
  }

  void send(Message message, Address target, Address sender) {
    deliver(Triple.of(sender, target, message));
  }

  private void deliver(Triple<Address, Address, Message> triple) {
    deliver(triple.getLeft(), triple.getMiddle(), triple.getRight());
  }

  private void deliver(Address sender, Address target, Message message) {
    emit("SEND", sender, target, message);
    if (random.nextDouble() * 100 < config.messageDropPercent()) {
      emit("DROP", sender, target, message);
      return;
    }
    if (partitionBlocks(sender, target)) {
      emit("PARTITION", sender, target, message);
      return;
    }

    scheduleDelivery(sender, target, message);
    if (random.nextDouble() * 100 < config.messageDuplicationPercent()) {
      emit("DUPLICATE", sender, target, message);
      scheduleDelivery(sender, target, message);
    }
  }

  private void scheduleDelivery(Address sender, Address target, Message message) {
    int delay = config.averageMessageDelayMillis();
    if (delay > 0) {
      delay = Math.max(0, (int) (delay * (0.5 + random.nextDouble())));
    }
    emit("SCHEDULE", sender, target, message);
    executor.schedule(
        () -> {
          Node targetNode = nodes.get(target);
          if (targetNode != null) {
            emit("DELIVER", sender, target, message);
            targetNode.handleMessage(message, target, sender);
          }
        },
        delay,
        TimeUnit.MILLISECONDS);
  }

  private void emit(String phase, Address sender, Address target, Message message) {
    String details = message.toString();
    if (details.length() > 500) {
      details = details.substring(0, 500) + "...";
    }
    eventStream.emit(
        phase,
        String.valueOf(sender),
        String.valueOf(target),
        message.getClass().getSimpleName(),
        details);
  }

  private void scheduleTimer(
      Triple<Address, Timer, Pair<Integer, Integer>> triple) {
    int minimum = triple.getRight().getLeft();
    int maximum = triple.getRight().getRight();
    int delay =
        minimum == maximum
            ? minimum
            : minimum + random.nextInt(Math.max(1, maximum - minimum + 1));
    executor.schedule(
        () -> {
          Node source = nodes.get(triple.getLeft());
          if (source != null) {
            source.onTimer(triple.getMiddle(), triple.getLeft());
          }
        },
        delay,
        TimeUnit.MILLISECONDS);
  }

  private boolean partitionBlocks(Address sender, Address target) {
    Integer senderComponent = components.get(sender.rootAddress());
    Integer targetComponent = components.get(target.rootAddress());
    return senderComponent != null
        && targetComponent != null
        && !senderComponent.equals(targetComponent);
  }

  private void configurePartition(List<Address> rootAddresses) {
    for (Address address : rootAddresses) {
      components.put(address, 0);
    }

    if (config.partitionMode() == PartitionMode.NONE) {
      return;
    }

    List<Address> replicaRoots =
        rootAddresses.stream()
            .filter(address -> address.toString().startsWith("group-"))
            .toList();
    List<Address> masterRoots =
        rootAddresses.stream()
            .filter(address -> address.toString().startsWith("master-"))
            .toList();

    if (config.partitionMode() == PartitionMode.ISOLATE_ONE_REPLICA
        || config.partitionMode() == PartitionMode.ISOLATE_REPLICA_MINORITY
        || config.partitionMode() == PartitionMode.ISOLATE_MULTIPLE_MINORITIES) {
      int count =
          config.partitionMode() == PartitionMode.ISOLATE_ONE_REPLICA
              ? 1
              : minoritySize(config.aliveServersPerGroup());
      isolateMinorities(replicaRoots, count);
    }

    if (config.partitionMode() == PartitionMode.ISOLATE_MASTER_MINORITY
        || config.partitionMode() == PartitionMode.ISOLATE_MULTIPLE_MINORITIES) {
      isolateMinorities(masterRoots, minoritySize(config.aliveShardMasters()));
    }
  }

  private void isolateMinorities(List<Address> roots, int count) {
    Map<String, List<Address>> groups = new HashMap<>();
    for (Address root : roots) {
      String id = root.toString();
      String group;
      if (id.contains("master-")) {
        group = "shard-masters";
      } else {
        int serverSeparator = id.indexOf("-server-", "group-".length());
        if (serverSeparator < 0) {
          throw new IllegalArgumentException("Invalid replica address: " + id);
        }
        group = id.substring(0, serverSeparator);
      }
      groups.computeIfAbsent(group, ignored -> new ArrayList<>()).add(root);
    }
    for (List<Address> group : groups.values()) {
      for (int i = 0; i < Math.min(count, group.size() - 1); i++) {
        components.put(group.get(i), 1);
      }
    }
  }

  private int minoritySize(int aliveCount) {
    return (aliveCount - 1) / 2;
  }

  @Override
  public void close() {
    executor.shutdownNow();
  }
}
