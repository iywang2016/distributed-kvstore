package distributed_kvstore.web;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

final class NetworkEventStream {
  private static final int HISTORY_LIMIT = 2_000;

  private final AtomicLong sequence = new AtomicLong();
  private final Deque<NetworkEvent> history = new ArrayDeque<>(HISTORY_LIMIT);
  private final List<SseEmitter> subscribers = new CopyOnWriteArrayList<>();
  private final LinkedBlockingQueue<NetworkEvent> pending =
      new LinkedBlockingQueue<>(HISTORY_LIMIT);
  private final ExecutorService publisher =
      Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "network-event-publisher");
        thread.setDaemon(true);
        return thread;
      });

  NetworkEventStream() {
    publisher.execute(this::publish);
  }

  synchronized void emit(
      String phase, String sender, String target, String messageType, String details) {
    NetworkEvent event =
        new NetworkEvent(
            sequence.incrementAndGet(),
            System.currentTimeMillis(),
            phase,
            sender,
            target,
            messageType,
            details);
    if (history.size() >= HISTORY_LIMIT) {
      history.removeFirst();
    }
    history.addLast(event);
    pending.offer(event);
  }

  synchronized List<NetworkEvent> history() {
    return List.copyOf(history);
  }

  synchronized SseEmitter subscribe() {
    SseEmitter emitter = new SseEmitter(0L);
    subscribers.add(emitter);
    emitter.onCompletion(() -> subscribers.remove(emitter));
    emitter.onTimeout(() -> subscribers.remove(emitter));
    emitter.onError(ignored -> subscribers.remove(emitter));
    publisher.execute(() -> sendToSubscriber(emitter, history()));
    return emitter;
  }

  private void publish() {
    try {
      while (!Thread.currentThread().isInterrupted()) {
        sendToSubscribers(pending.take());
      }
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
    }
  }

  private void sendToSubscribers(NetworkEvent event) {
    subscribers.removeIf(
        subscriber -> {
          try {
            subscriber.send(SseEmitter.event().name("network").data(event));
            return false;
          } catch (Exception exception) {
            subscriber.complete();
            return true;
          }
        });
  }

  private void sendToSubscriber(SseEmitter subscriber, List<NetworkEvent> events) {
    for (NetworkEvent event : events) {
      try {
        subscriber.send(SseEmitter.event().name("network").data(event));
      } catch (Exception exception) {
        subscriber.complete();
        subscribers.remove(subscriber);
        return;
      }
    }
  }

  void close() {
    publisher.shutdownNow();
    subscribers.forEach(SseEmitter::complete);
    subscribers.clear();
  }
}
