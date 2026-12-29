package distributed_kvstore.framework;

import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

public abstract class Node implements Serializable {
  private final Address address;
  private final Map<String, Node> subNodes = new LinkedHashMap<>();
  private transient Node parent;

  private transient Consumer<Triple<Address, Address, Message>> messageAdder;
  private transient Consumer<Triple<Address, Address[], Message>> batchMessageAdder;
  private transient Consumer<Triple<Address, Timer, Pair<Integer, Integer>>> timerAdder;
  private transient Consumer<Throwable> throwableCatcher;

  protected Node(Address address) {
    this.address = Objects.requireNonNull(address);
  }

  public abstract void init();

  public final Address address() {
    return address;
  }

  protected final void addSubNode(Node subNode) {
    Objects.requireNonNull(subNode);
    subNodes.put(subNode.address().toString(), subNode);
    subNode.parent = this;
    subNode.config(messageAdder, batchMessageAdder, timerAdder, throwableCatcher, false);
  }

  public final void configAll(
      Consumer<Triple<Address, Address, Message>> messageAdder,
      Consumer<Triple<Address, Address[], Message>> batchMessageAdder,
      Consumer<Triple<Address, Timer, Pair<Integer, Integer>>> timerAdder,
      Consumer<Throwable> throwableCatcher,
      boolean logExceptions) {
    config(messageAdder, batchMessageAdder, timerAdder, throwableCatcher, logExceptions);
    for (Node subNode : subNodes.values()) {
      subNode.configAll(
          messageAdder, batchMessageAdder, timerAdder, throwableCatcher, logExceptions);
    }
  }

  public final void forEachNode(Consumer<Node> visitor) {
    Objects.requireNonNull(visitor);
    visitor.accept(this);
    for (Node subNode : subNodes.values()) {
      subNode.forEachNode(visitor);
    }
  }

  protected void send(Message message, Address to) {
    if (messageAdder != null) {
      messageAdder.accept(Triple.of(address, to, message));
    } else if (to != null) {
      Node destination = findDestination(to);
      if (destination != null) {
        destination.handleMessage(message, address);
      }
    }
  }

  protected void broadcast(Message message, Address[] to) {
    if (batchMessageAdder != null) {
      batchMessageAdder.accept(Triple.of(address, to, message));
    } else if (to != null) {
      for (Address destination : to) {
        send(message, destination);
      }
    }
  }

  protected void broadcast(Message message, Collection<Address> to) {
    broadcast(message, to == null ? null : to.toArray(Address[]::new));
  }

  protected void set(Timer timer, int timerLengthMillis) {
    set(timer, timerLengthMillis, timerLengthMillis);
  }

  protected void set(Timer timer, int minTimerLengthMillis, int maxTimerLengthMillis) {
    Objects.requireNonNull(timer);
    if (timerAdder != null) {
      timerAdder.accept(
          Triple.of(address, timer, Pair.of(minTimerLengthMillis, maxTimerLengthMillis)));
    }
  }

  protected final Object handleMessage(Message message, Address destination) {
    Node target = findDestination(destination);
    if (target == null) {
      return null;
    }
    return target.invokeMessageHandler(message, address);
  }

  protected final Object handleMessage(Message message) {
    return invokeMessageHandler(message, address);
  }

  protected final void onTimer(Timer timer) {
    invokeTimerHandler(timer);
  }

  public void handleMessage(Message message, Address target, Address sender) {
    Node destination = findDestination(target);
    if (destination != null) {
      try {
        destination.invokeMessageHandler(message, sender);
      } catch (RuntimeException e) {
        if (throwableCatcher != null) {
          throwableCatcher.accept(e);
        }
      }
    }
  }

  public void onTimer(Timer timer, Address target) {
    Node destination = findDestination(target);
    if (destination != null) {
      destination.invokeTimerHandler(timer);
    }
  }

  public void config(
      Consumer<Triple<Address, Address, Message>> messageAdder,
      Consumer<Triple<Address, Address[], Message>> batchMessageAdder,
      Consumer<Triple<Address, Timer, Pair<Integer, Integer>>> timerAdder,
      Consumer<Throwable> throwableCatcher,
      boolean logExceptions) {
    this.messageAdder = messageAdder;
    this.batchMessageAdder = batchMessageAdder;
    this.timerAdder = timerAdder;
    this.throwableCatcher = throwableCatcher;
  }

  private Node findDestination(Address destination) {
    if (Objects.equals(destination, address)) {
      return this;
    }
    for (Node subNode : subNodes.values()) {
      if (Objects.equals(destination, subNode.address())
          || Objects.equals(destination.rootAddress(), subNode.address().rootAddress())) {
        return subNode;
      }
    }
    for (Node ancestor = parent; ancestor != null; ancestor = ancestor.parent) {
      if (Objects.equals(destination, ancestor.address())
          || Objects.equals(destination.rootAddress(), ancestor.address().rootAddress())) {
        return ancestor;
      }
    }
    return null;
  }

  private Object invokeMessageHandler(Message message, Address sender) {
    String handlerName = "handle" + message.getClass().getSimpleName();
    Method method = findMethod(handlerName, Message.class, Address.class);
    if (method == null) {
      return null;
    }

    try {
      method.setAccessible(true);
      return method.invoke(this, message, sender);
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause();
      if (throwableCatcher != null) {
        throwableCatcher.accept(cause);
      }
      if (cause instanceof RuntimeException runtimeException) {
        throw runtimeException;
      }
      throw new RuntimeException(cause);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException(e);
    }
  }

  private void invokeTimerHandler(Timer timer) {
    String handlerName = "on" + timer.getClass().getSimpleName();
    Method method = findMethod(handlerName, Timer.class);
    if (method == null) {
      return;
    }

    try {
      method.setAccessible(true);
      method.invoke(this, timer);
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause();
      if (throwableCatcher != null) {
        throwableCatcher.accept(cause);
      }
      if (cause instanceof RuntimeException runtimeException) {
        throw runtimeException;
      }
      throw new RuntimeException(cause);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException(e);
    }
  }

  private Method findMethod(String name, Class<?>... parameterTypes) {
    for (Class<?> type = getClass(); type != null && type != Object.class; type = type.getSuperclass()) {
      for (Method method : type.getDeclaredMethods()) {
        if (!method.getName().equals(name)
            || method.getParameterCount() != parameterTypes.length) {
          continue;
        }
        if (parameterTypes.length == 2
            && parameterTypes[0].isAssignableFrom(method.getParameterTypes()[0])
            && parameterTypes[1].isAssignableFrom(method.getParameterTypes()[1])) {
          return method;
        }
        if (parameterTypes.length == 1
            && parameterTypes[0].isAssignableFrom(method.getParameterTypes()[0])) {
          return method;
        }
      }
    }
    return null;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof Node)) {
      return false;
    }
    Node that = (Node) other;
    return Objects.equals(address, that.address) && Objects.equals(subNodes, that.subNodes);
  }

  protected boolean canEqual(Object other) {
    return other instanceof Node;
  }

  @Override
  public int hashCode() {
    return Objects.hash(address, subNodes);
  }

  @Override
  public String toString() {
    return "Node(address=" + address + ", subNodes=" + subNodes + ")";
  }
}
