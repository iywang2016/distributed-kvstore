package distributed_kvstore.framework;

public interface Client {
  void sendCommand(Command command);

  boolean hasResult();

  Result getResult() throws InterruptedException;
}
