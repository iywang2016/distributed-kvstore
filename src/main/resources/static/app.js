const form = document.querySelector("#simulation-form");
const formError = document.querySelector("#form-error");
const statusPill = document.querySelector("#status-pill");
const progress = document.querySelector("#progress");
const progressBar = document.querySelector("#progress-bar");
const statusDetail = document.querySelector("#status-detail");
const values = document.querySelector("#values");
const networkLog = document.querySelector("#network-log");
let pollTimer;
let networkEventBuffer = [];
let networkRenderTimer;
let eventSource;

function value(id) {
  return Number(document.querySelector(`#${id}`).value);
}

function validate(request) {
  if (request.aliveServersPerGroup > request.serversPerGroup) {
    return "Alive servers per group cannot exceed servers per group.";
  }
  if (request.aliveShardMasters > request.shardMasters) {
    return "Alive shard masters cannot exceed configured shard masters.";
  }
  if (request.aliveServersPerGroup <= Math.floor(request.serversPerGroup / 2)) {
    return "Alive servers per group must exceed half of the configured servers.";
  }
  if (request.aliveShardMasters <= Math.floor(request.shardMasters / 2)) {
    return "Alive shard masters must exceed half of the configured shard masters.";
  }
  if (
    request.partitionOption === "ISOLATE_REPLICA_MINORITY" ||
    request.partitionOption === "ISOLATE_MULTIPLE_MINORITIES"
  ) {
    const isolatedServers = Math.floor((request.aliveServersPerGroup - 1) / 2);
    const communicatingServers = request.aliveServersPerGroup - isolatedServers;
    if (communicatingServers <= Math.floor(request.serversPerGroup / 2)) {
      return "The partition leaves no replica-group majority able to communicate.";
    }
  }
  if (
    request.partitionOption === "ISOLATE_MASTER_MINORITY" ||
    request.partitionOption === "ISOLATE_MULTIPLE_MINORITIES"
  ) {
    const isolatedMasters = Math.floor((request.aliveShardMasters - 1) / 2);
    const communicatingMasters = request.aliveShardMasters - isolatedMasters;
    if (communicatingMasters <= Math.floor(request.shardMasters / 2)) {
      return "The partition leaves no shard-master majority able to communicate.";
    }
  }
  if (
    request.partitionOption !== "NONE" &&
    request.partitionOption !== "ISOLATE_MASTER_MINORITY" &&
    request.aliveServersPerGroup < 3
  ) {
    return "Replica partitions require at least three alive servers per group.";
  }
  if (
    (request.partitionOption === "ISOLATE_MASTER_MINORITY" ||
      request.partitionOption === "ISOLATE_MULTIPLE_MINORITIES") &&
    request.aliveShardMasters < 3
  ) {
    return "Shard-master partitions require at least three alive shard masters.";
  }
  return "";
}

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  formError.textContent = "";
  const request = {
    replicaGroups: value("replicaGroups"),
    serversPerGroup: value("serversPerGroup"),
    aliveServersPerGroup: value("aliveServersPerGroup"),
    shardMasters: value("shardMasters"),
    aliveShardMasters: value("aliveShardMasters"),
    shards: value("shards"),
    concurrentClients: value("concurrentClients"),
    requestsPerClient: value("requestsPerClient"),
    messageDropPercent: value("messageDropPercent"),
    messageDuplicationPercent: value("messageDuplicationPercent"),
    averageMessageDelayMillis: value("averageMessageDelayMillis"),
    partitionOption: document.querySelector("#partitionOption").value
  };
  const error = validate(request);
  if (error) {
    formError.textContent = error;
    return;
  }
  const button = form.querySelector("button");
  button.disabled = true;
  clearInterval(pollTimer);
  try {
    const response = await fetch("/api/simulations", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(request)
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || "Unable to start simulation.");
    statusPill.textContent = "RUNNING";
    statusDetail.textContent = "Requests are in flight.";
    connectNetworkEvents(result.id);
    pollTimer = setInterval(() => poll(result.id, button), 500);
  } catch (error) {
    formError.textContent = error.message;
    button.disabled = false;
  }
});

function connectNetworkEvents(id) {
  if (eventSource) eventSource.close();
  if (networkRenderTimer) {
    clearTimeout(networkRenderTimer);
    networkRenderTimer = null;
  }
  networkEventBuffer = [];
  networkLog.textContent = "";
  eventSource = new EventSource(`/api/simulations/${id}/events`);
  eventSource.addEventListener("network", (event) => {
    const message = JSON.parse(event.data);
    networkEventBuffer.push(message);
    if (!networkRenderTimer) {
      networkRenderTimer = setTimeout(renderNetworkEvents, 100);
    }
  });
  eventSource.onerror = () => eventSource.close();
}

function renderNetworkEvents() {
  networkRenderTimer = null;
  const lines = networkEventBuffer.splice(0).map((message) =>
    `[${new Date(message.timestampMillis).toLocaleTimeString()}] ` +
    `${message.phase} ${message.sender} -> ${message.target} ` +
    `${message.messageType}: ${message.details}`
  );
  networkLog.textContent += `${lines.join("\n")}\n`;
  networkLog.scrollTop = networkLog.scrollHeight;
}

async function poll(id, button) {
  try {
    const response = await fetch(`/api/simulations/${id}`);
    if (!response.ok) throw new Error("Unable to read simulation status.");
    const result = await response.json();
    const percent = result.expectedRequests
      ? Math.round((result.completedRequests / result.expectedRequests) * 100)
      : 0;
    progress.textContent = `${result.completedRequests} / ${result.expectedRequests} requests`;
    progressBar.style.width = `${percent}%`;
    statusPill.textContent = result.status;
    if (result.status === "COMPLETE") {
      clearInterval(pollTimer);
      if (networkRenderTimer) {
        clearTimeout(networkRenderTimer);
        networkRenderTimer = null;
      }
      renderNetworkEvents();
      if (eventSource) eventSource.close();
      statusDetail.textContent = "All replies received; final values are below.";
      values.textContent = JSON.stringify(result.values, null, 2);
      button.disabled = false;
    } else if (result.status === "FAILED") {
      clearInterval(pollTimer);
      if (networkRenderTimer) {
        clearTimeout(networkRenderTimer);
        networkRenderTimer = null;
      }
      renderNetworkEvents();
      if (eventSource) eventSource.close();
      statusDetail.textContent = result.error;
      button.disabled = false;
    }
  } catch (error) {
    clearInterval(pollTimer);
    statusDetail.textContent = error.message;
    button.disabled = false;
  }
}