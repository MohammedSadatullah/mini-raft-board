const gatewayUrl = `${window.location.protocol === "https:" ? "wss" : "ws"}://localhost:4000`;

const canvas = document.getElementById("board");
const context = canvas.getContext("2d");
const colorPicker = document.getElementById("colorPicker");
const widthPicker = document.getElementById("widthPicker");
const clearButton = document.getElementById("clearCanvas");
const connectionStatus = document.getElementById("connectionStatus");
const leaderStatus = document.getElementById("leaderStatus");
const strokeCount = document.getElementById("strokeCount");

const clientId = crypto.randomUUID();
let currentPoints = [];
let drawing = false;
let committedCount = 0;
const pendingLocalStrokeIds = new Set();
const committedStrokeIds = new Set();
let committedStrokes = [];

context.lineCap = "round";
context.lineJoin = "round";

function updateConnection(text) {
  connectionStatus.textContent = text;
}

function updateLeader(text) {
  leaderStatus.textContent = text;
}

function updateStrokeCount() {
  strokeCount.textContent = String(committedCount);
}

function clearBoard() {
  context.clearRect(0, 0, canvas.width, canvas.height);
}

function drawStroke(stroke) {
  if (!stroke.points || stroke.points.length < 2) {
    return;
  }

  context.strokeStyle = stroke.color;
  context.lineWidth = stroke.width;
  context.beginPath();
  context.moveTo(stroke.points[0].x, stroke.points[0].y);
  for (let index = 1; index < stroke.points.length; index += 1) {
    const point = stroke.points[index];
    context.lineTo(point.x, point.y);
  }
  context.stroke();
}

function redrawBoard() {
  clearBoard();
  for (const stroke of committedStrokes) {
    drawStroke(stroke);
  }
}

function upsertCommittedStroke(stroke) {
  if (!stroke || committedStrokeIds.has(stroke.id)) {
    return false;
  }

  committedStrokeIds.add(stroke.id);
  committedStrokes.push(stroke);
  committedCount = committedStrokes.length;
  updateStrokeCount();
  return true;
}

function getCanvasPoint(event) {
  const rect = canvas.getBoundingClientRect();
  const scaleX = canvas.width / rect.width;
  const scaleY = canvas.height / rect.height;
  return {
    x: (event.clientX - rect.left) * scaleX,
    y: (event.clientY - rect.top) * scaleY
  };
}

canvas.addEventListener("pointerdown", (event) => {
  drawing = true;
  currentPoints = [getCanvasPoint(event)];
});

canvas.addEventListener("pointermove", (event) => {
  if (!drawing) {
    return;
  }

  const point = getCanvasPoint(event);
  const previous = currentPoints[currentPoints.length - 1];
  currentPoints.push(point);

  context.strokeStyle = colorPicker.value;
  context.lineWidth = Number(widthPicker.value);
  context.beginPath();
  context.moveTo(previous.x, previous.y);
  context.lineTo(point.x, point.y);
  context.stroke();
});

function finishStroke() {
  if (!drawing) {
    return;
  }

  drawing = false;
  if (currentPoints.length < 2) {
    currentPoints = [];
    return;
  }

  const stroke = {
    id: crypto.randomUUID(),
    clientId,
    color: colorPicker.value,
    width: Number(widthPicker.value),
    points: currentPoints,
    timestamp: Date.now()
  };

  pendingLocalStrokeIds.add(stroke.id);
  socket.send(JSON.stringify({ type: "stroke:create", payload: stroke }));
  currentPoints = [];
}

canvas.addEventListener("pointerup", finishStroke);
canvas.addEventListener("pointerleave", finishStroke);

clearButton.addEventListener("click", () => {
  redrawBoard();
});

const socket = new WebSocket(gatewayUrl);

socket.addEventListener("open", () => {
  updateConnection("Connected");
});

socket.addEventListener("close", () => {
  updateConnection("Disconnected");
});

socket.addEventListener("message", (event) => {
  const message = JSON.parse(event.data);

  if (message.type === "board:snapshot") {
    const strokes = Array.isArray(message.payload?.strokes)
      ? message.payload.strokes.map((entry) => entry.stroke).filter(Boolean)
      : [];

    committedStrokes = [];
    committedStrokeIds.clear();
    for (const stroke of strokes) {
      if (stroke?.id && !committedStrokeIds.has(stroke.id)) {
        committedStrokeIds.add(stroke.id);
        committedStrokes.push(stroke);
      }
    }

    committedCount = committedStrokes.length;
    updateStrokeCount();
    redrawBoard();
    return;
  }

  if (message.type === "stroke:committed") {
    const stroke = message.payload?.stroke;
    if (!stroke) {
      return;
    }

    const isOwnPendingStroke = pendingLocalStrokeIds.has(stroke.id);
    pendingLocalStrokeIds.delete(stroke.id);

    if (!upsertCommittedStroke(stroke)) {
      return;
    }

    if (!isOwnPendingStroke) {
      drawStroke(stroke);
    }
    return;
  }

  if (message.type === "cluster:leader") {
    updateLeader(`${message.payload.leaderId} (term ${message.payload.term})`);
  }
});

updateStrokeCount();
