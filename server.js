const http = require("node:http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 10000);
const startedAt = new Date().toISOString();
let totalConnections = 0;
const activeSockets = new Set();

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);

  if (url.pathname === "/health") {
    res.writeHead(200, {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store",
    });
    return res.end(JSON.stringify({
      ok: true,
      service: "render-ws-probe",
      startedAt,
      now: new Date().toISOString(),
      uptimeSeconds: Math.round(process.uptime()),
      totalConnections,
      activeConnections: activeSockets.size,
    }));
  }

  if (url.pathname === "/") {
    res.writeHead(200, {
      "content-type": "text/html; charset=utf-8",
      "cache-control": "no-store",
    });
    return res.end(`<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Render WebSocket endurance test</title>
<style>
  body{font:16px system-ui,sans-serif;max-width:850px;margin:32px auto;padding:0 18px;line-height:1.5;color:#222}
  button,input{font:inherit;padding:9px 12px}button{cursor:pointer;margin:3px 4px 3px 0}
  button:disabled{cursor:not-allowed;opacity:.5}
  .stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:10px;margin:18px 0}
  .stat{border:1px solid #ddd;border-radius:9px;padding:12px}.value{font-size:1.35rem;font-weight:650;overflow-wrap:anywhere}
  .muted{color:#666;font-size:.9rem}#log{white-space:pre-wrap;overflow-wrap:anywhere;background:#f4f4f4;padding:14px;border-radius:8px;min-height:180px;max-height:420px;overflow:auto}
  .status{font-weight:650}label{display:inline-flex;align-items:center;gap:7px;margin:8px 0}
</style>
</head>
<body>
<h1>Render WebSocket: endurance test</h1>
<p>Оставьте эту страницу открытой на 30–60 минут. Клиент отправляет application-level ping каждые 25 секунд; сервер отвечает pong. WebSocket также использует собственный heartbeat.</p>
<p>
  <button id="connect">Подключить</button>
  <button id="close" disabled>Отключить</button>
  <label><input id="autoReconnect" type="checkbox" checked> Автоматически переподключаться</label>
</p>
<div>Состояние: <span id="status" class="status">не подключено</span></div>
<div class="stats">
  <div class="stat"><div class="muted">Время теста</div><div id="testDuration" class="value">00:00:00</div></div>
  <div class="stat"><div class="muted">Текущая сессия</div><div id="sessionDuration" class="value">—</div></div>
  <div class="stat"><div class="muted">Переподключения</div><div id="reconnects" class="value">0</div></div>
  <div class="stat"><div class="muted">Ping / Pong</div><div id="pingPong" class="value">0 / 0</div></div>
  <div class="stat"><div class="muted">RTT: последнее / среднее</div><div id="latency" class="value">—</div></div>
  <div class="stat"><div class="muted">Pong пропущено подряд</div><div id="missed" class="value">0</div></div>
</div>
<p class="muted">Пинг приложения отправляется раз в 25 секунд. Если ответ не приходит за 15 секунд, клиент закрывает соединение и, если включено, пытается подключиться снова.</p>
<h2>Журнал событий</h2>
<pre id="log">Страница загружена: ${new Date().toISOString()}</pre>
<p class="muted">Endpoints: <code>/health</code> и <code>/ws</code>. Это диагностический echo/heartbeat-сервер, не VLESS-прокси.</p>
<script>
(() => {
  const el = (id) => document.getElementById(id);
  const logEl = el("log");
  const connectBtn = el("connect");
  const closeBtn = el("close");
  const autoReconnectEl = el("autoReconnect");
  let socket = null;
  let testStartedAt = Date.now();
  let sessionStartedAt = null;
  let pingTimer = null;
  let watchdogTimer = null;
  let durationTimer = null;
  let reconnectTimer = null;
  let reconnectAttempts = 0;
  let reconnectCount = 0;
  let pingCount = 0;
  let pongCount = 0;
  let missedPongs = 0;
  let pendingPing = null;
  let rttTotal = 0;
  let rttMin = Infinity;
  let rttMax = 0;
  let rttLast = null;
  let rttSamples = 0;
  let manuallyClosed = false;

  function log(message) {
    const line = new Date().toISOString() + " — " + message;
    logEl.textContent += "\\n" + line;
    const lines = logEl.textContent.split("\\n");
    if (lines.length > 250) logEl.textContent = lines.slice(-250).join("\\n");
    logEl.scrollTop = logEl.scrollHeight;
  }

  function formatDuration(ms) {
    const seconds = Math.max(0, Math.floor(ms / 1000));
    const h = String(Math.floor(seconds / 3600)).padStart(2, "0");
    const m = String(Math.floor((seconds % 3600) / 60)).padStart(2, "0");
    const s = String(seconds % 60).padStart(2, "0");
    return h + ":" + m + ":" + s;
  }

  function updateStats() {
    el("testDuration").textContent = formatDuration(Date.now() - testStartedAt);
    el("sessionDuration").textContent = sessionStartedAt ? formatDuration(Date.now() - sessionStartedAt) : "—";
    el("reconnects").textContent = String(reconnectCount);
    el("pingPong").textContent = pingCount + " / " + pongCount;
    el("latency").textContent = rttLast === null ? "—" : rttLast.toFixed(0) + " / " + (rttTotal / Math.max(1, rttSamples)).toFixed(0) + " ms";
    el("missed").textContent = String(missedPongs);
  }

  function stopHeartbeat() {
    clearInterval(pingTimer);
    clearTimeout(watchdogTimer);
    pingTimer = null;
    watchdogTimer = null;
    pendingPing = null;
  }

  function schedulePing() {
    if (!socket || socket.readyState !== WebSocket.OPEN) return;

    if (pendingPing !== null) {
      missedPongs++;
      log("PONG timeout: предыдущий ping не подтверждён");
      updateStats();
      socket.close(4000, "pong timeout");
      return;
    }

    const sentAt = Date.now();
    const id = String(pingCount + 1);
    pendingPing = { id, sentAt };
    pingCount++;

    socket.send(JSON.stringify({ type: "ping", id, sentAt }));

    watchdogTimer = setTimeout(() => {
      if (pendingPing && pendingPing.id === id) {
        missedPongs++;
        log("PONG timeout after 15 seconds; closing connection");
        updateStats();
        socket.close(4000, "pong timeout");
      }
    }, 15000);

    updateStats();
  }

  function connect(isReconnect) {
    if (socket && (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING)) return;

    manuallyClosed = false;
    clearTimeout(reconnectTimer);

    const scheme = location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = scheme + "//" + location.host + "/ws";

    log((isReconnect ? "Reconnect attempt: " : "Connecting: ") + wsUrl);
    el("status").textContent = "подключение…";

    socket = new WebSocket(wsUrl);

    socket.onopen = () => {
      sessionStartedAt = Date.now();
      reconnectAttempts = 0;
      el("status").textContent = "подключено";
      connectBtn.disabled = true;
      closeBtn.disabled = false;

      log("WebSocket OPEN");

      stopHeartbeat();
      schedulePing();
      pingTimer = setInterval(schedulePing, 25000);

      updateStats();
    };

    socket.onmessage = (event) => {
      let message;

      try {
        message = JSON.parse(event.data);
      } catch (_) {
        message = null;
      }

      if (message && message.type === "connected") {
        log("Server confirmed connection");
        return;
      }

      if (message && message.type === "pong") {
        if (pendingPing && message.id === pendingPing.id) {
          const rtt = Date.now() - pendingPing.sentAt;

          clearTimeout(watchdogTimer);
          watchdogTimer = null;
          pendingPing = null;

          pongCount++;
          rttLast = rtt;
          rttTotal += rtt;
          rttSamples++;
          rttMin = Math.min(rttMin, rtt);
          rttMax = Math.max(rttMax, rtt);

          log("PONG received; RTT " + rtt + " ms (min " + rttMin + ", max " + rttMax + " ms)");

          updateStats();
        }

        return;
      }

      log("Received: " + event.data);
    };

    socket.onerror = () => {
      log("WebSocket ERROR (подробности могут быть доступны в консоли браузера)");
    };

    socket.onclose = (event) => {
      stopHeartbeat();
      sessionStartedAt = null;

      el("status").textContent = "отключено";
      connectBtn.disabled = false;
      closeBtn.disabled = true;

      log("WebSocket CLOSED; code=" + event.code + "; reason=" + (event.reason || "none"));

      updateStats();

      if (!manuallyClosed && autoReconnectEl.checked) {
        reconnectCount++;
        reconnectAttempts++;

        const delay = Math.min(30000, 1000 * Math.pow(2, Math.min(reconnectAttempts - 1, 5)));

        log("Reconnect scheduled in " + delay + " ms");

        reconnectTimer = setTimeout(() => connect(true), delay);
      }
    };
  }

  connectBtn.addEventListener("click", () => connect(false));

  closeBtn.addEventListener("click", () => {
    manuallyClosed = true;
    clearTimeout(reconnectTimer);
    stopHeartbeat();

    if (socket && socket.readyState < WebSocket.CLOSING) {
      socket.close(1000, "manual close");
    }
  });

  durationTimer = setInterval(updateStats, 1000);

  window.addEventListener("beforeunload", () => {
    manuallyClosed = true;
    clearInterval(durationTimer);
    stopHeartbeat();
    clearTimeout(reconnectTimer);

    if (socket && socket.readyState === WebSocket.OPEN) {
      socket.close(1000, "page unload");
    }
  });

  updateStats();
})();
</script>
</body>
</html>`);
  }

  res.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
  res.end("Not found");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (request, socket, head) => {
  const pathname = new URL(request.url, `http://${request.headers.host || "localhost"}`).pathname;

  if (pathname !== "/ws") {
    socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
    socket.destroy();
    return;
  }

  wss.handleUpgrade(request, socket, head, (ws) => wss.emit("connection", ws, request));
});

wss.on("connection", (ws, request) => {
  totalConnections++;
  activeSockets.add(ws);
  ws.isAlive = true;

  const connectedAt = new Date().toISOString();

  console.log(`[ws] connected ${request.socket.remoteAddress}; active=${activeSockets.size}; total=${totalConnections}`);

  ws.send(JSON.stringify({ type: "connected", at: connectedAt }));

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (data, isBinary) => {
    if (isBinary) {
      return ws.send(data, { binary: true });
    }

    const text = data.toString();

    try {
      const message = JSON.parse(text);

      if (message && message.type === "ping") {
        ws.send(JSON.stringify({
          type: "pong",
          id: message.id,
          serverAt: Date.now(),
        }));
        return;
      }
    } catch (_) {
      // Non-JSON messages use the original echo behavior below.
    }

    ws.send(text);
  });

  ws.on("close", (code, reason) => {
    activeSockets.delete(ws);

    console.log(
      `[ws] closed code=${code} reason=${reason.toString() || "none"}; duration connection ended; active=${activeSockets.size}`
    );
  });

  ws.on("error", (error) => {
    console.error("[ws] error:", error.message);
  });
});

// Protocol-level heartbeat: detects dead TCP/WebSocket peers independently
// from the application-level JSON ping/pong initiated by the browser.
const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      console.log("[ws] terminating peer that did not answer protocol ping");
      ws.terminate();
      continue;
    }

    ws.isAlive = false;

    if (ws.readyState === WebSocket.OPEN) {
      ws.ping();
    }
  }
}, 30000);

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Render WS endurance probe listening on 0.0.0.0:${PORT}`);
});

server.on("close", () => clearInterval(heartbeatTimer));
