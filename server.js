const http = require("node:http");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 10000);
const startedAt = new Date().toISOString();

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);

  if (url.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
    return res.end(JSON.stringify({
      ok: true,
      service: "render-ws-probe",
      startedAt,
      now: new Date().toISOString(),
      uptimeSeconds: Math.round(process.uptime())
    }));
  }

  if (url.pathname === "/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
    return res.end(`<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Render HTTPS + WebSocket probe</title>
<style>
body{font:16px system-ui,sans-serif;max-width:760px;margin:40px auto;padding:0 18px;line-height:1.5}
input,button{font:inherit;padding:10px}input{width:min(65%,420px)}button{cursor:pointer}
#log{white-space:pre-wrap;background:#f2f2f2;padding:14px;border-radius:8px;min-height:120px}
small{color:#555}
</style>
</head>
<body>
<h1>Render connection test</h1>
<p>HTTPS page loaded successfully. Use the button to test a secure WebSocket connection.</p>
<p><button id="connect">Connect WebSocket</button> <button id="close" disabled>Close</button></p>
<p><input id="message" value="hello from Berlin" aria-label="Message"> <button id="send" disabled>Send</button></p>
<h2>Results</h2>
<pre id="log">Page loaded: ${new Date().toISOString()}</pre>
<p><small>Endpoints: <code>/health</code> and <code>/ws</code>. This is an echo test only; it does not proxy traffic.</small></p>
<script>
const logEl = document.getElementById("log");
const connectBtn = document.getElementById("connect");
const closeBtn = document.getElementById("close");
const sendBtn = document.getElementById("send");
let socket;
function log(message) {
  logEl.textContent += String.fromCharCode(10) + new Date().toISOString() + " — " + message;
}
connectBtn.addEventListener("click", () => {
  log("Connect button clicked");
  if (socket && socket.readyState === WebSocket.OPEN) return;
  const scheme = location.protocol === "https:" ? "wss:" : "ws:";
  socket = new WebSocket(scheme + "//" + location.host + "/ws");
  socket.onopen = () => { log("WebSocket OPEN"); sendBtn.disabled = false; closeBtn.disabled = false; };
  socket.onmessage = (event) => log("Received: " + event.data);
  socket.onerror = () => log("WebSocket ERROR (see browser console for details)");
  socket.onclose = (event) => {
    log("WebSocket CLOSED (code " + event.code + ", reason: " + (event.reason || "none") + ")");
    sendBtn.disabled = true; closeBtn.disabled = true;
  };
  log("Connecting…");
});
sendBtn.addEventListener("click", () => {
  if (socket && socket.readyState === WebSocket.OPEN) {
    const value = document.getElementById("message").value;
    socket.send(value);
    log("Sent: " + value);
  }
});
closeBtn.addEventListener("click", () => socket && socket.close(1000, "manual close"));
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

wss.on("connection", (ws) => {
  ws.send(JSON.stringify({ type: "connected", at: new Date().toISOString() }));
  ws.on("message", (data, isBinary) => {
    if (isBinary) return ws.send(data, { binary: true });
    ws.send(data.toString());
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Render WS probe listening on 0.0.0.0:${PORT}`);
});
