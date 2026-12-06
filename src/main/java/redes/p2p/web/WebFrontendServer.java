package redes.p2p.web;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import redes.p2p.model.PeerInfo;
import redes.p2p.model.ProtocolMessage;
import redes.p2p.net.NodeListener;
import redes.p2p.net.P2PNode;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class WebFrontendServer implements NodeListener, AutoCloseable {

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final int MAX_EVENTS = 300;

    private final P2PNode node;
    private final HttpServer server;
    private final int webPort;
    private final AtomicBoolean traceEnabled;
    private final AtomicLong seq = new AtomicLong(0);
    private final CopyOnWriteArrayList<EventItem> events = new CopyOnWriteArrayList<>();

    private record EventItem(long id, String time, String kind, String title, String detail) {}

    public WebFrontendServer(P2PNode node, int preferredPort, boolean initialTrace) throws IOException {
        this.node = node;
        this.traceEnabled = new AtomicBoolean(initialTrace);

        HttpServer bound = null;
        int chosenPort = preferredPort;
        for (int offset = 0; offset < 25; offset++) {
            int candidate = preferredPort + offset;
            try {
                HttpServer s = HttpServer.create(new InetSocketAddress("127.0.0.1", candidate), 0);
                bound = s;
                chosenPort = candidate;
                break;
            } catch (BindException ex) {
                if (offset == 24) {
                    throw ex;
                }
            }
        }
        this.server = bound;
        this.webPort = chosenPort;
        this.server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        registerRoutes();
    }

    public int getWebPort() {
        return webPort;
    }

    public void start() {
        server.start();
        addEvent("SYSTEM", "Interface Web ativa", "http://127.0.0.1:" + webPort);
    }

    @Override
    public void close() {
        server.stop(0);
    }

    private void registerRoutes() {
        server.createContext("/", ex -> {
            if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
                sendText(ex, 405, "Method Not Allowed");
                return;
            }
            Headers h = ex.getResponseHeaders();
            h.set("Content-Type", "text/html; charset=utf-8");
            sendBytes(ex, 200, HTML_PAGE.getBytes(StandardCharsets.UTF_8));
        });

        server.createContext("/api/state", ex -> {
            if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
                sendText(ex, 405, "Method Not Allowed");
                return;
            }
            sendJson(ex, 200, buildStateJson());
        });

        server.createContext("/api/send", ex -> {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                sendText(ex, 405, "Method Not Allowed");
                return;
            }
            String body = readBody(ex);
            String target = extractJsonString(body, "target");
            String message = extractJsonString(body, "message");
            if (message == null || message.isBlank()) {
                sendJson(ex, 400, "{\"ok\":false,\"error\":\"Mensagem vazia\"}");
                return;
            }

            if (target == null || target.isBlank() || "ALL".equalsIgnoreCase(target.trim())) {
                int count = node.sendGroupMessage(message);
                addEvent("OUT_GROUP", "Você -> GRUPO (" + count + " nós)", message);
                sendJson(ex, 200, "{\"ok\":true,\"sentCount\":" + count + "}");
            } else {
                boolean ok = node.sendPrivateMessage(target.trim(), message);
                if (ok) {
                    addEvent("OUT_PRIV", "Você -> " + target.trim() + " (Privado)", message);
                    sendJson(ex, 200, "{\"ok\":true}");
                } else {
                    sendJson(ex, 400, "{\"ok\":false,\"error\":\"Destino não encontrado ou sem canal TCP\"}");
                }
            }
        });

        server.createContext("/api/file", ex -> {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                sendText(ex, 405, "Method Not Allowed");
                return;
            }
            String body = readBody(ex);
            String target = extractJsonString(body, "target");
            String fileName = extractJsonString(body, "fileName");
            String b64 = extractJsonString(body, "base64");

            if (fileName == null || fileName.isBlank() || b64 == null || b64.isBlank()) {
                sendJson(ex, 400, "{\"ok\":false,\"error\":\"Arquivo inválido\"}");
                return;
            }

            Path tempFile = null;
            try {
                byte[] bytes = Base64.getDecoder().decode(b64);
                String safeName = fileName.replaceAll("[^a-zA-Z0-9._-]", "_");
                tempFile = Files.createTempFile("p2p-upload-", "-" + safeName);
                Files.write(tempFile, bytes);

                String dest = (target == null || target.isBlank()) ? "ALL" : target.trim();
                int sent = node.sendFile(dest, tempFile);
                if (sent > 0) {
                    addEvent("FILE_OUT", "Arquivo enviado -> " + dest, fileName + " (" + bytes.length + " bytes)");
                    sendJson(ex, 200, "{\"ok\":true,\"sentCount\":" + sent + "}");
                } else {
                    sendJson(ex, 400, "{\"ok\":false,\"error\":\"Nenhum destinatário ativo para " + escapeJson(dest) + "\"}");
                }
            } catch (Exception e) {
                sendJson(ex, 500, "{\"ok\":false,\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
            } finally {
                if (tempFile != null) {
                    try {
                        Files.deleteIfExists(tempFile);
                    } catch (IOException ignored) {
                    }
                }
            }
        });

        server.createContext("/api/action", ex -> {
            if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
                sendText(ex, 405, "Method Not Allowed");
                return;
            }
            String body = readBody(ex);
            String action = extractJsonString(body, "action");
            if (action == null) {
                sendJson(ex, 400, "{\"ok\":false,\"error\":\"Ação ausente\"}");
                return;
            }

            switch (action) {
                case "beacon" -> {
                    node.triggerBeaconNow();
                    addEvent("SYSTEM", "Beacon UDP", "Anúncio enviado manualmente");
                    sendJson(ex, 200, "{\"ok\":true}");
                }
                case "trace" -> {
                    boolean next = !traceEnabled.get();
                    traceEnabled.set(next);
                    addEvent("SYSTEM", "Trace P2P/1.0", next ? "ATIVADO" : "DESATIVADO");
                    sendJson(ex, 200, "{\"ok\":true,\"trace\":" + next + "}");
                }
                case "nick" -> {
                    String nick = extractJsonString(body, "value");
                    if (nick == null || nick.isBlank()) {
                        sendJson(ex, 400, "{\"ok\":false,\"error\":\"Apelido vazio\"}");
                        return;
                    }
                    node.setNickname(nick.trim());
                    addEvent("SYSTEM", "Apelido alterado", "Novo apelido: " + nick.trim());
                    sendJson(ex, 200, "{\"ok\":true}");
                }
                case "connect" -> {
                    String endpoint = extractJsonString(body, "value");
                    if (endpoint == null || !endpoint.contains(":")) {
                        sendJson(ex, 400, "{\"ok\":false,\"error\":\"Use formato ip:porta\"}");
                        return;
                    }
                    int idx = endpoint.lastIndexOf(':');
                    String ip = endpoint.substring(0, idx).trim();
                    int port = Integer.parseInt(endpoint.substring(idx + 1).trim());
                    node.connectToPeerEndpoint(ip, port);
                    addEvent("SYSTEM", "Conexão manual", "Solicitada para " + ip + ":" + port);
                    sendJson(ex, 200, "{\"ok\":true}");
                }
                case "crash" -> {
                    addEvent("CRASH", "Queda abrupta simulada", "Encerrando sem BYE...");
                    sendJson(ex, 200, "{\"ok\":true}");
                    Thread.ofVirtual().start(() -> {
                        try {
                            Thread.sleep(150);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                        node.simulateAbruptCrash();
                        System.exit(1);
                    });
                }
                default -> sendJson(ex, 400, "{\"ok\":false,\"error\":\"Ação desconhecida\"}");
            }
        });
    }

    private String buildStateJson() {
        long now = System.currentTimeMillis();
        List<PeerInfo> peers = node.getNeighborsSnapshot();

        StringBuilder peersJson = new StringBuilder("[");
        for (int i = 0; i < peers.size(); i++) {
            PeerInfo p = peers.get(i);
            long ageSec = Math.max(0L, (now - p.lastSeenMillis()) / 1000L);
            if (i > 0) peersJson.append(',');
            peersJson.append("{")
                    .append("\"nodeId\":\"").append(escapeJson(p.nodeId())).append("\",")
                    .append("\"nickname\":\"").append(escapeJson(p.nickname())).append("\",")
                    .append("\"endpoint\":\"").append(escapeJson(p.endpoint())).append("\",")
                    .append("\"tcpConnected\":").append(p.isTcpConnected()).append(",")
                    .append("\"lastSeenSec\":").append(ageSec)
                    .append("}");
        }
        peersJson.append("]");

        StringBuilder eventsJson = new StringBuilder("[");
        for (int i = 0; i < events.size(); i++) {
            EventItem e = events.get(i);
            if (i > 0) eventsJson.append(',');
            eventsJson.append("{")
                    .append("\"id\":").append(e.id()).append(",")
                    .append("\"time\":\"").append(escapeJson(e.time())).append("\",")
                    .append("\"kind\":\"").append(escapeJson(e.kind())).append("\",")
                    .append("\"title\":\"").append(escapeJson(e.title())).append("\",")
                    .append("\"detail\":\"").append(escapeJson(e.detail())).append("\"")
                    .append("}");
        }
        eventsJson.append("]");

        return "{"
                + "\"self\":{"
                + "\"nickname\":\"" + escapeJson(node.getNickname()) + "\","
                + "\"nodeId\":\"" + escapeJson(node.getNodeId()) + "\","
                + "\"ip\":\"" + escapeJson(node.getLocalIp()) + "\","
                + "\"tcpPort\":" + node.getTcpPort() + ","
                + "\"udpPort\":" + node.getUdpPort() + ","
                + "\"webPort\":" + webPort + ","
                + "\"activeConnections\":" + node.getActiveTcpConnectionCount() + ","
                + "\"trace\":" + traceEnabled.get()
                + "},"
                + "\"peers\":" + peersJson + ","
                + "\"events\":" + eventsJson
                + "}";
    }

    private void addEvent(String kind, String title, String detail) {
        events.add(new EventItem(seq.incrementAndGet(), now(), kind, title, detail));
        while (events.size() > MAX_EVENTS) {
            events.remove(0);
        }
    }

    @Override
    public void onPeerDiscovered(PeerInfo peer) {
        addEvent("DISCOVERY", "Descoberta UDP", peer.nickname() + " (" + peer.nodeId() + ") @ " + peer.endpoint());
    }

    @Override
    public void onPeerConnected(PeerInfo peer, boolean inbound) {
        String dir = inbound ? "recebida de" : "estabelecida com";
        addEvent("CONNECTED", "Malha TCP " + dir + " " + peer.nickname(), peer.endpoint());
    }

    @Override
    public void onPeerDisconnected(PeerInfo peer, String reason) {
        addEvent("DISCONNECTED", "Nó removido: " + peer.nickname(), "Motivo: " + reason);
    }

    @Override
    public void onGroupMessage(ProtocolMessage message) {
        addEvent("IN_GROUP", "[GRUPO] " + message.senderNick(), message.payload());
    }

    @Override
    public void onPrivateMessage(ProtocolMessage message) {
        addEvent("IN_PRIV", "[PRIVADO] de " + message.senderNick(), message.payload());
    }

    @Override
    public void onFileReceived(ProtocolMessage message, String fileName, Path savedPath, int sizeBytes) {
        addEvent("FILE_IN", "Arquivo de " + message.senderNick(),
                fileName + " (" + sizeBytes + " bytes) -> " + savedPath);
    }

    @Override
    public void onSystemLog(String category, String details) {
        addEvent("SYSTEM", category, details);
    }

    @Override
    public void onProtocolFrameTrace(String direction, String transport, String remoteEndpoint, String rawFrame) {
        if (traceEnabled.get()) {
            addEvent("TRACE", direction + "/" + transport + " (" + remoteEndpoint + ")", rawFrame);
        }
    }

    private static String readBody(HttpExchange ex) throws IOException {
        try (InputStream is = ex.getRequestBody()) {
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static void sendText(HttpExchange ex, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        sendBytes(ex, status, bytes);
    }

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        sendBytes(ex, status, bytes);
    }

    private static void sendBytes(HttpExchange ex, int status, byte[] bytes) throws IOException {
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String extractJsonString(String json, String key) {
        if (json == null) return null;
        Pattern p = Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"");
        Matcher m = p.matcher(json);
        if (!m.find()) return null;
        String raw = m.group(1);
        return raw.replace("\\\"", "\"")
                .replace("\\\\", "\\")
                .replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("\\t", "\t");
    }

    private static String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    private static String now() {
        return LocalTime.now().format(TIME_FMT);
    }

    private static final String HTML_PAGE = """
<!doctype html>
<html lang="pt-BR">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Chat P2P (P2P/1.0)</title>
  <style>
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: #0f172a;
      color: #e2e8f0;
      height: 100vh;
      display: flex;
      flex-direction: column;
    }
    header {
      background: #1e293b;
      border-bottom: 1px solid #334155;
      padding: 12px 18px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      flex-wrap: wrap;
    }
    .title { font-weight: 700; font-size: 16px; color: #38bdf8; }
    .meta { font-size: 13px; color: #94a3b8; }
    .layout { flex: 1; display: flex; min-height: 0; }
    aside {
      width: 310px;
      background: #1e293b;
      border-right: 1px solid #334155;
      padding: 14px;
      display: flex;
      flex-direction: column;
      gap: 14px;
      overflow-y: auto;
    }
    main {
      flex: 1;
      display: flex;
      flex-direction: column;
      min-width: 0;
      padding: 14px;
      gap: 12px;
    }
    h3 { margin: 0 0 8px 0; font-size: 13px; text-transform: uppercase; color: #94a3b8; letter-spacing: 0.04em; }
    .peer-card {
      background: #0f172a;
      border: 1px solid #334155;
      border-radius: 8px;
      padding: 8px 10px;
      margin-bottom: 8px;
      font-size: 13px;
    }
    .peer-top { display: flex; justify-content: space-between; font-weight: 600; }
    .badge-on { color: #4ade80; font-size: 11px; }
    .badge-off { color: #facc15; font-size: 11px; }
    .peer-sub { color: #94a3b8; font-size: 12px; margin-top: 3px; }
    .feed {
      flex: 1;
      background: #1e293b;
      border: 1px solid #334155;
      border-radius: 10px;
      padding: 12px;
      overflow-y: auto;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .ev {
      background: #0f172a;
      border-left: 4px solid #64748b;
      border-radius: 6px;
      padding: 8px 10px;
      font-size: 13px;
    }
    .ev.IN_GROUP, .ev.OUT_GROUP { border-left-color: #22c55e; }
    .ev.IN_PRIV, .ev.OUT_PRIV { border-left-color: #c084fc; }
    .ev.FILE_IN, .ev.FILE_OUT { border-left-color: #facc15; }
    .ev.DISCONNECTED, .ev.CRASH { border-left-color: #ef4444; }
    .ev.CONNECTED, .ev.DISCOVERY { border-left-color: #38bdf8; }
    .ev-head { font-size: 11px; color: #94a3b8; margin-bottom: 2px; }
    .ev-title { font-weight: 600; color: #f8fafc; }
    .ev-detail { margin-top: 2px; white-space: pre-wrap; word-break: break-word; }
    .composer {
      background: #1e293b;
      border: 1px solid #334155;
      border-radius: 10px;
      padding: 10px;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .row { display: flex; gap: 8px; flex-wrap: wrap; }
    input, select, button {
      background: #0f172a;
      color: #f8fafc;
      border: 1px solid #475569;
      border-radius: 6px;
      padding: 8px 10px;
      font-size: 13px;
    }
    input[type="text"] { flex: 1; min-width: 180px; }
    button { cursor: pointer; font-weight: 600; }
    button:hover { background: #334155; }
    button.primary { background: #0284c7; border-color: #0284c7; }
    button.primary:hover { background: #0369a1; }
    button.danger { background: #991b1b; border-color: #b91c1c; }
    button.danger:hover { background: #7f1d1d; }
    .small-btn { padding: 6px 8px; font-size: 12px; }
  </style>
</head>
<body>
  <header>
    <div>
      <span class="title">Rede P2P — Protocolo P2P/1.0</span>
      <span id="selfInfo" class="meta">Carregando...</span>
    </div>
    <div class="row">
      <button class="small-btn" onclick="action('beacon')">Beacon UDP</button>
      <button class="small-btn" id="traceBtn" onclick="action('trace')">Trace: OFF</button>
      <button class="small-btn danger" onclick="crashNode()">Simular Queda (/crash)</button>
    </div>
  </header>

  <div class="layout">
    <aside>
      <div>
        <h3>Vizinhos (Tabela P2P)</h3>
        <div id="peersList"></div>
      </div>
      <div>
        <h3>Alterar Apelido</h3>
        <div class="row">
          <input id="nickInput" type="text" placeholder="Novo apelido" />
          <button class="small-btn" onclick="setNick()">Salvar</button>
        </div>
      </div>
      <div>
        <h3>Conectar Manual TCP</h3>
        <div class="row">
          <input id="connectInput" type="text" placeholder="127.0.0.1:5002" />
          <button class="small-btn" onclick="connectPeer()">Ligar</button>
        </div>
      </div>
    </aside>

    <main>
      <div id="feed" class="feed"></div>
      <div class="composer">
        <div class="row">
          <select id="targetSelect">
            <option value="ALL">Grupo (ALL)</option>
          </select>
          <input id="msgInput" type="text" placeholder="Digite sua mensagem..." onkeydown="if(event.key==='Enter') sendMsg()" />
          <button class="primary" onclick="sendMsg()">Enviar</button>
        </div>
        <div class="row">
          <input id="fileInput" type="file" />
          <button class="small-btn" onclick="sendFile()">Enviar Arquivo</button>
        </div>
      </div>
    </main>
  </div>

  <script>
    let lastEventId = 0;

    async function refreshState() {
      try {
        const res = await fetch('/api/state', { cache: 'no-store' });
        if (!res.ok) return;
        const data = await res.json();
        renderSelf(data.self);
        renderPeers(data.peers);
        renderEvents(data.events);
      } catch (_) {}
    }

    function renderSelf(self) {
      document.getElementById('selfInfo').textContent =
        ` — ${self.nickname} (${self.nodeId}) | TCP ${self.ip}:${self.tcpPort} | UDP ${self.udpPort} | Conexões: ${self.activeConnections}`;
      document.getElementById('traceBtn').textContent = `Trace: ${self.trace ? 'ON' : 'OFF'}`;
    }

    function renderPeers(peers) {
      const list = document.getElementById('peersList');
      const sel = document.getElementById('targetSelect');
      const prevTarget = sel.value;

      sel.innerHTML = '<option value="ALL">Grupo (ALL)</option>';
      if (!peers || peers.length === 0) {
        list.innerHTML = '<div class="meta">Nenhum vizinho detectado ainda.</div>';
      } else {
        list.innerHTML = peers.map(p => `
          <div class="peer-card">
            <div class="peer-top">
              <span>${esc(p.nickname)}</span>
              <span class="${p.tcpConnected ? 'badge-on' : 'badge-off'}">${p.tcpConnected ? 'TCP ATIVO' : 'DESCOBERTO'}</span>
            </div>
            <div class="peer-sub">${esc(p.endpoint)} · visto há ${p.lastSeenSec}s</div>
          </div>
        `).join('');

        for (const p of peers) {
          const opt = document.createElement('option');
          opt.value = p.nickname;
          opt.textContent = `Privado: ${p.nickname}`;
          sel.appendChild(opt);
        }
      }
      if ([...sel.options].some(o => o.value === prevTarget)) {
        sel.value = prevTarget;
      }
    }

    function renderEvents(events) {
      const feed = document.getElementById('feed');
      const newEvents = events.filter(e => e.id > lastEventId);
      if (newEvents.length === 0) return;

      const nearBottom = feed.scrollTop + feed.clientHeight >= feed.scrollHeight - 40;
      for (const e of newEvents) {
        lastEventId = Math.max(lastEventId, e.id);
        const div = document.createElement('div');
        div.className = `ev ${e.kind}`;
        div.innerHTML = `
          <div class="ev-head">[${esc(e.time)}] ${esc(e.kind)}</div>
          <div class="ev-title">${esc(e.title)}</div>
          <div class="ev-detail">${esc(e.detail)}</div>
        `;
        feed.appendChild(div);
      }
      if (nearBottom) {
        feed.scrollTop = feed.scrollHeight;
      }
    }

    async function sendMsg() {
      const input = document.getElementById('msgInput');
      const target = document.getElementById('targetSelect').value;
      const message = input.value.trim();
      if (!message) return;
      input.value = '';
      await fetch('/api/send', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ target, message })
      });
      refreshState();
    }

    async function sendFile() {
      const fileInput = document.getElementById('fileInput');
      const target = document.getElementById('targetSelect').value;
      if (!fileInput.files || fileInput.files.length === 0) return;
      const file = fileInput.files[0];
      const buf = await file.arrayBuffer();
      const bytes = new Uint8Array(buf);
      let bin = '';
      for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
      const base64 = btoa(bin);

      await fetch('/api/file', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ target, fileName: file.name, base64 })
      });
      fileInput.value = '';
      refreshState();
    }

    async function action(act, value = '') {
      await fetch('/api/action', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: act, value })
      });
      refreshState();
    }

    function setNick() {
      const v = document.getElementById('nickInput').value.trim();
      if (v) action('nick', v);
    }

    function connectPeer() {
      const v = document.getElementById('connectInput').value.trim();
      if (v) action('connect', v);
    }

    function crashNode() {
      action('crash');
    }

    function esc(s) {
      return String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
    }

    refreshState();
    setInterval(refreshState, 600);
  </script>
</body>
</html>
""";
}