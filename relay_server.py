#!/usr/bin/env python3
"""Snow Man central relay server (stdlib only, no dependencies).

Clients connect OUTBOUND via WebSocket (works through mobile NAT when this
server is hosted at a public address). Rooms are joined by 6-digit code only.
The server only relays validated game messages between the 2 players in a
room; game logic stays host-authoritative in the clients.

Run:  python3 relay_server.py [port]     (default 24565, env PORT overrides)
Health: GET /health -> 200 "ok"
"""
import base64, hashlib, json, os, random, socket, struct, sys, threading, time

PORT = int(os.environ.get("PORT", sys.argv[1] if len(sys.argv) > 1 else 24565))
MAX_MSG = 65536
MAX_ROOMS = 500
RATE_LIMIT = 90          # messages per second per client
IDLE_TIMEOUT = 180       # seconds without any message -> disconnect
ALLOWED_MSGS = {
    "net_register", "net_chat", "net_friend_request", "net_friend_accept",
    "net_invite", "net_start_match", "net_revive", "net_coop_counts",
    "net_i_died", "net_round_reset", "net_match_result", "net_rematch_request",
    "net_hit_host", "net_apply_damage", "net_sync", "net_shoot_visual",
    "net_zombie_hit", "net_zombie_state", "net_zombies_snapshot",
}
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

rooms = {}          # code -> {"host": Client, "guest": Client|None, "mode": str}
rooms_lock = threading.Lock()


class Client:
    def __init__(self, conn, addr):
        self.conn = conn
        self.addr = addr
        self.code = None
        self.role = None        # "host" (virtual id 1) or "guest" (virtual id 2)
        self.name = ""
        self.profile_id = ""
        self.send_lock = threading.Lock()
        self.msg_times = []
        self.last_seen = time.time()
        self.alive = True

    def send(self, obj):
        data = json.dumps(obj, separators=(",", ":")).encode()
        frame = bytearray([0x81])
        n = len(data)
        if n < 126:
            frame.append(n)
        elif n < 65536:
            frame.append(126); frame += struct.pack(">H", n)
        else:
            frame.append(127); frame += struct.pack(">Q", n)
        frame += data
        with self.send_lock:
            try:
                self.conn.sendall(bytes(frame))
            except OSError:
                self.alive = False

    def peer(self):
        with rooms_lock:
            room = rooms.get(self.code or "")
            if not room:
                return None
            return room["guest"] if self.role == "host" else room["host"]


def recv_exact(conn, n):
    buf = b""
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("closed")
        buf += chunk
    return buf


def read_frame(conn):
    """Returns (opcode, payload bytes). Handles masking; no fragmentation
    beyond joining continuation frames."""
    payload = b""
    opcode = None
    while True:
        head = recv_exact(conn, 2)
        fin = head[0] & 0x80
        op = head[0] & 0x0F
        masked = head[1] & 0x80
        length = head[1] & 0x7F
        if length == 126:
            length = struct.unpack(">H", recv_exact(conn, 2))[0]
        elif length == 127:
            length = struct.unpack(">Q", recv_exact(conn, 8))[0]
        if length > MAX_MSG:
            raise ConnectionError("message too large")
        mask = recv_exact(conn, 4) if masked else b""
        data = recv_exact(conn, length) if length else b""
        if masked:
            data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        if op in (0x9, 0xA, 0x8):       # ping / pong / close: return at once
            return op, data
        if opcode is None:
            opcode = op
        payload += data
        if fin:
            return opcode, payload


def send_pong(client, data):
    frame = bytearray([0x8A, len(data)]) + data
    with client.send_lock:
        try:
            client.conn.sendall(bytes(frame))
        except OSError:
            client.alive = False


def cleanup(client):
    peer = None
    with rooms_lock:
        room = rooms.get(client.code or "")
        if room:
            peer = room["guest"] if client.role == "host" else room["host"]
            if client.role == "host":
                del rooms[client.code]
            else:
                room["guest"] = None
    if peer is not None:
        peer.send({"t": "peer_left"})
    client.alive = False
    try:
        client.conn.close()
    except OSError:
        pass


def handle_message(client, msg):
    t = msg.get("t")
    if t == "create":
        mode = msg.get("mode") if msg.get("mode") in ("fight", "coop") else "fight"
        client.name = str(msg.get("name", ""))[:24]
        client.profile_id = str(msg.get("id", ""))[:24]
        with rooms_lock:
            if len(rooms) >= MAX_ROOMS:
                client.send({"t": "error", "msg": "Server busy, try again"})
                return
            for _ in range(100):
                code = "%06d" % random.randint(100000, 999999)
                if code not in rooms:
                    break
            rooms[code] = {"host": client, "guest": None, "mode": mode}
        client.code, client.role = code, "host"
        client.send({"t": "created", "code": code, "mode": mode})
    elif t == "join":
        code = str(msg.get("code", "")).strip()
        client.name = str(msg.get("name", ""))[:24]
        client.profile_id = str(msg.get("id", ""))[:24]
        if len(code) != 6 or not code.isdigit():
            client.send({"t": "error", "msg": "Write the 6-digit room code"})
            return
        with rooms_lock:
            room = rooms.get(code)
            if room is None:
                client.send({"t": "error", "msg": "Room not found - check code"})
                return
            if room["guest"] is not None:
                client.send({"t": "error", "msg": "Room is full"})
                return
            room["guest"] = client
            mode = room["mode"]
            host = room["host"]
        client.code, client.role = code, "guest"
        client.send({"t": "joined", "code": code, "mode": mode})
        host.send({"t": "peer_joined", "name": client.name, "id": client.profile_id})
        client.send({"t": "peer_joined", "name": host.name, "id": host.profile_id})
    elif t == "msg":
        name = msg.get("name")
        args = msg.get("args", [])
        if name not in ALLOWED_MSGS or not isinstance(args, list) or len(args) > 8:
            return
        peer = client.peer()
        if peer is not None:
            peer.send({"t": "msg", "name": name, "args": args,
                       "from": 1 if client.role == "host" else 2})
    elif t == "leave":
        cleanup(client)


def serve_client(conn, addr):
    client = Client(conn, addr)
    try:
        conn.settimeout(IDLE_TIMEOUT)
        # --- HTTP handshake / health ---
        req = b""
        while b"\r\n\r\n" not in req and len(req) < 16384:
            chunk = conn.recv(4096)
            if not chunk:
                return
            req += chunk
        head = req.decode("latin1")
        if "upgrade: websocket" not in head.lower():
            body = b"ok" if "/health" in head.split("\r\n")[0] else b"Snow Man relay"
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
                         b"Content-Length: %d\r\nConnection: close\r\n\r\n" % len(body) + body)
            return
        key = ""
        for line in head.split("\r\n"):
            if line.lower().startswith("sec-websocket-key:"):
                key = line.split(":", 1)[1].strip()
        accept = base64.b64encode(
            hashlib.sha1((key + GUID).encode()).digest()).decode()
        conn.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                      "Connection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n"
                      % accept).encode())
        # --- message loop ---
        while client.alive:
            op, data = read_frame(conn)
            client.last_seen = time.time()
            if op == 0x8:
                break
            if op == 0x9:
                send_pong(client, data)
                continue
            if op != 0x1:
                continue
            now = time.time()
            client.msg_times = [x for x in client.msg_times if now - x < 1.0]
            client.msg_times.append(now)
            if len(client.msg_times) > RATE_LIMIT:
                continue
            try:
                msg = json.loads(data.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                continue
            if isinstance(msg, dict):
                handle_message(client, msg)
    except (ConnectionError, OSError, socket.timeout):
        pass
    finally:
        cleanup(client)


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", PORT))
    srv.listen(128)
    print("Snow Man relay listening on port", PORT, flush=True)
    while True:
        conn, addr = srv.accept()
        threading.Thread(target=serve_client, args=(conn, addr), daemon=True).start()


if __name__ == "__main__":
    main()
