"""
ChitChat Web Server
Serves the web UI and bridges browser WebSocket clients to LAN TCP rooms.
Also capable of hosting rooms directly from the server process.
"""
from __future__ import annotations

import asyncio
import json
import secrets
import socket
import struct
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, WebSocket, Query, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

# ── Constants (must match main.py) ────────────────
UDP_PORT       = 54321
TCP_BASE_PORT  = 54322
BROADCAST_ADDR = "255.255.255.255"
DISCOVERY_INT  = 3

MSG_TYPE_JOIN    = "JOIN"
MSG_TYPE_LEAVE   = "LEAVE"
MSG_TYPE_KICK    = "KICK"
MSG_TYPE_CLOSE   = "CLOSE"
MSG_TYPE_MEMBERS = "MEMBERS"

BASE_DIR     = Path(__file__).parent
PUBLIC_DIR   = BASE_DIR / "public"
FONT_DIR     = BASE_DIR.parent / "app" / "public" / "font"
DOWNLOAD_DIR = BASE_DIR / "downloads"
DOWNLOAD_DIR.mkdir(exist_ok=True)

# ── Utilities ─────────────────────────────────────

def _ts() -> str:
    return datetime.now().strftime("%H:%M")

def _get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"

def _send_framed(sock: socket.socket, data: dict) -> None:
    raw = json.dumps(data).encode("utf-8")
    sock.sendall(struct.pack("!I", len(raw)) + raw)

def _recvall(sock: socket.socket, n: int) -> bytes | None:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf += chunk
    return buf

def _recv_framed(sock: socket.socket) -> dict | None:
    try:
        hdr = _recvall(sock, 4)
        if not hdr:
            return None
        length = struct.unpack("!I", hdr)[0]
        raw    = _recvall(sock, length)
        if not raw:
            return None
        return json.loads(raw.decode("utf-8"))
    except Exception:
        return None


# ── RoomServer (mirrored from main.py, no GUI) ────

class RoomServer:
    def __init__(self, room_name: str, host_name: str, port: int):
        self.room_name = room_name
        self.host_name = host_name
        self.port      = port
        self.clients: dict = {}   # addr -> {sock, name}
        self.lock      = threading.Lock()
        self.running   = False
        self._sock     = None

    def start(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("0.0.0.0", self.port))
        self._sock.listen(16)
        self.running = True
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def _accept_loop(self):
        while self.running:
            try:
                conn, addr = self._sock.accept()
                threading.Thread(target=self._handle_client,
                                 args=(conn, addr), daemon=True).start()
            except Exception:
                break

    def _handle_client(self, conn: socket.socket, addr):
        peer = f"User@{addr[0]}"
        with self.lock:
            self.clients[addr] = {"sock": conn, "name": peer}
        try:
            while self.running:
                msg = _recv_framed(conn)
                if msg is None:
                    break
                t = msg.get("type")
                if t == MSG_TYPE_JOIN:
                    peer = msg.get("name", peer)
                    with self.lock:
                        self.clients[addr]["name"] = peer
                    self._broadcast(msg, exclude=addr)
                    self._send_members()
                elif t in ("TEXT", "FILE", "IMAGE", "RENAME"):
                    self._broadcast(msg, exclude=addr)
                elif t == MSG_TYPE_LEAVE:
                    break
        except Exception:
            pass
        finally:
            self._remove_client(addr, peer)

    def _remove_client(self, addr, name):
        with self.lock:
            self.clients.pop(addr, None)
        self._broadcast({"type": MSG_TYPE_LEAVE, "name": name, "ts": _ts()})
        self._send_members()

    def _broadcast(self, msg: dict, exclude=None):
        dead = []
        with self.lock:
            targets = list(self.clients.items())
        for addr, info in targets:
            if addr == exclude:
                continue
            try:
                _send_framed(info["sock"], msg)
            except Exception:
                dead.append(addr)
        for addr in dead:
            with self.lock:
                self.clients.pop(addr, None)

    def _send_members(self):
        with self.lock:
            names = [v["name"] for v in self.clients.values()]
        names.insert(0, self.host_name + " (host)")
        self._broadcast({"type": MSG_TYPE_MEMBERS, "members": names})

    def kick(self, member_name: str):
        with self.lock:
            targets = [(a, i) for a, i in self.clients.items()
                       if i["name"] == member_name]
        for addr, info in targets:
            try:
                _send_framed(info["sock"],
                             {"type": MSG_TYPE_KICK, "reason": "Kicked by host"})
                info["sock"].close()
            except Exception:
                pass
            with self.lock:
                self.clients.pop(addr, None)
        self._send_members()

    def get_members(self) -> list[str]:
        with self.lock:
            return [v["name"] for v in self.clients.values()]

    def close(self):
        self.running = False
        self._broadcast({"type": MSG_TYPE_CLOSE,
                         "name": self.host_name, "ts": _ts()})
        with self.lock:
            for info in self.clients.values():
                try:
                    info["sock"].close()
                except Exception:
                    pass
            self.clients.clear()
        try:
            self._sock.close()
        except Exception:
            pass


# ── UDP listener (discover rooms on LAN) ──────────
_rooms: dict[str, dict] = {}
_rooms_lock = threading.Lock()


def _udp_listener():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("", UDP_PORT))
    sock.settimeout(1)
    while True:
        try:
            data, addr = sock.recvfrom(1024)
            info = json.loads(data.decode())
            info["ip"]   = addr[0]
            info["seen"] = time.time()
            key = f"{addr[0]}:{info.get('port', TCP_BASE_PORT)}"
            with _rooms_lock:
                _rooms[key] = info
        except socket.timeout:
            now = time.time()
            with _rooms_lock:
                stale = [k for k, v in _rooms.items()
                         if now - v.get("seen", now) > 10]
                for k in stale:
                    _rooms.pop(k, None)
        except Exception:
            pass


# ── UDP broadcaster (advertise server-hosted rooms)
_broadcast_rooms: dict[str, dict] = {}
_broadcast_lock = threading.Lock()


def _udp_broadcaster():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    while True:
        with _broadcast_lock:
            rooms = list(_broadcast_rooms.values())
        for info in rooms:
            try:
                data = dict(info)
                data["seen"] = time.time()
                sock.sendto(json.dumps(data).encode(),
                            (BROADCAST_ADDR, UDP_PORT))
            except Exception:
                pass
        time.sleep(DISCOVERY_INT)


threading.Thread(target=_udp_listener,  daemon=True).start()
threading.Thread(target=_udp_broadcaster, daemon=True).start()


# ── Hosted rooms state ────────────────────────────
_hosted_rooms: dict[str, dict[str, Any]] = {}
_hosted_lock = threading.Lock()


# ── Pydantic models ───────────────────────────────

class CreateRoomBody(BaseModel):
    room_name: str
    host_name: str

class UpdateRoomBody(BaseModel):
    key: str
    token: str
    room_name: str
    host_name: str | None = None

class KickBody(BaseModel):
    key: str
    token: str
    member_name: str


# ── FastAPI ───────────────────────────────────────
app = FastAPI(title="ChitChat Web")


@app.get("/api/rooms")
def api_rooms():
    with _rooms_lock:
        return list(_rooms.values())


@app.post("/api/rooms")
def create_room(body: CreateRoomBody):
    # Pick an unused port
    with _hosted_lock:
        used = {v["port"] for v in _hosted_rooms.values()}
    port = next((p for p in range(TCP_BASE_PORT, TCP_BASE_PORT + 20)
                 if p not in used), None)
    if port is None:
        raise HTTPException(503, "ไม่มีพอร์ตว่าง")

    srv = RoomServer(body.room_name, body.host_name, port)
    try:
        srv.start()
    except Exception as e:
        raise HTTPException(500, f"สร้างห้องไม่ได้: {e}")

    ip         = _get_local_ip()
    token      = secrets.token_hex(16)
    key        = f"{ip}:{port}"
    room_info  = {
        "room_name": body.room_name,
        "host_name": body.host_name,
        "ip":   ip,
        "port": port,
        "seen": time.time(),
    }

    with _hosted_lock:
        _hosted_rooms[key] = {"server": srv, "host_token": token,
                               "room_info": room_info, "port": port}
    with _broadcast_lock:
        _broadcast_rooms[key] = room_info
    with _rooms_lock:
        _rooms[key] = dict(room_info)

    return {"key": key, "host_token": token,
            "room_name": body.room_name, "ip": ip, "port": port}


@app.patch("/api/rooms")
def update_room(body: UpdateRoomBody):
    with _hosted_lock:
        room = _hosted_rooms.get(body.key)
    if not room or room["host_token"] != body.token:
        raise HTTPException(403, "à¹„à¸¡à¹ˆà¹„à¸”à¹‰à¸£à¸±à¸šà¸­à¸™à¸¸à¸à¸²à¸•")

    new_room_name = body.room_name.strip()
    new_host_name = (body.host_name or room["room_info"]["host_name"]).strip()
    if not new_room_name:
        raise HTTPException(400, "Room name is required")
    if not new_host_name:
        raise HTTPException(400, "Host name is required")

    srv = room["server"]
    srv.room_name = new_room_name
    srv.host_name = new_host_name
    room["room_info"]["room_name"] = new_room_name
    room["room_info"]["host_name"] = new_host_name
    room["room_info"]["seen"] = time.time()

    with _broadcast_lock:
        _broadcast_rooms[body.key] = dict(room["room_info"])
    with _rooms_lock:
        _rooms[body.key] = dict(room["room_info"])

    srv._send_members()
    return {"ok": True, "room": dict(room["room_info"])}


@app.delete("/api/rooms")
def close_room(key: str = Query(...), token: str = Query(...)):
    with _hosted_lock:
        room = _hosted_rooms.get(key)
    if not room or room["host_token"] != token:
        raise HTTPException(403, "ไม่ได้รับอนุญาต")

    room["server"].close()
    with _hosted_lock:
        _hosted_rooms.pop(key, None)
    with _broadcast_lock:
        _broadcast_rooms.pop(key, None)
    with _rooms_lock:
        _rooms.pop(key, None)
    return {"ok": True}


@app.post("/api/rooms/kick")
def kick_member(body: KickBody):
    with _hosted_lock:
        room = _hosted_rooms.get(body.key)
    if not room or room["host_token"] != body.token:
        raise HTTPException(403, "ไม่ได้รับอนุญาต")
    room["server"].kick(body.member_name)
    return {"ok": True}


@app.get("/api/rooms/members")
def get_members(key: str = Query(...), token: str = Query(...)):
    with _hosted_lock:
        room = _hosted_rooms.get(key)
    if not room or room["host_token"] != token:
        raise HTTPException(403, "ไม่ได้รับอนุญาต")
    members = room["server"].get_members()
    return members


@app.get("/download/{filename}")
def download(filename: str):
    path = (DOWNLOAD_DIR / filename).resolve()
    if not str(path).startswith(str(DOWNLOAD_DIR.resolve())):
        raise HTTPException(400)
    if not path.exists():
        raise HTTPException(404, "ไม่พบไฟล์")
    return FileResponse(path, filename=filename,
                        media_type="application/octet-stream")


@app.websocket("/ws/room")
async def ws_room(
    ws:   WebSocket,
    ip:   str = Query(...),
    port: int = Query(TCP_BASE_PORT),
    name: str = Query("WebUser"),
):
    await ws.accept()
    loop = asyncio.get_event_loop()

    tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        tcp.settimeout(5)
        tcp.connect((ip, port))
        tcp.settimeout(None)
    except Exception as e:
        await ws.send_json({"type": "ERROR", "message": f"เชื่อมต่อไม่ได้: {e}"})
        await ws.close()
        tcp.close()
        return

    await loop.run_in_executor(
        None, _send_framed, tcp,
        {"type": MSG_TYPE_JOIN, "name": name, "ts": _ts()}
    )

    async def tcp_to_ws():
        while True:
            msg = await loop.run_in_executor(None, _recv_framed, tcp)
            if msg is None:
                break
            try:
                await ws.send_json(msg)
            except Exception:
                break

    async def ws_to_tcp():
        try:
            while True:
                data = await ws.receive_json()
                await loop.run_in_executor(None, _send_framed, tcp, data)
        except Exception:
            pass

    t1 = asyncio.create_task(tcp_to_ws())
    t2 = asyncio.create_task(ws_to_tcp())
    await asyncio.wait({t1, t2}, return_when=asyncio.FIRST_COMPLETED)
    for t in (t1, t2):
        t.cancel()

    try:
        _send_framed(tcp, {"type": MSG_TYPE_LEAVE, "name": name, "ts": _ts()})
    except Exception:
        pass
    tcp.close()
    try:
        await ws.close()
    except Exception:
        pass


# Fonts shared from app/ — must come before the catch-all
app.mount("/font", StaticFiles(directory=str(FONT_DIR)), name="fonts")
app.mount("/", StaticFiles(directory=str(PUBLIC_DIR), html=True), name="static")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, reload=False)
