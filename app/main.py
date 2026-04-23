"""
ChitChat - LAN Messenger
Always-on-top floating chat window for local network communication.
Supports rooms, text, images, and file sharing.
"""

import tkinter as tk
from tkinter import ttk, filedialog, messagebox, scrolledtext
import socket
import threading
import json
import os
import struct
import base64
import time
import hashlib
from datetime import datetime
from pathlib import Path
import sys
import io

try:
    from PIL import Image, ImageTk, ImageDraw
    _PIL_OK = True
except ImportError:
    _PIL_OK = False

try:
    import pystray
    _TRAY_OK = True
except ImportError:
    _TRAY_OK = False

# ─────────────────────────────────────────────
#  CONSTANTS
# ─────────────────────────────────────────────
UDP_PORT        = 54321
TCP_BASE_PORT   = 54322
BROADCAST_ADDR  = "255.255.255.255"
BUFFER_SIZE     = 65536
DISCOVERY_INTERVAL = 3
MAX_FILE_SIZE   = 50 * 1024 * 1024  # 50 MB

MSG_TYPE_TEXT   = "TEXT"
MSG_TYPE_FILE   = "FILE"
MSG_TYPE_IMAGE  = "IMAGE"
MSG_TYPE_JOIN   = "JOIN"
MSG_TYPE_LEAVE  = "LEAVE"
MSG_TYPE_KICK   = "KICK"
MSG_TYPE_CLOSE  = "CLOSE"
MSG_TYPE_RENAME = "RENAME"
MSG_TYPE_MEMBERS= "MEMBERS"
MSG_TYPE_PING   = "PING"

def _load_fonts():
    """Register local Kanit TTF files with Windows GDI so tkinter can use them."""
    import ctypes
    font_dir = Path(__file__).parent / "public" / "font" / "Kanit"
    try:
        for ttf in font_dir.glob("*.ttf"):
            ctypes.windll.gdi32.AddFontResourceExW(str(ttf), 0x10, 0)
    except Exception:
        pass

# ─────────────────────────────────────────────
#  COLORS / THEME  (light)
# ─────────────────────────────────────────────
C = {
    "bg":       "#f7f8fa",
    "surface":  "#ffffff",
    "border":   "#e2e8f0",
    "accent":   "#2563eb",
    "accent2":  "#7c3aed",
    "muted":    "#94a3b8",
    "text":     "#0f172a",
    "subtext":  "#64748b",
    "green":    "#16a34a",
    "red":      "#ef4444",
    "yellow":   "#f59e0b",
    "host":     "#f97316",
}

FONT        = "Kanit"
FONT_MONO   = "Kanit"

# ─────────────────────────────────────────────
#  UTILITIES
# ─────────────────────────────────────────────

def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"

def send_framed(sock, data: dict):
    """Send length-prefixed JSON frame."""
    raw = json.dumps(data).encode("utf-8")
    sock.sendall(struct.pack("!I", len(raw)) + raw)

def recv_framed(sock) -> dict | None:
    """Receive length-prefixed JSON frame."""
    try:
        header = _recvall(sock, 4)
        if not header:
            return None
        length = struct.unpack("!I", header)[0]
        raw = _recvall(sock, length)
        if not raw:
            return None
        return json.loads(raw.decode("utf-8"))
    except Exception:
        return None

def _recvall(sock, n: int) -> bytes | None:
    data = b""
    while len(data) < n:
        try:
            chunk = sock.recv(n - len(data))
        except Exception:
            return None
        if not chunk:
            return None
        data += chunk
    return data

def ts():
    return datetime.now().strftime("%H:%M")


# ─────────────────────────────────────────────
#  ROOM SERVER  (host side)
# ─────────────────────────────────────────────

class RoomServer:
    def __init__(self, room_name: str, host_name: str, port: int, on_event):
        self.room_name  = room_name
        self.host_name  = host_name
        self.port       = port
        self.on_event   = on_event
        self.clients    = {}
        self.lock       = threading.Lock()
        self.running    = False
        self._sock      = None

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
        peer_name = f"User@{addr[0]}"
        with self.lock:
            self.clients[addr] = {"sock": conn, "name": peer_name}
        try:
            while self.running:
                msg = recv_framed(conn)
                if msg is None:
                    break
                if msg.get("type") == MSG_TYPE_JOIN:
                    peer_name = msg.get("name", peer_name)
                    with self.lock:
                        self.clients[addr]["name"] = peer_name
                    self._broadcast(msg, exclude=addr)
                    self._send_members()
                    self.on_event(msg)
                elif msg.get("type") == MSG_TYPE_RENAME:
                    old = peer_name
                    peer_name = msg.get("name", peer_name)
                    with self.lock:
                        self.clients[addr]["name"] = peer_name
                    self._broadcast(msg, exclude=addr)
                    self.on_event(msg)
                elif msg.get("type") in (MSG_TYPE_TEXT, MSG_TYPE_FILE, MSG_TYPE_IMAGE):
                    self._broadcast(msg, exclude=addr)
                    self.on_event(msg)
                elif msg.get("type") == MSG_TYPE_PING:
                    pass
        except Exception:
            pass
        finally:
            self._remove_client(addr, peer_name)

    def _remove_client(self, addr, name):
        with self.lock:
            self.clients.pop(addr, None)
        leave_msg = {"type": MSG_TYPE_LEAVE, "name": name, "ts": ts()}
        self._broadcast(leave_msg)
        self._send_members()
        self.on_event(leave_msg)

    def _broadcast(self, msg: dict, exclude=None):
        dead = []
        with self.lock:
            targets = list(self.clients.items())
        for addr, info in targets:
            if addr == exclude:
                continue
            try:
                send_framed(info["sock"], msg)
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
        self.on_event({"type": MSG_TYPE_MEMBERS, "members": names})

    def kick(self, member_name: str):
        with self.lock:
            targets = [(a, i) for a, i in self.clients.items()
                       if i["name"] == member_name]
        for addr, info in targets:
            try:
                send_framed(info["sock"], {"type": MSG_TYPE_KICK,
                                           "reason": "Kicked by host"})
                info["sock"].close()
            except Exception:
                pass
            self._remove_client(addr, member_name)

    def broadcast_from_host(self, msg: dict):
        self._broadcast(msg)

    def close(self):
        self.running = False
        msg = {"type": MSG_TYPE_CLOSE, "name": self.host_name, "ts": ts()}
        self._broadcast(msg)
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


# ─────────────────────────────────────────────
#  ROOM CLIENT  (joiner side)
# ─────────────────────────────────────────────

class RoomClient:
    def __init__(self, host_ip: str, port: int, my_name: str, on_event):
        self.host_ip    = host_ip
        self.port       = port
        self.my_name    = my_name
        self.on_event   = on_event
        self._sock      = None
        self.connected  = False

    def connect(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.settimeout(5)
        self._sock.connect((self.host_ip, self.port))
        self._sock.settimeout(None)
        self.connected = True
        send_framed(self._sock, {"type": MSG_TYPE_JOIN,
                                  "name": self.my_name, "ts": ts()})
        threading.Thread(target=self._recv_loop, daemon=True).start()

    def _recv_loop(self):
        while self.connected:
            msg = recv_framed(self._sock)
            if msg is None:
                self.connected = False
                self.on_event({"type": MSG_TYPE_CLOSE,
                               "name": "server", "ts": ts()})
                break
            self.on_event(msg)

    def send(self, msg: dict):
        if self.connected:
            try:
                send_framed(self._sock, msg)
            except Exception:
                self.connected = False

    def rename(self, new_name: str):
        self.my_name = new_name
        self.send({"type": MSG_TYPE_RENAME, "name": new_name, "ts": ts()})

    def disconnect(self):
        self.connected = False
        try:
            send_framed(self._sock, {"type": MSG_TYPE_LEAVE,
                                     "name": self.my_name, "ts": ts()})
            self._sock.close()
        except Exception:
            pass


# ─────────────────────────────────────────────
#  UDP DISCOVERY
# ─────────────────────────────────────────────

class Discovery:
    """Broadcasts room info and listens for rooms on the LAN."""

    def __init__(self, on_room_found):
        self.on_room_found = on_room_found
        self._rooms   = {}
        self._running = False
        self._broadcast_info = None

    def start_listening(self):
        self._running = True
        threading.Thread(target=self._listen, daemon=True).start()

    def start_broadcasting(self, room_info: dict):
        self._broadcast_info = room_info
        threading.Thread(target=self._broadcast_loop, daemon=True).start()

    def stop_broadcasting(self):
        self._broadcast_info = None

    def _listen(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("", UDP_PORT))
        sock.settimeout(1)
        while self._running:
            try:
                data, addr = sock.recvfrom(1024)
                info = json.loads(data.decode())
                info["ip"] = addr[0]
                key = f"{addr[0]}:{info.get('port')}"
                if key not in self._rooms or self._rooms[key] != info:
                    self._rooms[key] = info
                    self.on_room_found(list(self._rooms.values()))
            except socket.timeout:
                now = time.time()
                stale = [k for k, v in self._rooms.items()
                         if now - v.get("seen", now) > 8]
                for k in stale:
                    self._rooms.pop(k, None)
                if stale:
                    self.on_room_found(list(self._rooms.values()))
            except Exception:
                pass

    def _broadcast_loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        while self._broadcast_info is not None:
            try:
                info = dict(self._broadcast_info)
                info["seen"] = time.time()
                sock.sendto(json.dumps(info).encode(),
                            (BROADCAST_ADDR, UDP_PORT))
            except Exception:
                pass
            time.sleep(DISCOVERY_INTERVAL)
        sock.close()


# ─────────────────────────────────────────────
#  MAIN APP  (GUI)
# ─────────────────────────────────────────────

class ChitChat(tk.Tk):
    def __init__(self):
        super().__init__()

        self.my_name    = f"User_{get_local_ip().split('.')[-1]}"
        self.my_ip      = get_local_ip()
        self.server     = None
        self.client     = None
        self.in_room    = False
        self.is_host    = False
        self.members    = []
        self._known_rooms: list = []
        self._photo_refs: list = []
        self._config_path = Path.home() / ".chitchat_config.json"
        self.save_dir   = self._load_save_dir()

        self._build_window()
        self._build_ui()

        self.discovery = Discovery(self._on_rooms_updated)
        self.discovery.start_listening()

        self._tray_icon = None
        self._ping_timer = None
        self._refresh_rooms_periodically()
        self._setup_tray()

    # ── Window setup ──────────────────────────

    def _build_window(self):
        self.title("ChitChat")
        self.geometry("370x590+80+80")
        self.minsize(320, 480)
        self.configure(bg=C["border"])
        self.wm_attributes("-topmost", True)
        self.wm_attributes("-alpha", 0.98)
        self.overrideredirect(True)
        self._drag_start = None
        self.bind("<Map>", lambda e: self.wm_attributes("-topmost", True))

    # ── UI Construction ───────────────────────

    def _build_ui(self):
        self._build_titlebar()
        self.main_frame = tk.Frame(self, bg=C["bg"])
        self.main_frame.pack(fill="both", expand=True, padx=1, pady=(0, 1))
        self._show_lobby()

    def _build_titlebar(self):
        bar = tk.Frame(self, bg=C["surface"], height=36, cursor="fleur")
        bar.pack(fill="x", padx=1, pady=(1, 0))
        bar.pack_propagate(False)

        # bottom border line on titlebar
        sep = tk.Frame(bar, bg=C["border"], height=1)
        sep.place(relx=0, rely=1.0, anchor="sw", relwidth=1.0)

        dot_frame = tk.Frame(bar, bg=C["surface"])
        dot_frame.pack(side="left", padx=10)
        for color, cmd in [(C["red"], self._quit_app),
                           (C["yellow"], self._hide_window),
                           (C["green"], None)]:
            b = tk.Label(dot_frame, text="●", fg=color, bg=C["surface"],
                         cursor="hand2", font=(FONT, 11))
            b.pack(side="left", padx=2)
            if cmd:
                b.bind("<Button-1>", lambda e, c=cmd: c())

        title = tk.Label(bar, text="ChitChat", fg=C["text"],
                         bg=C["surface"],
                         font=(FONT, 11, "bold"))
        title.pack(side="left", padx=6)

        self._status_dot = tk.Label(bar, text="●", fg=C["border"],
                                    bg=C["surface"], font=(FONT, 9))
        self._status_dot.pack(side="right", padx=(0, 10))

        self._opacity_var = tk.DoubleVar(value=0.98)
        opacity_slider = ttk.Scale(
            bar, from_=0.25, to=1.0,
            orient="horizontal", length=64,
            variable=self._opacity_var,
            command=lambda v: self.wm_attributes("-alpha", float(v))
        )
        opacity_slider.pack(side="right", padx=(0, 4))
        tk.Label(bar, text="◑", fg=C["muted"], bg=C["surface"],
                 font=(FONT, 9)).pack(side="right")

        for widget in (bar, title):
            widget.bind("<ButtonPress-1>", self._drag_start_fn)
            widget.bind("<B1-Motion>", self._drag_motion)

    def _drag_start_fn(self, e):
        self._drag_start = (e.x_root - self.winfo_x(),
                            e.y_root - self.winfo_y())

    def _drag_motion(self, e):
        if self._drag_start:
            x = e.x_root - self._drag_start[0]
            y = e.y_root - self._drag_start[1]
            self.geometry(f"+{x}+{y}")

    def _hide_window(self):
        self.withdraw()

    def _show_window(self):
        self.deiconify()
        self.wm_attributes("-topmost", True)
        self.lift()
        self.focus_force()

    def _quit_app(self, *_):
        if hasattr(self, "_tray_icon") and self._tray_icon:
            self._tray_icon.stop()
        self.destroy()

    def _setup_tray(self):
        if not (_PIL_OK and _TRAY_OK):
            return

        size = 64
        img = Image.new("RGBA", (size, size), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        draw.ellipse([2, 2, size - 2, size - 2], fill="#2563eb")
        draw.ellipse([18, 16, 30, 28], fill="white")
        draw.ellipse([34, 16, 46, 28], fill="white")
        draw.ellipse([10, 34, 54, 52], fill="white", outline="white")

        menu = pystray.Menu(
            pystray.MenuItem("แสดง / ซ่อน", self._tray_toggle, default=True),
            pystray.Menu.SEPARATOR,
            pystray.MenuItem("ออกจากโปรแกรม", self._quit_app),
        )
        self._tray_icon = pystray.Icon("ChitChat", img, "ChitChat", menu)
        threading.Thread(target=self._tray_icon.run, daemon=True).start()

    def _tray_toggle(self, *_):
        if self.winfo_viewable():
            self.after(0, self._hide_window)
        else:
            self.after(0, self._show_window)

    # ── LOBBY ─────────────────────────────────

    def _show_lobby(self):
        self._clear_main()

        # My name row
        name_row = tk.Frame(self.main_frame, bg=C["bg"])
        name_row.pack(fill="x", padx=14, pady=(14, 6))
        tk.Label(name_row, text="ชื่อของฉัน", fg=C["muted"], bg=C["bg"],
                 font=(FONT, 9)).pack(side="left")
        self._name_var = tk.StringVar(value=self.my_name)
        name_entry = tk.Entry(name_row, textvariable=self._name_var,
                              bg=C["surface"], fg=C["accent"],
                              insertbackground=C["accent"],
                              relief="flat", bd=0,
                              font=(FONT, 12), width=16,
                              highlightthickness=1,
                              highlightbackground=C["border"],
                              highlightcolor=C["accent"])
        name_entry.pack(side="left", padx=8, ipady=3)
        tk.Button(name_row, text="เปลียนชื่อ", fg=C["green"], bg=C["bg"],
                  relief="flat", cursor="hand2",
                  activebackground=C["bg"], activeforeground=C["green"],
                  font=(FONT, 12),
                  command=self._apply_name).pack(side="left")

        sep = tk.Frame(self.main_frame, bg=C["border"], height=1)
        sep.pack(fill="x", padx=14, pady=4)

        # Create room card
        create_frame = tk.Frame(self.main_frame, bg=C["surface"],
                                highlightthickness=1,
                                highlightbackground=C["border"])
        create_frame.pack(fill="x", padx=14, pady=6)
        tk.Label(create_frame, text="สร้างห้องใหม่", fg=C["subtext"],
                 bg=C["surface"], font=(FONT, 9)).pack(anchor="w",
                 padx=10, pady=(8, 2))
        row = tk.Frame(create_frame, bg=C["surface"])
        row.pack(fill="x", padx=10, pady=(0, 10))
        self._room_name_var = tk.StringVar(value="room-" + self.my_ip.split(".")[-1])
        rn = tk.Entry(row, textvariable=self._room_name_var,
                      bg=C["bg"], fg=C["text"],
                      insertbackground=C["text"],
                      relief="flat", font=(FONT, 11), width=16,
                      highlightthickness=1,
                      highlightbackground=C["border"],
                      highlightcolor=C["accent"])
        rn.pack(side="left", ipady=4, padx=(0, 8))
        tk.Button(row, text="สร้าง  →", fg=C["surface"], bg=C["accent"],
                  relief="flat", cursor="hand2",
                  activebackground=C["accent"], activeforeground=C["surface"],
                  font=(FONT, 10, "bold"),
                  command=self._create_room,
                  padx=10, pady=4).pack(side="left")

        sep2 = tk.Frame(self.main_frame, bg=C["border"], height=1)
        sep2.pack(fill="x", padx=14, pady=4)

        # Room list header
        list_hdr = tk.Frame(self.main_frame, bg=C["bg"])
        list_hdr.pack(fill="x", padx=16, pady=(4, 2))
        tk.Label(list_hdr, text="ห้องในเครือข่าย",
                 fg=C["muted"], bg=C["bg"],
                 font=(FONT, 9)).pack(side="left")
        tk.Button(list_hdr, text="↻", fg=C["accent"], bg=C["bg"],
                  relief="flat", cursor="hand2",
                  activebackground=C["bg"], activeforeground=C["accent"],
                  font=(FONT, 11),
                  command=self._force_refresh_rooms
                  ).pack(side="right")

        list_outer = tk.Frame(self.main_frame, bg=C["bg"])
        list_outer.pack(fill="both", expand=True, padx=14, pady=(0, 4))

        canvas = tk.Canvas(list_outer, bg=C["bg"], highlightthickness=0)
        vsb = tk.Scrollbar(list_outer, orient="vertical",
                           command=canvas.yview)
        canvas.configure(yscrollcommand=vsb.set)
        vsb.pack(side="right", fill="y")
        canvas.pack(side="left", fill="both", expand=True)

        self._room_list_frame = tk.Frame(canvas, bg=C["bg"])
        self._room_list_window = canvas.create_window(
            (0, 0), window=self._room_list_frame, anchor="nw")

        def on_configure(e):
            canvas.configure(scrollregion=canvas.bbox("all"))
            canvas.itemconfig(self._room_list_window,
                              width=canvas.winfo_width())
        self._room_list_frame.bind("<Configure>", on_configure)
        canvas.bind("<Configure>", on_configure)

        self._room_canvas = canvas
        self._populate_rooms([])

        # Manual IP join bar
        bottom = tk.Frame(self.main_frame, bg=C["surface"],
                          highlightthickness=1,
                          highlightbackground=C["border"])
        bottom.pack(fill="x", padx=14, pady=(0, 6))
        tk.Label(bottom, text="เข้าร่วมด้วย IP", fg=C["muted"],
                 bg=C["surface"], font=(FONT, 9)).pack(side="left",
                 padx=(10, 4), pady=8)
        self._manual_ip_var = tk.StringVar()
        tk.Entry(bottom, textvariable=self._manual_ip_var,
                 bg=C["bg"], fg=C["text"], insertbackground=C["text"],
                 relief="flat", font=(FONT, 10), width=13,
                 highlightthickness=1,
                 highlightbackground=C["border"],
                 highlightcolor=C["accent"]
                 ).pack(side="left", padx=4, ipady=3)
        tk.Button(bottom, text="→", fg=C["surface"], bg=C["accent2"],
                  relief="flat", cursor="hand2",
                  activebackground=C["accent2"], activeforeground=C["surface"],
                  font=(FONT, 11, "bold"),
                  command=self._manual_join,
                  padx=8, pady=3
                  ).pack(side="left", padx=4)

        # Save folder row
        save_row = tk.Frame(self.main_frame, bg=C["surface"],
                            highlightthickness=1,
                            highlightbackground=C["border"])
        save_row.pack(fill="x", padx=14, pady=(0, 12))
        tk.Label(save_row, text="📁", fg=C["muted"],
                 bg=C["surface"], font=(FONT, 10)).pack(side="left",
                 padx=(10, 2), pady=7)
        tk.Label(save_row, text="บันทึกไฟล์ที่", fg=C["muted"],
                 bg=C["surface"], font=(FONT, 9)).pack(side="left",
                 padx=(0, 6))
        self._save_dir_label = tk.Label(
            save_row,
            text=self._short_path(self.save_dir),
            fg=C["subtext"], bg=C["surface"],
            font=(FONT, 9), anchor="w")
        self._save_dir_label.pack(side="left", fill="x", expand=True)
        tk.Button(save_row, text="เลือก", fg=C["accent"], bg=C["surface"],
                  relief="flat", cursor="hand2",
                  activebackground=C["surface"], activeforeground=C["accent"],
                  font=(FONT, 9, "bold"),
                  command=self._choose_save_dir,
                  padx=8, pady=4).pack(side="right", padx=6)

    def _populate_rooms(self, rooms):
        for w in self._room_list_frame.winfo_children():
            w.destroy()

        if not rooms:
            tk.Label(self._room_list_frame,
                     text="ยังไม่พบห้องในเครือข่าย",
                     fg=C["muted"], bg=C["bg"],
                     font=(FONT, 10)).pack(pady=24)
            return

        for room in rooms:
            card = tk.Frame(self._room_list_frame, bg=C["surface"],
                            cursor="hand2",
                            highlightthickness=1,
                            highlightbackground=C["border"])
            card.pack(fill="x", pady=3)

            left = tk.Frame(card, bg=C["surface"])
            left.pack(side="left", fill="both", expand=True, padx=10, pady=8)

            tk.Label(left, text=room.get("room_name", "?"),
                     fg=C["text"], bg=C["surface"],
                     font=(FONT, 11, "bold")).pack(anchor="w")
            tk.Label(left, text=f"{room.get('host_name')}  ·  {room.get('ip')}",
                     fg=C["muted"], bg=C["surface"],
                     font=(FONT, 9)).pack(anchor="w")

            tk.Button(card, text="เข้าร่วม", fg=C["surface"], bg=C["green"],
                      relief="flat", cursor="hand2",
                      activebackground=C["green"], activeforeground=C["surface"],
                      font=(FONT, 9, "bold"),
                      padx=10, pady=5,
                      command=lambda r=room: self._join_room(r)
                      ).pack(side="right", padx=10)

    # ── CHAT ROOM UI ──────────────────────────

    def _show_room(self, room_name: str):
        self._clear_main()

        # Header
        hdr = tk.Frame(self.main_frame, bg=C["surface"])
        hdr.pack(fill="x")
        tk.Frame(self.main_frame, bg=C["border"], height=1).pack(fill="x")

        left_hdr = tk.Frame(hdr, bg=C["surface"])
        left_hdr.pack(side="left", fill="both", expand=True, padx=12, pady=8)
        self._room_label = tk.Label(left_hdr,
                                    text=f"# {room_name}",
                                    fg=C["accent"], bg=C["surface"],
                                    font=(FONT, 12, "bold"))
        self._room_label.pack(anchor="w")
        self._member_label = tk.Label(left_hdr, text="",
                                      fg=C["muted"], bg=C["surface"],
                                      font=(FONT, 9))
        self._member_label.pack(anchor="w")
        ip_str = getattr(self, "_room_ip", "?")
        port_str = getattr(self, "_room_port", "?")
        tk.Label(left_hdr, text=f"{ip_str}  :  {port_str}",
                 fg=C["border"], bg=C["surface"],
                 font=(FONT, 8)).pack(anchor="w")

        right_hdr = tk.Frame(hdr, bg=C["surface"])
        right_hdr.pack(side="right", padx=8, pady=8)

        if self.is_host:
            tk.Button(right_hdr, text="⚙", fg=C["host"], bg=C["surface"],
                      relief="flat", cursor="hand2",
                      activebackground=C["surface"], activeforeground=C["host"],
                      font=(FONT, 13),
                      command=self._show_host_menu).pack()
        else:
            tk.Button(right_hdr, text="ออก",
                      fg=C["red"], bg=C["surface"],
                      relief="flat", cursor="hand2",
                      activebackground=C["surface"], activeforeground=C["red"],
                      font=(FONT, 10),
                      command=self._leave_room).pack()

        # Messages area
        self._msg_frame = tk.Frame(self.main_frame, bg=C["bg"])
        self._msg_frame.pack(fill="both", expand=True)

        self._msg_canvas = tk.Canvas(self._msg_frame,
                                     bg=C["bg"], highlightthickness=0)
        self._msg_vsb = tk.Scrollbar(self._msg_frame, orient="vertical",
                                     command=self._msg_canvas.yview)
        self._msg_canvas.configure(yscrollcommand=self._msg_vsb.set)
        self._msg_vsb.pack(side="right", fill="y")
        self._msg_canvas.pack(side="left", fill="both", expand=True)

        self._msg_inner = tk.Frame(self._msg_canvas, bg=C["bg"])
        self._msg_canvas_window = self._msg_canvas.create_window(
            (0, 0), window=self._msg_inner, anchor="nw")

        def _on_msg_configure(e):
            self._msg_canvas.configure(
                scrollregion=self._msg_canvas.bbox("all"))
            self._msg_canvas.itemconfig(self._msg_canvas_window,
                                        width=self._msg_canvas.winfo_width())
        self._msg_inner.bind("<Configure>", _on_msg_configure)
        self._msg_canvas.bind("<Configure>", _on_msg_configure)

        # Input bar
        tk.Frame(self.main_frame, bg=C["border"], height=1).pack(fill="x")
        input_frame = tk.Frame(self.main_frame, bg=C["surface"])
        input_frame.pack(fill="x")

        btn_row = tk.Frame(input_frame, bg=C["surface"])
        btn_row.pack(fill="x", padx=10, pady=(6, 0))
        tk.Button(btn_row, text="📎  ไฟล์", fg=C["subtext"],
                  bg=C["bg"], relief="flat", cursor="hand2",
                  activebackground=C["bg"], activeforeground=C["text"],
                  font=(FONT, 9),
                  highlightthickness=1, highlightbackground=C["border"],
                  command=self._send_file,
                  padx=6, pady=2).pack(side="left", padx=(0, 6))
        tk.Button(btn_row, text="🖼  รูปภาพ", fg=C["subtext"],
                  bg=C["bg"], relief="flat", cursor="hand2",
                  activebackground=C["bg"], activeforeground=C["text"],
                  font=(FONT, 9),
                  highlightthickness=1, highlightbackground=C["border"],
                  command=self._send_image,
                  padx=6, pady=2).pack(side="left")

        msg_row = tk.Frame(input_frame, bg=C["surface"])
        msg_row.pack(fill="x", padx=10, pady=(6, 10))

        self._input_var = tk.StringVar()
        self._input_entry = tk.Entry(msg_row, textvariable=self._input_var,
                                     bg=C["bg"], fg=C["text"],
                                     insertbackground=C["accent"],
                                     relief="flat",
                                     font=(FONT, 11),
                                     highlightthickness=1,
                                     highlightbackground=C["border"],
                                     highlightcolor=C["accent"])
        self._input_entry.pack(side="left", fill="x", expand=True,
                               ipady=6, padx=(0, 8))
        self._input_entry.bind("<Return>", lambda e: self._send_text())
        tk.Button(msg_row, text="ส่ง", fg=C["surface"], bg=C["accent"],
                  relief="flat", cursor="hand2",
                  activebackground=C["accent"], activeforeground=C["surface"],
                  font=(FONT, 10, "bold"),
                  padx=14, pady=6,
                  command=self._send_text).pack(side="left")

        self._input_entry.focus()

    def _clear_main(self):
        for w in self.main_frame.winfo_children():
            w.destroy()

    # ── CHAT MESSAGES ─────────────────────────

    def _append_message(self, sender: str, content: str,
                        color=None, icon="", is_system=False,
                        timestamp=None):
        if color is None:
            color = C["text"]
        ts_str = timestamp or ts()
        row = tk.Frame(self._msg_inner, bg=C["bg"])
        row.pack(fill="x", padx=10, pady=2)

        if is_system:
            tk.Label(row, text=f"  {icon}  {content}   {ts_str}",
                     fg=C["muted"], bg=C["bg"],
                     font=(FONT, 9),
                     wraplength=310, justify="left").pack(anchor="w")
        else:
            header = tk.Frame(row, bg=C["bg"])
            header.pack(fill="x")
            tk.Label(header, text=f"{icon}{sender}",
                     fg=color, bg=C["bg"],
                     font=(FONT, 10, "bold")).pack(side="left")
            tk.Label(header, text=f"  {ts_str}",
                     fg=C["muted"], bg=C["bg"],
                     font=(FONT, 8)).pack(side="left")
            tk.Label(row, text=content,
                     fg=C["text"], bg=C["bg"],
                     font=(FONT, 11),
                     wraplength=310, justify="left",
                     anchor="w").pack(fill="x", padx=4)

        self._msg_canvas.update_idletasks()
        self._msg_canvas.yview_moveto(1.0)

    def _append_file_message(self, sender: str, filename: str,
                             data_b64: str, msg_type: str, timestamp=None):
        ts_str = timestamp or ts()
        row = tk.Frame(self._msg_inner, bg=C["bg"])
        row.pack(fill="x", padx=10, pady=4)

        header = tk.Frame(row, bg=C["bg"])
        header.pack(fill="x")
        tk.Label(header, text=sender, fg=C["accent2"],
                 bg=C["bg"], font=(FONT, 10, "bold")).pack(side="left")
        tk.Label(header, text=f"  {ts_str}",
                 fg=C["muted"], bg=C["bg"],
                 font=(FONT, 8)).pack(side="left")

        icon = "🖼" if msg_type == MSG_TYPE_IMAGE else "📎"
        card = tk.Frame(row, bg=C["surface"],
                        highlightthickness=1,
                        highlightbackground=C["border"])
        card.pack(fill="x", pady=3)
        tk.Label(card, text=f"  {icon}  {filename}",
                 fg=C["text"], bg=C["surface"],
                 font=(FONT, 10)).pack(side="left", padx=6, pady=6)
        tk.Button(card, text="⬇  บันทึก", fg=C["surface"], bg=C["yellow"],
                  relief="flat", cursor="hand2",
                  activebackground=C["yellow"], activeforeground=C["surface"],
                  font=(FONT, 9, "bold"),
                  padx=8, pady=3,
                  command=lambda: self._save_file(filename, data_b64)
                  ).pack(side="right", padx=6, pady=4)

        self._msg_canvas.update_idletasks()
        self._msg_canvas.yview_moveto(1.0)

    def _append_image_message(self, sender: str, filename: str,
                              data_b64: str, timestamp=None):
        ts_str = timestamp or ts()
        row = tk.Frame(self._msg_inner, bg=C["bg"])
        row.pack(fill="x", padx=10, pady=4)

        header = tk.Frame(row, bg=C["bg"])
        header.pack(fill="x")
        tk.Label(header, text=sender, fg=C["accent2"],
                 bg=C["bg"], font=(FONT, 10, "bold")).pack(side="left")
        tk.Label(header, text=f"  {ts_str}",
                 fg=C["muted"], bg=C["bg"],
                 font=(FONT, 8)).pack(side="left")

        if _PIL_OK:
            try:
                img_data = base64.b64decode(data_b64)
                img = Image.open(io.BytesIO(img_data))
                img.thumbnail((240, 200), Image.LANCZOS)
                photo = ImageTk.PhotoImage(img)
                self._photo_refs.append(photo)

                img_frame = tk.Frame(row, bg=C["bg"])
                img_frame.pack(anchor="w", pady=(3, 0))
                tk.Label(img_frame, image=photo, bg=C["bg"],
                         cursor="hand2").pack(anchor="w")
                tk.Button(img_frame, text="⬇  บันทึก",
                          fg=C["surface"], bg=C["yellow"],
                          relief="flat", cursor="hand2",
                          activebackground=C["yellow"],
                          activeforeground=C["surface"],
                          font=(FONT, 9, "bold"), padx=8, pady=2,
                          command=lambda: self._save_file(filename, data_b64)
                          ).pack(anchor="w", pady=(4, 0))
            except Exception:
                self._append_file_message(sender, filename, data_b64,
                                          MSG_TYPE_IMAGE, timestamp)
        else:
            self._append_file_message(sender, filename, data_b64,
                                      MSG_TYPE_IMAGE, timestamp)

        self._msg_canvas.update_idletasks()
        self._msg_canvas.yview_moveto(1.0)

    def _save_file(self, filename: str, data_b64: str):
        if self.save_dir is None:
            self._choose_save_dir()
            if self.save_dir is None:
                return
        try:
            data = base64.b64decode(data_b64)
            out_path = self.save_dir / filename
            with open(out_path, "wb") as f:
                f.write(data)
            messagebox.showinfo("บันทึกแล้ว",
                f"บันทึกไฟล์ไว้ที่:\n{out_path}")
        except Exception as e:
            messagebox.showerror("ข้อผิดพลาด", f"บันทึกไฟล์ไม่ได้:\n{e}")

    # ── ROOM ACTIONS ──────────────────────────

    def _create_room(self):
        name = self._room_name_var.get().strip()
        if not name:
            return
        self._apply_name()
        port = TCP_BASE_PORT

        self.server = RoomServer(
            room_name=name,
            host_name=self.my_name,
            port=port,
            on_event=self._on_room_event
        )
        try:
            self.server.start()
        except Exception as e:
            messagebox.showerror("ข้อผิดพลาด", f"สร้างห้องไม่ได้:\n{e}")
            self.server = None
            return

        self.is_host   = True
        self.in_room   = True
        self._cur_room = name
        self._room_ip  = self.my_ip
        self._room_port = port

        self.discovery.start_broadcasting({
            "room_name":  name,
            "host_name":  self.my_name,
            "port":       port,
        })
        self._update_status(True)
        self._show_room(name)
        self._append_message("", f"สร้างห้อง '{name}' แล้ว  รอสมาชิกเข้าร่วม...",
                             is_system=True, icon="✦")

    def _join_room(self, room: dict):
        self._apply_name()
        ip   = room["ip"]
        port = room.get("port", TCP_BASE_PORT)
        name = room.get("room_name", "room")

        client = RoomClient(ip, port, self.my_name, self._on_room_event)
        try:
            client.connect()
        except Exception as e:
            messagebox.showerror("ข้อผิดพลาด", f"เข้าร่วมห้องไม่ได้:\n{e}")
            return

        self.client   = client
        self.is_host  = False
        self.in_room  = True
        self._cur_room = name
        self._room_ip  = ip
        self._room_port = port
        self._update_status(True)
        self._show_room(name)
        self._append_message("", f"เข้าร่วมห้อง '{name}' แล้ว  (โฮสต์: {room.get('host_name')})",
                             is_system=True, icon="→")

    def _manual_join(self):
        ip = self._manual_ip_var.get().strip()
        if not ip:
            return
        self._join_room({"ip": ip, "port": TCP_BASE_PORT,
                         "room_name": "room", "host_name": ip})

    def _leave_room(self):
        if self.client:
            self.client.disconnect()
            self.client = None
        self.in_room  = False
        self.is_host  = False
        self._update_status(False)
        self._show_lobby()

    def _close_room(self):
        if self.server:
            self.server.close()
            self.server = None
        self.discovery.stop_broadcasting()
        self.in_room  = False
        self.is_host  = False
        self._update_status(False)
        self._show_lobby()

    def _show_host_menu(self):
        menu = tk.Toplevel(self)
        menu.title("ตั้งค่าห้อง")
        menu.configure(bg=C["bg"])
        menu.wm_attributes("-topmost", True)
        menu.resizable(False, False)

        tk.Label(menu, text="ตั้งค่าห้อง", fg=C["host"],
                 bg=C["bg"], font=(FONT, 12, "bold")
                 ).pack(padx=20, pady=(16, 6))

        tk.Frame(menu, bg=C["border"], height=1).pack(fill="x", padx=14, pady=4)

        tk.Label(menu, text="นำสมาชิกออก", fg=C["muted"],
                 bg=C["bg"], font=(FONT, 9)).pack(anchor="w", padx=16, pady=(4, 2))
        kick_var = tk.StringVar()
        members_no_host = [m for m in self.members if "(host)" not in m]

        style = ttk.Style()
        style.configure("Flat.TCombobox", fieldbackground=C["surface"],
                        background=C["surface"])
        kick_cb = ttk.Combobox(menu, textvariable=kick_var,
                               values=members_no_host, width=22,
                               font=(FONT, 10))
        kick_cb.pack(padx=16, pady=4)
        tk.Button(menu, text="นำออก", fg=C["surface"], bg=C["red"],
                  relief="flat", cursor="hand2",
                  activebackground=C["red"], activeforeground=C["surface"],
                  font=(FONT, 10, "bold"),
                  command=lambda: self._kick(kick_var.get(), menu),
                  padx=10, pady=6
                  ).pack(padx=16, pady=4, fill="x")

        tk.Frame(menu, bg=C["border"], height=1).pack(fill="x", padx=14, pady=4)

        tk.Button(menu, text="ปิดห้อง", fg=C["surface"], bg=C["red"],
                  relief="flat", cursor="hand2",
                  activebackground=C["red"], activeforeground=C["surface"],
                  font=(FONT, 10, "bold"),
                  command=lambda: [menu.destroy(), self._close_room()],
                  padx=10, pady=6
                  ).pack(padx=16, pady=(0, 16), fill="x")

    def _kick(self, member_name: str, menu=None):
        if not member_name:
            return
        if self.server:
            self.server.kick(member_name)
            self._append_message("", f"นำ {member_name} ออกจากห้องแล้ว",
                                 is_system=True, icon="✕")
        if menu:
            menu.destroy()

    # ── SEND MESSAGES ─────────────────────────

    def _send_text(self):
        text = self._input_var.get().strip()
        if not text:
            return
        msg = {"type": MSG_TYPE_TEXT, "name": self.my_name,
               "text": text, "ts": ts()}
        self._dispatch_send(msg)
        self._append_message(self.my_name, text, color=C["accent"])
        self._input_var.set("")

    def _send_file(self):
        path = filedialog.askopenfilename(
            title="ส่งไฟล์",
            filetypes=[("All files", "*.*")]
        )
        if not path:
            return
        self._send_binary(path, MSG_TYPE_FILE)

    def _send_image(self):
        path = filedialog.askopenfilename(
            title="ส่งรูปภาพ",
            filetypes=[("Images", "*.png *.jpg *.jpeg *.gif *.bmp *.webp")]
        )
        if not path:
            return
        self._send_binary(path, MSG_TYPE_IMAGE)

    def _send_binary(self, path: str, msg_type: str):
        size = os.path.getsize(path)
        if size > MAX_FILE_SIZE:
            messagebox.showerror("ข้อผิดพลาด",
                f"ไฟล์ต้องไม่เกิน {MAX_FILE_SIZE // 1024 // 1024} MB")
            return
        try:
            with open(path, "rb") as f:
                data = f.read()
            b64 = base64.b64encode(data).decode()
            filename = os.path.basename(path)
            msg = {"type": msg_type, "name": self.my_name,
                   "filename": filename, "data": b64, "ts": ts()}
            self._dispatch_send(msg)
            if msg_type == MSG_TYPE_IMAGE:
                self._append_image_message(self.my_name, filename, b64)
            else:
                self._append_file_message(self.my_name, filename, b64, msg_type)
        except Exception as e:
            messagebox.showerror("ข้อผิดพลาด", f"ส่งไฟล์ไม่ได้:\n{e}")

    def _dispatch_send(self, msg: dict):
        if self.is_host and self.server:
            self.server.broadcast_from_host(msg)
        elif self.client:
            self.client.send(msg)

    # ── EVENT HANDLER ─────────────────────────

    def _on_room_event(self, msg: dict):
        """Called from network threads — schedule on main thread."""
        self.after(0, self._handle_event, msg)

    def _handle_event(self, msg: dict):
        mtype = msg.get("type")
        name  = msg.get("name", "?")
        mts   = msg.get("ts", ts())

        if mtype == MSG_TYPE_TEXT:
            self._append_message(name, msg.get("text", ""),
                                 color=C["accent2"], timestamp=mts)

        elif mtype == MSG_TYPE_IMAGE:
            self._append_image_message(name, msg.get("filename", "image"),
                                       msg.get("data", ""), mts)

        elif mtype == MSG_TYPE_FILE:
            self._append_file_message(name, msg.get("filename", "file"),
                                      msg.get("data", ""),
                                      MSG_TYPE_FILE, mts)

        elif mtype == MSG_TYPE_JOIN:
            self._append_message("", f"{name} เข้าร่วมแล้ว",
                                 is_system=True, icon="→", timestamp=mts)

        elif mtype == MSG_TYPE_LEAVE:
            self._append_message("", f"{name} ออกจากห้องแล้ว",
                                 is_system=True, icon="←", timestamp=mts)

        elif mtype == MSG_TYPE_RENAME:
            self._append_message("", f"เปลี่ยนชื่อเป็น {name}",
                                 is_system=True, icon="✎", timestamp=mts)

        elif mtype == MSG_TYPE_MEMBERS:
            self.members = msg.get("members", [])
            count = len(self.members)
            if hasattr(self, "_member_label"):
                self._member_label.config(
                    text=f"{count} คน:  "
                         + ",  ".join(self.members[:4])
                         + ("  …" if count > 4 else ""))

        elif mtype == MSG_TYPE_KICK:
            self._append_message("", "คุณถูกนำออกจากห้อง",
                                 is_system=True, icon="✕")
            self.after(800, self._leave_room)

        elif mtype == MSG_TYPE_CLOSE:
            self._append_message("", "โฮสต์ปิดห้องแล้ว",
                                 is_system=True, icon="✕")
            self.after(1200, self._leave_room)

    # ── DISCOVERY ─────────────────────────────

    def _on_rooms_updated(self, rooms):
        self.after(0, self._refresh_room_list, rooms)

    def _refresh_room_list(self, rooms):
        my_port = self.server.port if self.server else None
        filtered = [r for r in rooms
                    if not (r.get("ip") == self.my_ip
                            and r.get("port") == my_port)]
        self._known_rooms = filtered
        if not self.in_room and hasattr(self, "_room_list_frame"):
            try:
                self._populate_rooms(filtered)
            except Exception:
                pass

    def _force_refresh_rooms(self):
        if not self.in_room and hasattr(self, "_room_list_frame"):
            try:
                self._populate_rooms(self._known_rooms)
            except Exception:
                pass

    def _refresh_rooms_periodically(self):
        if not self.in_room and hasattr(self, "_room_list_frame"):
            try:
                self._room_canvas.configure(
                    scrollregion=self._room_canvas.bbox("all"))
            except Exception:
                pass
        self.after(4000, self._refresh_rooms_periodically)

    # ── MISC ──────────────────────────────────

    def _load_save_dir(self) -> Path | None:
        try:
            cfg = json.loads(self._config_path.read_text(encoding="utf-8"))
            p = Path(cfg["save_dir"])
            if p.exists():
                return p
        except Exception:
            pass
        return None

    def _persist_save_dir(self):
        try:
            self._config_path.write_text(
                json.dumps({"save_dir": str(self.save_dir)}, ensure_ascii=False),
                encoding="utf-8"
            )
        except Exception:
            pass

    def _short_path(self, p: Path | None, max_len: int = 28) -> str:
        if p is None:
            return "ยังไม่ได้เลือกโฟลเดอร์"
        s = str(p)
        return s if len(s) <= max_len else "…" + s[-(max_len - 1):]

    def _choose_save_dir(self):
        initial = str(self.save_dir) if self.save_dir else str(Path.home())
        new_dir = filedialog.askdirectory(
            title="เลือกโฟลเดอร์สำหรับบันทึกไฟล์",
            initialdir=initial
        )
        if new_dir:
            self.save_dir = Path(new_dir)
            self._persist_save_dir()
            try:
                self._save_dir_label.config(text=self._short_path(self.save_dir))
            except Exception:
                pass

    def _apply_name(self):
        new_name = self._name_var.get().strip() if hasattr(self, "_name_var") \
                   else self.my_name
        if not new_name:
            return
        old = self.my_name
        self.my_name = new_name
        if self.in_room and self.client and old != new_name:
            self.client.rename(new_name)

    def _update_status(self, connected: bool):
        color = C["green"] if connected else C["border"]
        if hasattr(self, "_status_dot"):
            self._status_dot.config(fg=color)


# ─────────────────────────────────────────────
#  ENTRY POINT
# ─────────────────────────────────────────────

if __name__ == "__main__":
    _load_fonts()
    app = ChitChat()
    app.mainloop()
