import os
import json
import time
import uuid
import base64
import socket
import threading
import http.server
import urllib.request
import urllib.error
from datetime import datetime

from kivy.app import App
from kivy.clock import Clock
from kivy.metrics import dp
from kivy.uix.boxlayout import BoxLayout
from kivy.uix.label import Label
from kivy.uix.textinput import TextInput
from kivy.uix.button import Button
from kivy.uix.scrollview import ScrollView
from kivy.uix.filechooser import FileChooserListView
from kivy.uix.popup import Popup

APP_NAME = "LanChat"
HTTP_PORT = 8000
DISCOVERY_PORT = 37020
BEACON_INTERVAL = 2.0
PEER_TIMEOUT = 12.0
MAX_FILE_BYTES = 10 * 1024 * 1024
DATA_DIR = os.path.join(os.path.expanduser("~"), "LanChat")
FILES_DIR = os.path.join(DATA_DIR, "shared_files")
os.makedirs(FILES_DIR, exist_ok=True)

DEVICE_ID = str(uuid.uuid4())
DEVICE_NAME = socket.gethostname() or "Android"
messages = []
messages_lock = threading.Lock()
peers = {}  # ip -> {name, port, seen}
peers_lock = threading.Lock()
known_ids = set()
running = True


def local_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # UDP connect does not send data; it asks the OS which local route it would use.
        s.connect(("192.0.2.1", 9))
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()


def add_message(item):
    mid = item.get("id")
    if not mid:
        return False
    with messages_lock:
        if mid in known_ids:
            return False
        known_ids.add(mid)
        messages.append(item)
        messages.sort(key=lambda x: x.get("timestamp", ""))
        if len(messages) > 500:
            del messages[:-500]
    return True


def http_json(ip, port, path, payload=None, timeout=2.5):
    url = "http://{}:{}{}".format(ip, port, path)
    data = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        raw = response.read()
        return json.loads(raw.decode("utf-8")) if raw else {}


class LanHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def send_json(self, code, obj):
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/api/messages":
            with messages_lock:
                snapshot = list(messages)
            self.send_json(200, snapshot)
        elif self.path == "/api/hello":
            self.send_json(200, {"id": DEVICE_ID, "name": DEVICE_NAME, "port": HTTP_PORT})
        elif self.path.startswith("/files/"):
            name = os.path.basename(self.path.split("/files/", 1)[1])
            path = os.path.join(FILES_DIR, name)
            if not os.path.isfile(path):
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Disposition", 'attachment; filename="{}"'.format(name.replace('"', "")))
            self.send_header("Content-Length", str(os.path.getsize(path)))
            self.end_headers()
            with open(path, "rb") as f:
                self.wfile.write(f.read())
        else:
            self.send_error(404)

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > (MAX_FILE_BYTES * 2):
                self.send_error(413)
                return
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if self.path == "/api/replicate":
                item = payload.get("message", {})
                add_message(item)
                self.send_json(200, {"ok": True})
            elif self.path == "/api/send":
                item = {
                    "id": str(uuid.uuid4()),
                    "type": "text",
                    "content": str(payload.get("content", ""))[:10000],
                    "sender": DEVICE_NAME,
                    "sender_id": DEVICE_ID,
                    "timestamp": datetime.now().astimezone().isoformat()
                }
                add_message(item)
                replicate_to_peers(item)
                self.send_json(200, {"ok": True})
            elif self.path == "/api/upload":
                filename = os.path.basename(str(payload.get("filename", "file"))).replace("\x00", "")
                content = base64.b64decode(payload.get("data", ""), validate=True)
                if len(content) > MAX_FILE_BYTES:
                    self.send_error(413)
                    return
                safe_name = "{}_{}".format(uuid.uuid4().hex[:8], filename or "file")
                with open(os.path.join(FILES_DIR, safe_name), "wb") as f:
                    f.write(content)
                item = {
                    "id": str(uuid.uuid4()),
                    "type": "file",
                    "filename": safe_name,
                    "original_name": filename,
                    "size": len(content),
                    "sender": DEVICE_NAME,
                    "sender_id": DEVICE_ID,
                    "timestamp": datetime.now().astimezone().isoformat()
                }
                add_message(item)
                replicate_file_and_message(item, content)
                self.send_json(200, {"ok": True})
            else:
                self.send_error(404)
        except Exception as exc:
            self.send_json(400, {"ok": False, "error": str(exc)})


def replicate_to_peers(item):
    with peers_lock:
        targets = [(ip, info["port"]) for ip, info in peers.items()]
    for ip, port in targets:
        try:
            http_json(ip, port, "/api/replicate", {"message": item})
        except Exception:
            pass


def replicate_file_and_message(item, content):
    encoded = base64.b64encode(content).decode("ascii")
    payload = {"filename": item["original_name"], "data": encoded}
    with peers_lock:
        targets = [(ip, info["port"]) for ip, info in peers.items()]
    for ip, port in targets:
        try:
            # Each receiving device stores the file under its own local name and adds a local message.
            http_json(ip, port, "/api/receive_file", {"message": item, **payload}, timeout=8)
        except Exception:
            pass


# Add the receive-file endpoint separately to keep the replicated file local to each device.
_original_do_POST = LanHandler.do_POST
def _extended_do_POST(self):
    if self.path != "/api/receive_file":
        return _original_do_POST(self)
    try:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > MAX_FILE_BYTES * 2:
            self.send_error(413)
            return
        payload = json.loads(self.rfile.read(length).decode("utf-8"))
        content = base64.b64decode(payload.get("data", ""), validate=True)
        if len(content) > MAX_FILE_BYTES:
            self.send_error(413)
            return
        original = os.path.basename(str(payload.get("filename", "file")))
        local_name = "{}_{}".format(uuid.uuid4().hex[:8], original)
        with open(os.path.join(FILES_DIR, local_name), "wb") as f:
            f.write(content)
        item = dict(payload.get("message", {}))
        item["filename"] = local_name
        item["original_name"] = original
        item["size"] = len(content)
        add_message(item)
        self.send_json(200, {"ok": True})
    except Exception as exc:
        self.send_json(400, {"ok": False, "error": str(exc)})
LanHandler.do_POST = _extended_do_POST


def start_http_server():
    server = http.server.ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), LanHandler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()


def discovery_loop():
    # UDP broadcast discovery works on the same Wi-Fi/hotspot subnet.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("", DISCOVERY_PORT))
        sock.settimeout(0.5)
    except OSError:
        return
    last_sync = {}
    while running:
        beacon = json.dumps({"app": "LanChat", "id": DEVICE_ID, "name": DEVICE_NAME, "port": HTTP_PORT}).encode("utf-8")
        try:
            sock.sendto(beacon, ("255.255.255.255", DISCOVERY_PORT))
        except OSError:
            pass
        try:
            raw, address = sock.recvfrom(2048)
            data = json.loads(raw.decode("utf-8"))
            ip = address[0]
            if data.get("app") == "LanChat" and data.get("id") != DEVICE_ID:
                port = int(data.get("port", HTTP_PORT))
                with peers_lock:
                    peers[ip] = {"name": str(data.get("name", "LanChat")), "port": port, "seen": time.time()}
                # Periodically pull history from each discovered peer.
                if time.time() - last_sync.get(ip, 0) > 5:
                    last_sync[ip] = time.time()
                    try:
                        remote = http_json(ip, port, "/api/messages", timeout=3)
                        if isinstance(remote, list):
                            for item in remote:
                                add_message(item)
                    except Exception:
                        pass
        except socket.timeout:
            pass
        except Exception:
            pass
        now = time.time()
        with peers_lock:
            stale = [ip for ip, info in peers.items() if now - info["seen"] > PEER_TIMEOUT]
            for ip in stale:
                peers.pop(ip, None)
        time.sleep(BEACON_INTERVAL)


class LanChatApp(App):
    def build(self):
        self.title = "LanChat"
        self.root_box = BoxLayout(orientation="vertical", padding=dp(10), spacing=dp(8))
        self.status = Label(text="در حال راه‌اندازی شبکه محلی...", size_hint_y=None, height=dp(34))
        self.root_box.add_widget(Label(text="💬 LanChat", font_size="22sp", size_hint_y=None, height=dp(42)))
        self.root_box.add_widget(self.status)
        self.peer_label = Label(text="دستگاه‌های پیدا شده: در حال جست‌وجو", size_hint_y=None, height=dp(48), halign="right", valign="middle")
        self.peer_label.bind(size=lambda inst, val: setattr(inst, "text_size", val))
        self.root_box.add_widget(self.peer_label)

        self.scroll = ScrollView()
        self.message_box = BoxLayout(orientation="vertical", size_hint_y=None, spacing=dp(5), padding=dp(5))
        self.message_box.bind(minimum_height=self.message_box.setter("height"))
        self.scroll.add_widget(self.message_box)
        self.root_box.add_widget(self.scroll)

        row = BoxLayout(size_hint_y=None, height=dp(48), spacing=dp(5))
        self.input = TextInput(hint_text="پیام خود را بنویسید...", multiline=False, font_size="16sp")
        self.input.bind(on_text_validate=lambda *_: self.send_text())
        send_btn = Button(text="ارسال", size_hint_x=None, width=dp(75))
        send_btn.bind(on_release=lambda *_: self.send_text())
        file_btn = Button(text="فایل", size_hint_x=None, width=dp(75))
        file_btn.bind(on_release=lambda *_: self.choose_file())
        row.add_widget(self.input)
        row.add_widget(send_btn)
        row.add_widget(file_btn)
        self.root_box.add_widget(row)

        self.refresh_messages()
        Clock.schedule_interval(lambda dt: self.refresh_messages(), 1.0)
        Clock.schedule_interval(lambda dt: self.refresh_status(), 2.0)
        return self.root_box

    def refresh_status(self):
        ip = local_ip()
        with peers_lock:
            found = list(peers.values())
        if found:
            names = "، ".join(sorted(set(p["name"] for p in found)))
            self.peer_label.text = "دستگاه‌های پیدا شده: " + names
        else:
            self.peer_label.text = "دستگاه دیگری پیدا نشده است"
        self.status.text = "آدرس محلی: {}   |   پورت: {}".format(ip, HTTP_PORT)

    def refresh_messages(self):
        with messages_lock:
            snapshot = list(messages)
        if getattr(self, "_last_rendered", None) == len(snapshot):
            return
        self._last_rendered = len(snapshot)
        self.message_box.clear_widgets()
        for item in snapshot[-200:]:
            sender = item.get("sender", "دستگاه")
            stamp = item.get("timestamp", "")
            try:
                stamp = datetime.fromisoformat(stamp).strftime("%H:%M")
            except Exception:
                pass
            if item.get("type") == "text":
                body = item.get("content", "")
            else:
                body = "📎 فایل: {} ({} بایت)".format(item.get("original_name", item.get("filename", "file")), item.get("size", 0))
            label = Label(text="[b]{}[/b]  {}\\n{}".format(sender, stamp, body),
                          markup=True, size_hint_y=None, halign="right", valign="middle",
                          padding=(dp(8), dp(8)))
            label.bind(width=lambda inst, w: setattr(inst, "text_size", (w-dp(16), None)))
            label.bind(texture_size=lambda inst, size: setattr(inst, "height", size[1]+dp(16)))
            self.message_box.add_widget(label)
        Clock.schedule_once(lambda dt: setattr(self.scroll, "scroll_y", 0), 0)

    def send_text(self):
        content = self.input.text.strip()
        if not content:
            return
        self.input.text = ""
        threading.Thread(target=self._post, args=("/api/send", {"content": content}), daemon=True).start()

    def _post(self, path, payload):
        try:
            http_json("127.0.0.1", HTTP_PORT, path, payload, timeout=10)
        except Exception as exc:
            Clock.schedule_once(lambda dt: setattr(self.status, "text", "خطا در ارسال: {}".format(exc)))

    def choose_file(self):
        chooser = FileChooserListView(path=os.path.expanduser("~"), filters=["*.*"])
        layout = BoxLayout(orientation="vertical", spacing=dp(5))
        layout.add_widget(chooser)
        buttons = BoxLayout(size_hint_y=None, height=dp(45))
        popup = Popup(title="انتخاب فایل (حداکثر ۱۰ مگابایت)", content=layout, size_hint=(0.95, 0.9))
        cancel = Button(text="انصراف")
        select = Button(text="ارسال فایل")
        buttons.add_widget(cancel)
        buttons.add_widget(select)
        layout.add_widget(buttons)
        cancel.bind(on_release=popup.dismiss)
        select.bind(on_release=lambda *_: self._select_file(chooser.selection, popup))
        popup.open()

    def _select_file(self, selection, popup):
        if not selection:
            return
        path = selection[0]
        popup.dismiss()
        threading.Thread(target=self._send_file, args=(path,), daemon=True).start()

    def _send_file(self, path):
        try:
            size = os.path.getsize(path)
            if size > MAX_FILE_BYTES:
                raise ValueError("حجم فایل بیشتر از ۱۰ مگابایت است")
            with open(path, "rb") as f:
                data = base64.b64encode(f.read()).decode("ascii")
            payload = {"filename": os.path.basename(path), "data": data}
            http_json("127.0.0.1", HTTP_PORT, "/api/upload", payload, timeout=30)
        except Exception as exc:
            Clock.schedule_once(lambda dt: setattr(self.status, "text", "خطا در ارسال فایل: {}".format(exc)))


if __name__ == "__main__":
    start_http_server()
    threading.Thread(target=discovery_loop, daemon=True).start()
    LanChatApp().run()
