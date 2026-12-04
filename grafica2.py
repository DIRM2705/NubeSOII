"""Interfaz web para NubeSOII.   Uso:  uv run python gui.py   ->  http://localhost:8080
Modo demo sin red:  NUBE_DEMO=1 uv run python gui.py"""
import io, json, os, tempfile, threading, time
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs, unquote

DEMO = os.environ.get("NUBE_DEMO") == "1"
PORT = int(os.environ.get("GUI_PORT", "8080"))
MAX_BYTES = 10 * 1024 * 1024          # 10 bloques de 1 MB por servidor
LOCK = threading.Lock()
TMP = Path(tempfile.mkdtemp(prefix="nube_gui_"))
(TMP / "up").mkdir(); (TMP / "dl").mkdir()
HTML = (Path(__file__).parent / "gui.html").read_bytes()
FILES, DEMO_STORE = {}, {}
STATE = {"connected": False, "detail": "Sin conectar"}
BAD = ("falló", "Error", "no responde", "rechazada", "insuficiente", "No se puede", "Ocurrió")
c = None  # módulo client.py (se importa al conectar)


def run(fn, *args):
    """Ejecuta una función de client.py y captura sus print() para mostrarlos en la interfaz."""
    buf, err = io.StringIO(), None
    with LOCK, redirect_stdout(buf):
        try:
            fn(*args)
        except Exception as e:
            err = str(e) or e.__class__.__name__
    lines = [l for l in buf.getvalue().splitlines() if l.strip() and not l.startswith("<paramiko")]
    ok = err is None and not any(b in l for l in lines for b in BAD)
    if err:
        lines.append(err)
    return ok, lines


def connect():
    global c
    if DEMO:
        STATE.update(connected=True, detail="Modo demo (sin red)")
        return True, ["Modo demo activo"]
    try:
        if c is None:
            import client as mod
            c = mod
        ok, lines = run(lambda: (c.update_host(), c.authenticate()))
    except Exception as e:
        ok, lines = False, [f"No se pudo iniciar el cliente: {e}"]
    STATE.update(connected=ok, detail="Middleware localizado vía DNS" if ok else "No se pudo contactar al DNS")
    return ok, lines


def do_upload(name, data):
    path = TMP / "up" / name
    path.write_bytes(data)
    if DEMO:
        time.sleep(1.2); DEMO_STORE[name] = data
        ok, lines = True, [f"Bloques de {name} enviados a 2 servidores (demo)"]
    else:
        ok, lines = run(c.upload, path, "upload")
    if ok:
        FILES[name] = {"size": len(data), "time": time.strftime("%d/%m %H:%M")}
    return ok, lines


def do_download(name):
    if DEMO:
        time.sleep(0.8); data = DEMO_STORE.get(name)
        return data is not None, [f"Descargado {name} (demo)"], data
    dest = TMP / "dl" / name
    dest.unlink(missing_ok=True)
    ok, lines = run(c.download, Path(name), str(TMP / "dl"))
    ok = ok and dest.exists()
    return ok, lines, dest.read_bytes() if ok else None


def do_delete(name):
    if DEMO:
        DEMO_STORE.pop(name, None); ok, lines = True, [f"Eliminado {name} (demo)"]
    else:
        ok, lines = run(c.delete, Path(name))
    if ok:
        FILES.pop(name, None)
    return ok, lines


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def send(self, code, body, ctype="application/json", extra=None):
        if not isinstance(body, bytes):
            body = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers(); self.wfile.write(body)

    def reply(self, ok, lines):
        self.send(200, {"ok": ok, "lines": lines, "files": FILES, **STATE})

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/":
            return self.send(200, HTML, "text/html; charset=utf-8")
        if u.path == "/api/status":
            return self.send(200, {"files": FILES, "demo": DEMO, **STATE})
        if u.path == "/api/download":
            name = Path(parse_qs(u.query).get("name", [""])[0]).name
            ok, lines, data = do_download(name) if STATE["connected"] else (False, ["Sin conexión"], None)
            if ok:
                return self.send(200, data, "application/octet-stream")
            return self.send(502, {"ok": False, "lines": lines})
        self.send(404, {"ok": False})

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        if n > MAX_BYTES:
            return self.send(413, {"ok": False, "lines": ["El archivo supera los 10 MB"]})
        body = self.rfile.read(n)
        path = urlparse(self.path).path
        if path == "/api/connect":
            return self.reply(*connect())
        if not STATE["connected"]:
            return self.reply(False, ["Sin conexión: pulsa Reconectar"])
        if path == "/api/upload":
            name = Path(unquote(self.headers.get("X-Filename", "archivo"))).name
            return self.reply(*do_upload(name, body))
        if path == "/api/delete":
            return self.reply(*do_delete(Path(json.loads(body)["name"]).name))
        self.send(404, {"ok": False})


if __name__ == "__main__":
    connect()
    print(f"Interfaz lista en http://localhost:{PORT}  (estado: {STATE['detail']})")
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()

