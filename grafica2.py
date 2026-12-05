"""Interfaz web de NubeSOII.  Uso: uv run python grafica2.py  ->  http://localhost:8080
Demo sin red: NUBE_DEMO=1 uv run python grafica2.py"""
import io, json, math, os, tempfile, threading, time, configparser
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs, unquote

HERE = Path(__file__).parent
DEMO = os.environ.get("NUBE_DEMO") == "1"
PORT = int(os.environ.get("GUI_PORT", "8080"))
MB = 1024 * 1024
LOCK = threading.Lock()
TMP = Path(tempfile.mkdtemp(prefix="nube_gui_"))
(TMP / "up").mkdir(); (TMP / "dl").mkdir()
HTML = (HERE / "gui.html").read_bytes()
STATE_FILE = HERE / "nube_gui_estado.json"
FILES = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
DEMO_STORE, STATE = {}, {"connected": False, "detail": "Sin conectar"}
BAD = ("falló", "Error", "no responde", "rechazada", "insuficiente", "No se puede", "Ocurrió",
       "no se encontró", "sobreescribiendo", "Cancelando")
c = None  # módulo client.py
cp = configparser.ConfigParser(); cp.read(HERE / "server.config")
CAP = max(1, cp.getint("Filesystem", "size", fallback=10 * MB) // MB)  # bloques de 1 MB por servidor


def save():
    STATE_FILE.write_text(json.dumps(FILES))


class Spy:
    """Envuelve el stub gRPC para guardar las respuestas del middleware (reparto de bloques)."""
    def __init__(self, stub, sink): self._s, self._k = stub, sink
    def __getattr__(self, n):
        f = getattr(self._s, n)
        def w(*a, **k):
            r = f(*a, **k); self._k[n] = r; return r
        return w


def run(fn, *args, spy=False):
    buf, err, sink, real = io.StringIO(), None, {}, None
    with LOCK, redirect_stdout(buf):
        if spy: real = c.fs_stub; c.fs_stub = Spy(real, sink)
        try:
            fn(*args)
        except Exception as e:
            err = str(e) or e.__class__.__name__
        finally:
            if spy and isinstance(c.fs_stub, Spy): c.fs_stub = real
    lines = [l for l in buf.getvalue().splitlines()
             if l.strip() and not l.startswith(("<paramiko", "[<_io")) and not l.strip().isdigit()]
    ok = err is None and not any(b in l for l in lines for b in BAD)
    if err: lines.append(err)
    return ok, lines, sink


def connect():
    global c
    if DEMO:
        STATE.update(connected=True, detail="Modo demo (sin red)"); return True, ["Modo demo activo"]
    try:
        if c is None:
            import client as mod; c = mod
        ok, lines, _ = run(lambda: (c.update_host(), c.authenticate()))
    except Exception as e:
        ok, lines = False, [f"No se pudo iniciar el cliente: {e}"]
    STATE.update(connected=ok, detail="Middleware localizado vía DNS" if ok else "No se pudo contactar al DNS")
    return ok, lines


def demo_nodes(size):
    nb, srv = max(1, math.ceil(size / MB)), ["172.31.2.11:22", "172.31.2.12:22", "172.31.2.13:22"]
    k, out, a = min(3, nb), [], 0
    for i in range(k):
        n = nb // k + (1 if i < nb % k else 0)
        out.append({"srv": srv[i], "min": a, "max": a + n - 1}); a += n
    return out


def do_upload(name, data):
    path = TMP / "up" / name; path.write_bytes(data)
    if DEMO:
        time.sleep(1.2); DEMO_STORE[name] = data
        ok, lines, nodes = True, [f"{name} repartido en 3 servidores (demo)"], demo_nodes(len(data))
    else:
        ok, lines, sink = run(c.upload, path, "upload", spy=True)
        ok = ok and any("Carga completada" in l for l in lines)
        r = sink.get("subir_archivo")
        nodes = [{"srv": n.srv_addr, "min": n.min, "max": n.max} for n in r.nodes] if r else []
    if ok:
        FILES[name] = {"size": len(data), "time": time.strftime("%d/%m %H:%M"), "nodes": nodes}; save()
    return ok, lines


def do_download(name):
    if DEMO:
        time.sleep(0.8); data = DEMO_STORE.get(name)
        return data is not None, [f"Descargado {name} (demo)"], data
    dest = TMP / "dl" / name; dest.unlink(missing_ok=True)
    ok, lines, sink = run(c.download, Path("upload") / name, str(TMP / "dl"), spy=True)
    ok = ok and dest.exists()
    data = dest.read_bytes() if ok else None
    r = sink.get("descargar_archivo")
    if ok and r:  # el middleware informa dónde están los bloques ahora mismo
        FILES[name] = {"size": len(data), "time": FILES.get(name, {}).get("time", time.strftime("%d/%m %H:%M")),
                       "nodes": [{"srv": n.srv_addr, "min": n.min, "max": n.max} for n in r.chunks]}; save()
    return ok, lines, data


def do_delete(name):
    if DEMO:
        DEMO_STORE.pop(name, None); ok, lines = True, [f"Eliminado {name} (demo)"]
    else:
        ok, lines, _ = run(c.delete, Path("upload") / name)
    if ok:
        FILES.pop(name, None); save()
    return ok, lines


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def send(self, code, body, ctype="application/json"):
        body = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

    def info(self): return {"files": FILES, "demo": DEMO, "cap": CAP, **STATE}

    def reply(self, ok, lines): self.send(200, {"ok": ok, "lines": lines, **self.info()})

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/": return self.send(200, HTML, "text/html; charset=utf-8")
        if u.path == "/api/status": return self.send(200, self.info())
        if u.path == "/api/download":
            name = Path(parse_qs(u.query).get("name", [""])[0]).name
            ok, lines, data = do_download(name) if STATE["connected"] else (False, ["Sin conexión"], None)
            return self.send(200, data, "application/octet-stream") if ok else self.send(502, {"ok": False, "lines": lines})
        self.send(404, {"ok": False})

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        if n > CAP * MB: return self.send(413, {"ok": False, "lines": [f"El archivo supera los {CAP} MB"]})
        body, path = self.rfile.read(n), urlparse(self.path).path
        if path == "/api/connect": return self.reply(*connect())
        if not STATE["connected"]: return self.reply(False, ["Sin conexión: pulsa Reconectar"])
        if path == "/api/upload":
            return self.reply(*do_upload(Path(unquote(self.headers.get("X-Filename", "archivo"))).name, body))
        if path == "/api/delete": return self.reply(*do_delete(Path(json.loads(body)["name"]).name))
        self.send(404, {"ok": False})


if __name__ == "__main__":
    connect()
    print(f"Interfaz lista en http://localhost:{PORT}  (estado: {STATE['detail']})")
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()

