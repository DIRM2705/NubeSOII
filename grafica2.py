"""Interfaz web de NubeSOII.  Uso: uv run python grafica2.py  ->  http://localhost:8080
Demo sin red: NUBE_DEMO=1 uv run python grafica2.py"""
import io, json, math, os, re, tempfile, threading, time, configparser
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs, unquote
from google.protobuf.empty_pb2 import Empty

HERE = Path(__file__).parent
os.chdir(HERE)  # client.py lee client.config, .env y nube_key relativos al directorio actual
DEMO = os.environ.get("NUBE_DEMO") == "1"
PORT = int(os.environ.get("GUI_PORT", "8080"))
MB = 1024 * 1024
MAX_MB = int(os.environ.get("GUI_MAX_MB", "512"))  # tope por archivo (se carga completo en memoria)
LOCK = threading.Lock()    # serializa las llamadas al cliente (redirect_stdout es global)
FLOCK = threading.RLock()  # protege FILES y el archivo de estado
TMP = Path(tempfile.mkdtemp(prefix="nube_gui_"))
(TMP / "up").mkdir(); (TMP / "dl").mkdir()
HTML = (HERE / "gui.html").read_bytes()
# el modo demo usa su propio archivo para no mezclar archivos falsos con los reales
STATE_FILE = HERE / ("nube_gui_demo.json" if DEMO else "nube_gui_estado.json")
try:
    FILES = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
except ValueError:
    FILES = {}
DEMO_STORE, STATE = {}, {"connected": False, "detail": "Sin conectar"}
BAD = ("falló", "Error", "no responde", "rechazada", "insuficiente", "No se puede", "No se pudo",
       "Ocurrió", "no se encontró", "no existe", "sobreescribiendo", "Cancelando")
BLOCK_LINE = re.compile(r"\S+_\d+(\.temp)?")  # líneas de depuración del cliente: "upload/a.txt_0"
c = None  # módulo client.py
cp = configparser.ConfigParser(); cp.read(HERE / "server.config")
CAP = max(1, cp.getint("Filesystem", "size", fallback=10 * MB) // MB)  # bloques de 1 MB por servidor


def save():
    with FLOCK:
        STATE_FILE.write_text(json.dumps(FILES))


def put(name, size, nodes, blocks=None, time_=None):
    with FLOCK:
        FILES[name] = {"size": size, "approx": False, "time": time_ or FILES.get(name, {}).get("time") or time.strftime("%d/%m %H:%M"),
                       "nodes": nodes, "blocks": blocks or sum(n["max"] - n["min"] + 1 for n in nodes), "busy": False}
        save()


def nodes_of(msgs):
    return [{"srv": n.srv_addr, "min": n.min, "max": n.max} for n in msgs]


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
             if l.strip() and not l.startswith(("<paramiko", "[<_io")) and not l.strip().isdigit()
             and not BLOCK_LINE.fullmatch(l.strip())]
    ok = err is None and not any(b in l for l in lines for b in BAD)
    if err: lines.append(err)
    return ok, lines, sink


def sync():
    """El middleware es la fuente de verdad: reemplaza FILES con su tabla de archivos (listar_archivos).
    De la copia local solo se conserva lo que el middleware no informa (tamaño real, fecha, reparto)."""
    if DEMO or c is None or not STATE["connected"]: return True
    if not LOCK.acquire(blocking=False): return True  # hay una operación en curso: no se pisa su estado
    try:
        resp = c.fs_stub.listar_archivos(Empty(), timeout=c.TIMEOUT)
    except Exception:
        return False
    finally:
        LOCK.release()
    with FLOCK:
        old = dict(FILES); FILES.clear()
        for a in resp.archivos:
            o = old.get(a.nombre_archivo, {})
            FILES[a.nombre_archivo] = {"size": o.get("size") or a.bloques * MB, "approx": not o.get("size"),
                                       "time": o.get("time", "—"), "nodes": o.get("nodes", []),
                                       "blocks": a.bloques, "busy": a.en_uso}
        save()
    return True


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
    if ok and not sync(): lines.append("No se pudo leer la lista de archivos del middleware")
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
        nodes = nodes_of(r.nodes) if r else []
    path.unlink(missing_ok=True)
    if ok: put(name, len(data), nodes, time_=time.strftime("%d/%m %H:%M"))
    return ok, lines


def do_download(name):
    if DEMO:
        time.sleep(0.8); data = DEMO_STORE.get(name)
        return data is not None, [f"Descargado {name} (demo)"], data
    dest = TMP / "dl" / name; dest.unlink(missing_ok=True)
    ok, lines, sink = run(c.download, Path("upload") / name, str(TMP / "dl"), spy=True)
    ok = ok and dest.exists()
    data = dest.read_bytes() if ok else None
    dest.unlink(missing_ok=True)
    r = sink.get("descargar_archivo")
    if ok and r:  # el middleware informa dónde están los bloques ahora mismo
        put(name, len(data), nodes_of(r.chunks))
    elif not ok:
        sync()  # p. ej. el archivo ya no existe en el middleware
    return ok, lines, data


def do_delete(name):
    if DEMO:
        DEMO_STORE.pop(name, None); ok, lines = True, [f"Eliminado {name} (demo)"]
    else:
        ok, lines, _ = run(c.delete, Path("upload") / name)
        ok = ok and any("Archivo eliminado" in l for l in lines)
        if not ok: sync()  # el middleware decide qué existe (p. ej. "no existe" o "en uso")
    if ok:
        with FLOCK: FILES.pop(name, None)
        save()
    return ok, lines


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def send(self, code, body, ctype="application/json"):
        body = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

    def info(self):
        with FLOCK: files = {k: dict(v) for k, v in FILES.items()}
        return {"files": files, "demo": DEMO, "cap": CAP, "max": MAX_MB, **STATE}

    def reply(self, ok, lines): self.send(200, {"ok": ok, "lines": lines, **self.info()})

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/": return self.send(200, HTML, "text/html; charset=utf-8")
        if u.path == "/api/status":
            sync(); return self.send(200, self.info())
        if u.path == "/api/download":
            name = Path(parse_qs(u.query).get("name", [""])[0]).name
            ok, lines, data = do_download(name) if STATE["connected"] and name else (False, ["Sin conexión"], None)
            return self.send(200, data, "application/octet-stream") if ok else self.send(502, {"ok": False, "lines": lines})
        self.send(404, {"ok": False})

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        if n > MAX_MB * MB: return self.send(413, {"ok": False, "lines": [f"El archivo supera los {MAX_MB} MB"]})
        body, path = self.rfile.read(n), urlparse(self.path).path
        if path == "/api/connect": return self.reply(*connect())
        if not STATE["connected"]: return self.reply(False, ["Sin conexión: pulsa Reconectar"])
        if path == "/api/refresh":
            ok = sync(); return self.reply(ok, ["Lista actualizada desde el middleware"] if ok else ["No se pudo consultar al middleware"])
        if path == "/api/upload":
            name = Path(unquote(self.headers.get("X-Filename", "archivo"))).name
            return self.reply(*do_upload(name, body)) if name else self.reply(False, ["Nombre de archivo vacío"])
        if path == "/api/delete": return self.reply(*do_delete(Path(json.loads(body)["name"]).name))
        self.send(404, {"ok": False})


if __name__ == "__main__":
    connect()
    print(f"Interfaz lista en http://localhost:{PORT}  (estado: {STATE['detail']})")
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()