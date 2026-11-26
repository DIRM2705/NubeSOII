
import os
import queue
import threading

from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

DIRECTORIO = "/srv/sftp/uploads"
DELETE_GRACE = 0.5  # Segundos para detectar reemplazos

event_queue = queue.Queue()

datos = {}
datos_lock = threading.Lock()

# Estado de los archivos conocidos
known_files = set()
pending_create = set()
pending_delete = {}

state_lock = threading.Lock()


def actualizar_datos(operacion, ruta):
    nombre = os.path.basename(ruta)

    if operacion == "CREATE":
        try:
            with open(ruta, "r", encoding="utf-8") as f:
                contenido = f.read()

            with datos_lock:
                datos[nombre] = contenido

            print(f"[CREATE] {nombre}")

        except (OSError, UnicodeDecodeError) as e:
            print(f"[ERROR] {nombre}: {e}")

    elif operacion == "DELETE":
        with datos_lock:
            datos.pop(nombre, None)

        print(f"[DELETE] {nombre}")


class FileHandler(FileSystemEventHandler):

    def cancelar_eliminacion(self, ruta):
        timer = pending_delete.pop(ruta, None)

        if timer:
            timer.cancel()

    def confirmar_eliminacion(self, ruta):
        with state_lock:
            pending_delete.pop(ruta, None)

            if ruta in known_files:
                known_files.remove(ruta)
                event_queue.put(("DELETE", ruta))

    def programar_eliminacion(self, ruta):
        with state_lock:
            pending_create.discard(ruta)

            if ruta not in known_files:
                return

            self.cancelar_eliminacion(ruta)

            timer = threading.Timer(
                DELETE_GRACE,
                self.confirmar_eliminacion,
                args=(ruta,)
            )

            pending_delete[ruta] = timer
            timer.start()

    def on_created(self, event):
        if event.is_directory:
            return

        ruta = os.path.abspath(event.src_path)

        with state_lock:
            self.cancelar_eliminacion(ruta)

            if ruta not in known_files:
                pending_create.add(ruta)

    def on_closed(self, event):
        if event.is_directory:
            return

        ruta = os.path.abspath(event.src_path)

        with state_lock:
            if ruta in pending_create and ruta not in known_files:
                pending_create.remove(ruta)
                known_files.add(ruta)

                event_queue.put(("CREATE", ruta))

    def on_deleted(self, event):
        if event.is_directory:
            return

        self.programar_eliminacion(
            os.path.abspath(event.src_path)
        )

    def on_moved(self, event):
        if event.is_directory:
            return

        origen = os.path.abspath(event.src_path)
        destino = os.path.abspath(event.dest_path)

        # El origen deja de existir
        self.programar_eliminacion(origen)

        # El destino puede ser una actualización
        # o la creación de un archivo nuevo
        with state_lock:
            self.cancelar_eliminacion(destino)

            if destino not in known_files:
                known_files.add(destino)
                pending_create.discard(destino)

                event_queue.put(("CREATE", destino))


# Cargar archivos existentes al iniciar
def cargar_estado_inicial():
    with os.scandir(DIRECTORIO) as archivos:
        for archivo in archivos:
            if archivo.is_file():
                ruta = os.path.abspath(archivo.path)

                known_files.add(ruta)

                try:
                    with open(ruta, "r", encoding="utf-8") as f:
                        datos[archivo.name] = f.read()
                except (OSError, UnicodeDecodeError):
                    pass


cargar_estado_inicial()

# Iniciar monitor
observer = Observer()
observer.schedule(
    FileHandler(),
    DIRECTORIO,
    recursive=False
)

observer.start()

print(f"Monitoreando: {DIRECTORIO}")

try:
    while True:
        operacion, ruta = event_queue.get()

        try:
            actualizar_datos(operacion, ruta)
        finally:
            event_queue.task_done()

except KeyboardInterrupt:
    print("Deteniendo monitor...")

finally:
    observer.stop()
    observer.join()

    # Cancelar temporizadores pendientes
    with state_lock:
        for timer in pending_delete.values():
            timer.cancel()
