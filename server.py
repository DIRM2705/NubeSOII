from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.dns.dns_pb2 import ServerRequest
from protos.server.server_pb2_grpc import NotifyMainServServicer, add_NotifyMainServServicer_to_server, NotifyMainServStub
from protos.server.server_pb2 import InfoResponse, FileInfoResponse, BlocksDeletionResponse, ChunkMsg, OverwritingResponse, ReviveFilesResponse, ReplicationRequest, ReplicationResponse, ServerFileEntry, ServerFilesResponse
from concurrent import futures
import grpc
import os
import socket
from dotenv import load_dotenv
from threading import Thread, Lock
import configparser
from pathlib import Path
from queue import Queue
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from shared import BLOCK_SIZE
from google.protobuf.empty_pb2 import Empty
import paramiko
 
middle_ip = ""
config = configparser.ConfigParser()
config.read("server.config")
 
total_blocks = config['Filesystem'].getint('size') // BLOCK_SIZE
used_blocks = 0
file_table_lock = Lock()
file_table = {} # {filename: [chunks]}
 
replica_channel = None
replica_stub = None
replica_lock = Lock()
 
class Chunk:
    def __init__(self, initial_value : int):
         self.min = initial_value
         self.max = initial_value
 
    def merge(self, other : 'Chunk'):
        assert self.min - 1 == other.max or self.max + 1 == other.min
 
        #Unión por la derecha p.ej other = [0, 1] self = [2, 3]
        if self.min > other.max:
            self.min = other.min
        else: #Union por la izquierda
            self.max = other.max
 
    def fit(self, value : int) -> bool: #Intenta meter el valor
        if value == self.min -1: #Alarga el rango inferior
            self.min -= 1
            return True
        elif value == self.max + 1: #Alarga el rango superior
            self.max += 1
            return True
        else:
            return value >= self.min and value <= self.max
 
    def range(self):
        return self.max - self.min
 
def binary_search(value : int, chunks : list[Chunk]) -> tuple[bool, int]:
    lo = 0
    high = len(chunks) - 1
    mid = (lo + high) // 2
 
    while high >= lo:
        if chunks[mid].fit(value):
            #Unir a la derecha o izquierda
            if mid + 1 < len(chunks) and chunks[mid].max + 1 == chunks[mid + 1].min:
                chunks[mid].merge(chunks[mid + 1])
                del chunks[mid + 1]
            if mid > 0 and chunks[mid - 1].max + 1 == chunks[mid].min:
                chunks[mid - 1].merge(chunks[mid])
                del chunks[mid]
            return True, mid
 
        if value < chunks[mid].min:
            high = mid - 1
        else:
            lo = mid + 1
 
        mid = (lo + high) // 2
 
    #No se encontró ningún chunk
    return False, lo
 
def binary_fit(value : int, chunks : list):
    if len(chunks) == 0: #Lista vacía
        chunks.append(Chunk(value))
        return
 
    found, insert_val = binary_search(value, chunks)
 
    if not found:
        new_chunk = Chunk(value)
        chunks.insert(insert_val, new_chunk)
 
def delete_from(value : int, chunks : list[Chunk]):
    for i, chunk in enumerate(chunks):
        if chunk.min <= value <= chunk.max:
            if chunk.min == chunk.max: #Era el único bloque del rango
                del chunks[i]
            elif value == chunk.min:
                chunk.min += 1
            elif value == chunk.max:
                chunk.max -= 1
            else: #Está en medio, se parte el rango en dos
                right = Chunk(value + 1)
                right.max = chunk.max
                chunk.max = value - 1
                chunks.insert(i + 1, right)
            return
    #Posiblemente ya se eliminó
 
def update_used_blocks(): #Llamar con file_table_lock adquirido
    global used_blocks
    used_blocks = sum(c.range() + 1 for chunks in file_table.values() for c in chunks)
 
def parse_block(name : str): #"archivo_3" -> ("archivo", 3)
    root_name, sep, num_block = name.rpartition("_")
    if not sep or not num_block.isdigit():
        return None
    return root_name, int(num_block)
 
def is_block_of(name : str, filename : str) -> bool:
    parsed = parse_block(name)
    return parsed is not None and parsed[0] == filename
 
class FileWatchdog(FileSystemEventHandler):
    event_queue = Queue()
 
    def on_moved(self, event):
        path = Path(event.dest_path)
        if path.suffix == ".bak" or path.suffix == ".temp": #Se movió un archivo de respaldo
            return
        self.event_queue.put(("MODIFY", path))
 
    def on_deleted(self, event):
        path = Path(event.src_path)
        if path.suffix == ".temp" or path.suffix == ".bak": #Se eliminó un archivo temporal
            return
        self.event_queue.put(("DELETE", path))
 
class ConsistencyDaemon(Thread):
    def __init__(self, observed_path : str):
        super().__init__(daemon=True)
        self._watchdog = FileWatchdog()
        self._observed_path = observed_path
 
    def _update_fs(self):
        while True:
            #Extrae la siguiente operación
            operation, file = self._watchdog.event_queue.get()
 
            print(f"[{operation}] - {file.name}")
 
            try:
                parsed = parse_block(file.name)
                if parsed is None:
                    continue
                root_name, num_block = parsed
 
                with file_table_lock:
                    match operation:
                        case "MODIFY":
                            if not file.exists(): #Se borró antes de procesarlo
                                continue
                            file_table.setdefault(root_name, [])
                            binary_fit(num_block, file_table[root_name])
                            print(f"Insertado archivo, chunks: {file_table[root_name]}")
                        case "DELETE":
                            if root_name in file_table:
                                delete_from(num_block, file_table[root_name])
 
                                #Se borró el archivo completo
                                if len(file_table[root_name]) == 0:
                                    del file_table[root_name]
                    update_used_blocks()
                send_replica(operation, root_name, num_block, file if operation == "MODIFY" else None)
 
            except Exception as e: #Un error no debe detener el daemon
                print(f"Error procesando {operation} {file.name}: {e}")
 
            finally:
                self._watchdog.event_queue.task_done()
 
    def build_file_table(self):
        path = Path(config['Filesystem']['blocks_path'])
        with file_table_lock:
            for file in path.iterdir():
                if file.suffix == ".bak": #Los respaldos se conservan
                    continue
                try:
                    num_block =file.name.split("_")[-1]
                    root_name = file.name.removesuffix("_"+num_block)
                    num_block = int(num_block)
 
                    if root_name not in file_table:
                        file_table[root_name] = []
 
                    binary_fit(num_block, file_table[root_name])
 
                except ValueError:
                    #Este error se lanza cuando no se puede convertir el num_block por tener una extensión
                    print(f"El archivo {file.name} no debería existir. Borrando")
                    file.unlink()
 
            update_used_blocks() #Se cuentan los bloques sanos
            print("Archivos recuperados:", file_table)
 
    def run(self):
        observer = Observer()
        observer.schedule(
            self._watchdog,
            self._observed_path,
            recursive = False
        )
        observer.start()
        self.build_file_table()
        try:
            self._update_fs()
        except KeyboardInterrupt:
            print("Deteniendo Daemon")
        finally:
            observer.stop()
            observer.join()
 
class Notifier(NotifyMainServServicer):
    def notify(self, request, context):
        global middle_ip
        middle_ip = request.middle_ip
        print(f"Se actualizó la ip del middleware: {middle_ip}")
 
        return InfoResponse(used_blocks = used_blocks, free_blocks = total_blocks - used_blocks)
 
    def list_files(self, request, context):
        """Devuelve todos los archivos (bloques reales) que tiene este servidor.

        El middleware lo usa para reconstruir su tabla de archivos.
        Los respaldos (.bak) no están en file_table, así que no se reportan.
        """
        with file_table_lock:
            files = [
                ServerFileEntry(
                    filename = name,
                    chunk_list = [ChunkMsg(min_block = c.min, max_block = c.max) for c in chunks]
                )
                for name, chunks in file_table.items() if chunks
            ]
        return ServerFilesResponse(files = files)

    def heartbeat(self, request, context):
        return InfoResponse(used_blocks = used_blocks, free_blocks = total_blocks - used_blocks)
 
    def get_file_info(self, request, context):
        with file_table_lock:
            free_blocks = total_blocks - used_blocks
 
            if request.filename not in file_table.keys():
                return FileInfoResponse(chunk_list=[], remain_blocks = free_blocks)
            print(f"Datos para {request.filename}:", file_table[request.filename])
            chunk_list = []
 
            for chunk in file_table[request.filename]:
                chunk_list.append(ChunkMsg(min_block = chunk.min, max_block = chunk.max))
 
        return FileInfoResponse(chunk_list = chunk_list, remain_blocks = free_blocks)
 
    def commit_file(self, request, context):
        path = Path(config['Filesystem']['blocks_path'])
 
        #Los respaldos (.bak) son de otro servidor, no se tocan
        files = [f for f in path.iterdir() if f.is_file() and f.suffix != ".bak"]
 
        temps = {f.name[:-5] for f in files if f.suffix == ".temp" and is_block_of(f.name[:-5], request.filename)}
 
        written_blocks = 0
 
        for f in files:
            if f.suffix == ".temp":
                if f.name[:-5] in temps: #Renombra el temporal
                    written_blocks += 1
                    f.replace(f.with_suffix(""))
            elif is_block_of(f.name, request.filename) and f.name not in temps:
                f.unlink(missing_ok=True) #Elimina archivos sobrantes
 
        with file_table_lock:
            #Actualiza la tabla antes de responder
            file_table.pop(request.filename, None)
            for f in path.iterdir():
                if is_block_of(f.name, request.filename):
                    chunks = file_table.setdefault(request.filename, [])
                    binary_fit(parse_block(f.name)[1], chunks)
            update_used_blocks()
            return OverwritingResponse(written_blocks = written_blocks, real_free_blocks = total_blocks - used_blocks)
 
    def rollback_file(self, request, context):
        path = Path(config['Filesystem']['blocks_path'])
 
        #Elimina los temporales
        written_blocks = 0
        for f in path.iterdir():
            if f.is_file() and f.suffix == ".temp" and is_block_of(f.name[:-5], request.filename):
                f.unlink()
                written_blocks += 1
        with file_table_lock:
            return OverwritingResponse(written_blocks = written_blocks, real_free_blocks = total_blocks - used_blocks)
 
    def delete_file(self, request, context):
        path = Path(config['Filesystem']['blocks_path'])
        blocks = sorted(set(request.blocks), reverse=True) #Ordena de mayor a menor
 
        print(f"Eliminando {blocks}")
 
        with file_table_lock:
            previous_free_blocks = total_blocks - used_blocks
            chunks = file_table.get(request.filename, [])
 
            for block in blocks:
                if not any(c.min <= block <= c.max for c in chunks): #El bloque a eliminar no está en este servidor
                    continue
 
                (path / f"{request.filename}_{block}").unlink(missing_ok=True)
                delete_from(block, chunks)
 
            if not chunks:
                file_table.pop(request.filename, None)
            update_used_blocks()
 
            return BlocksDeletionResponse(remain_blocks = total_blocks - used_blocks, previous_free_blocks = previous_free_blocks, total_blocks = total_blocks)
 
    def update_replica(self, request, context):
        global replica_channel
        global replica_stub
 
        target = request.ip
 
        new_channel = grpc.insecure_channel(target)
        new_stub = NotifyMainServStub(new_channel)
 
        with replica_lock:
 
            old_channel = replica_channel
 
            replica_channel = new_channel
            replica_stub = new_stub
 
        if old_channel is not None:
            old_channel.close()
 
        print(f"Conexión gRPC con réplica establecida: {target}")
 
        #El nuevo sucesor necesita los bloques que ya existían
        for f in Path(config["Filesystem"]["blocks_path"]).iterdir():
            if f.is_file() and f.suffix not in (".bak", ".temp") and parse_block(f.name):
                FileWatchdog.event_queue.put(("MODIFY", f))
 
        return Empty()
 
    def replicate(self, request_iterator, context):
 
        try:
            first = next(request_iterator)
        except StopIteration:
            return ReplicationResponse(
                success=False,
                message="Stream vacío"
            )
 
        filename = first.filename
        block_number = first.block_number
        operation = first.operation
 
        if not filename or Path(filename).name != filename:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "Nombre de archivo inválido"
            )
 
        blocks_path = Path(config["Filesystem"]["blocks_path"])
 
        # La réplica almacena los bloques con extensión .bak
        replica_file = blocks_path / f"{filename}_{block_number}.bak"
 
        if operation == "DELETE":
 
            replica_file.unlink(missing_ok=True)
 
            print(f"Réplica eliminada: {replica_file.name}")
 
            return ReplicationResponse(
                success=True,
                message="Bloque eliminado"
            )
 
        if operation != "MODIFY":
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "Operación desconocida"
            )
 
        # Directorio temporal fuera del directorio observado
        import uuid
 
        temp_dir = blocks_path.parent / ".replication_tmp"
        temp_dir.mkdir(exist_ok=True)
 
        temp_file = temp_dir / f"{uuid.uuid4().hex}.temp"
 
        try:
            with open(temp_file, "wb") as output:
 
                output.write(first.data)
 
                for chunk in request_iterator:
 
                    if (chunk.operation != operation or
                        chunk.filename != filename or
                        chunk.block_number != block_number):
 
                        context.abort(
                            grpc.StatusCode.INVALID_ARGUMENT,
                            "Los datos del stream no corresponden al mismo bloque"
                        )
 
                    output.write(chunk.data)
 
            # Publicar el bloque cuando termine la transferencia
            temp_file.replace(replica_file)
 
            print(f"Réplica actualizada: {replica_file.name}")
 
            return ReplicationResponse(
                success=True,
                message="Bloque replicado correctamente"
            )
 
        except Exception:
            temp_file.unlink(missing_ok=True)
            raise
 
 
    def revive(self, request, context):
        """Convierte en bloques reales los respaldos del servidor caído.

        La tabla local y used_blocks se actualizan sin esperar al watchdog,
        para que heartbeat/get_file_info no anuncien capacidad incorrecta.
        """
        blocks_path = Path(config["Filesystem"]["blocks_path"])
        recovered_files = set()

        with file_table_lock:
            for bak_file in blocks_path.iterdir():
                if not bak_file.is_file() or bak_file.suffix != ".bak":
                    continue

                real_file = bak_file.with_suffix("")
                parsed = parse_block(real_file.name)
                if parsed is None:
                    print(f"Respaldo ignorado por nombre inválido: {bak_file.name}")
                    continue

                root_name, block_number = parsed

                # Si el bloque real ya existe, se conserva el real y se
                # elimina el respaldo redundante. Nunca se sobrescribe.
                if real_file.exists():
                    bak_file.unlink(missing_ok=True)
                else:
                    bak_file.replace(real_file)

                recovered_files.add(root_name)
                chunks = file_table.setdefault(root_name, [])
                binary_fit(block_number, chunks)

            update_used_blocks()

        print(
            f"Archivos recuperados desde .bak: {sorted(recovered_files)}; "
            f"bloques ocupados: {used_blocks}"
        )

        return ReviveFilesResponse(files=recovered_files)


def send_replica(operation, filename, block_number, file_path=None):
 
    with replica_lock:
        stub = replica_stub
 
    if stub is None:
        print("No hay servidor réplica conectado")
        return
 
    def generate_requests():
 
        if operation == "DELETE":
 
            yield ReplicationRequest(operation="DELETE", filename=filename, block_number=block_number)
            return
 
        with open(file_path, "rb") as file:
            while True:
                data = file.read(64 * 1024)
                if not data:
                    break
                yield ReplicationRequest(operation="MODIFY", filename=filename, block_number=block_number, data=data)
    try:
 
        response = stub.replicate(generate_requests(), timeout=30)
        print(response.message)
 
    except grpc.RpcError as e:
        print(f"Error al replicar mediante gRPC: {e}")
 
def handle_notifications(ip, port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4)) #Replicar no debe bloquear los heartbeats
    servicer = Notifier()
    add_NotifyMainServServicer_to_server(servicer, server)
    server.add_insecure_port(f"{ip}:{port}")
    server.start()
 
    print(f"Esperando notificaciones en {ip}:{port}")
 
    return server
 
def startup():
    daemon = ConsistencyDaemon(config['Filesystem']['blocks_path'])
    daemon.start()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(("8.8.8.8", 0)) # Asignar un puerto libre automaticamente
        ip_local, puerto_local = s.getsockname()
 
    with grpc.insecure_channel(f"{os.environ.get('DNS_NAME')}:{os.environ.get('DNS_PORT')}") as channel:
        stub = DomainNameServiceStub(channel)
 
        resp = stub.register(ServerRequest(srv_ip = str(ip_local), srv_port = str(puerto_local)))
 
        if resp.ack != 1:
            print(f"Error de registro {resp.ack}")
            return
 
        if not resp.ip.strip():
            print("No hay middleware registrado, esperando...")
        else:
            global middle_ip
            middle_ip = resp.ip
 
        srv_notifier = handle_notifications(ip_local, puerto_local)
        try:
            srv_notifier.wait_for_termination()
        except KeyboardInterrupt:
            with grpc.insecure_channel(f"{os.environ.get('DNS_NAME')}:{os.environ.get('DNS_PORT')}") as channel:
                stub = DomainNameServiceStub(channel)
                stub.delete_srv(ServerRequest(srv_ip=str(ip_local), srv_port=str(puerto_local)))
 
            print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
            srv_notifier.stop(5)
            print("Servidor detenido.")
 
if __name__ == "__main__":
    load_dotenv()
    startup()
