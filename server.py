from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.dns.dns_pb2 import ServerRequest
from protos.server.server_pb2_grpc import NotifyMainServServicer, add_NotifyMainServServicer_to_server
from protos.server.server_pb2 import InfoResponse, FileInfoResponse, BlocksDeletionResponse, ChunkMsg, OverwritingResponse, ReviveFilesResponse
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

replica_sftp = None
replica_ssh = None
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
    global used_blocks
    if value < chunks[0].min or value > chunks[-1].max:
        return #Posiblemente ya se eliminó
    
    for i in range(len(chunks) - 1, -1, -1):
        if value <= chunks[i].max:
            used_blocks -= chunks[i].max - value
            chunks[i].max = value
        else:
            used_blocks -= chunks[i].range()
            del chunks[i]        

class FileWatchdog(FileSystemEventHandler):
    event_queue = Queue()
    
    def on_moved(self, event):
        path = Path(event.dest_path)
        if path.suffix == ".bak": #Se movió un archivo de respaldo
            return
        self.event_queue.put(("MODIFY", path))
        
    def on_closed(self, event):
        path = Path(event.src_path)
        global total_blocks
        if path.suffix == ".temp": #Al crear el archivo temporal
            # Verifica si reemplazará un archivo
            if not Path(config["Filesystem"]['blocks_path'] + path.name.removesuffix(".temp")).exists():
                with file_table_lock:
                    total_blocks += 1
        
            
    def on_deleted(self, event):
        global total_blocks
        path = Path(event.src_path)
        if path.suffix == ".temp" or path.suffix == ".bak": #Se eliminó un archivo temporal
            return
        with file_table_lock:
            total_blocks -= 1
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
                num_block =file.name.split("_")[-1]
                root_name = file.name.removesuffix("_"+num_block)
                num_block = int(num_block)
                        
                global used_blocks
                with file_table_lock:
                    match operation:
                        case "MODIFY":
                            file_table.setdefault(root_name, [])
                            binary_fit(num_block, file_table[root_name])
                            print(f"Insertado archivo, chunks: {file_table[root_name]}")
                            
                            
                            with replica_lock:
                                with open(file) as f:
                                    remote_path = f.name + ".bak"
                                    if replica_sftp:
                                        try:
                                            replica_sftp.putfo(
                                            f,
                                            remote_path
                                        )
                                        except Exception as e:
                                            print(f"Error al replicar: {e}")
                        case "DELETE":
                            delete_from(num_block, file_table[root_name])
                            
                            #Se borró el archivo completo
                            if len(file_table[root_name]) == 0:
                                del file_table[root_name]
                                
                            with replica_lock:
                                remote_path = "./upload/" + file.name + ".bak"
                                if replica_sftp:
                                    try:
                                        replica_sftp.remove(
                                            remote_path
                                        )
                                    except:
                                        print("Error al replicar")
            finally:
                self._watchdog.event_queue.task_done()
                
    def build_file_table(self):
        global used_blocks
        path = Path(config['Filesystem']['blocks_path'])
        with file_table_lock:
            for file in path.iterdir():
                try:                    
                    num_block =file.name.split("_")[-1]
                    root_name = file.name.removesuffix("_"+num_block)
                    num_block = int(num_block)
                    
                    used_blocks += 1 #Se encontró un bloque sano
                    
                    if root_name not in file_table:
                        file_table[root_name] = []
                        
                    binary_fit(num_block, file_table[root_name])
                                                                    
                except ValueError:
                    #Este error se lanza cuando no se puede convertir el num_block por tener una extensión
                    print(f"El archivo {file.name} no debería existir. Borrando")           
                    file.unlink()
                    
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
    
    def heartbeat(self, request, context):
        print("beat")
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

        files = list(path.iterdir())

        temps = {f.name[:-5] for f in files if f.is_file() and f.name.startswith(request.filename) and f.name.endswith(".temp")}

        written_blocks = 0
        
        for f in files:
            if not f.is_file() or not f.name.startswith(request.filename):
                continue

            if f.name.endswith(".temp"): #Renombra el temporal
                written_blocks += 1
                f.replace(f.with_suffix(""))
            elif f.name not in temps:
                f.unlink() #Elimina archivos sobrantes
          
        with file_table_lock:    
            return OverwritingResponse(written_blocks = written_blocks, real_free_blocks = total_blocks - used_blocks)
    
    def rollback_file(self, request, context):
        if request.filename not in file_table.keys():
            return OverwritingResponse(written_blocks = 0, real_free_blocks = total_blocks - used_blocks)
        
        path = Path(config['Filesystem']['blocks_path'])
        
        #Elimina los temporales
        written_blocks = 0
        for f in path.iterdir():
            if f.is_file() and f.name.startwith(request.filename) and f.name.endswith(".temp"):
                f.unlink()
                written_blocks += 1
        with file_table_lock:       
            return OverwritingResponse(written_blocks = written_blocks, real_free_blocks = total_blocks - used_blocks)
        
    def delete_file(self, request, context):
        if request.filename not in file_table.keys():
            return BlocksDeletionResponse(remain_blocks=total_blocks-used_blocks, previous_free_blocks = total_blocks-used_blocks, total_blocks = total_blocks)
        
        path = config['Filesystem']['blocks_path'] + request.filename + "_"
        blocks = sorted(request.blocks, reverse=True) #Ordena de mayor a menor
        
        print(f"Eliminando {blocks}")
        
        with file_table_lock:
            for block in blocks:
                if block > file_table[request.filename][1]: #El bloque a eliminar no está en este servidor
                    continue
                
                full_path = path + block
                os.remove(full_path)
        
        return BlocksDeletionResponse(remain_blocks=total_blocks-used_blocks)
    
    def update_replica(self, request, context):
        USR = "usr1"
        
        replica_ip = request.replica_ip.split(":")[0]
    
        
        global replica_sftp
        global replica_ssh
        with replica_lock:
            if replica_ssh is not None:
                replica_ssh.close()
            replica_ssh = paramiko.SSHClient()
            replica_ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            
            replica_ssh.connect(
                hostname=replica_ip,
                port=22,
                username=USR,
                key_filename="nube_key"
            )
            
            if replica_sftp is not None:
                replica_sftp.close()
        
            replica_sftp = replica_ssh.open_sftp()
            
        print(f"Replica establecida para {replica_ip}") 
                   
        
        return Empty()
    
    def revive(self, request, context):
        bak_files = list([f for f in Path(config["Filesystem"]['blocks_path']).iterdir() if f.is_file() and f.name.endswith(".bak")])
        files = set()
        for file in bak_files:
            file.rename(file.with_suffix(""))
            files.add("_".join(file.name.split("_")[:-1]))
        
        return ReviveFilesResponse(files=files)
        
def handle_notifications(ip, port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    servicer = Notifier()
    add_NotifyMainServServicer_to_server(servicer, server)
    server.add_insecure_port(f"{ip}:{port}")
    server.start()
    
    print(f"Esperando notificaciones en {ip}:{port}")

    return server
    
def startup():
	daemon = ConsistencyDaemon(config['Filesystem']['blocks_path'])
	daemon.build_file_table
	daemon.start()
	with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
		s.connect(("8.8.8.8", 0)) # Asignar un puerto libre automaticamente
		ip_local, puerto_local = s.getsockname()
  
	with grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}") as channel:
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
			with grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}") as channel:
				stub = DomainNameServiceStub(channel)
				stub.delete_srv(ServerRequest(srv_ip=str(ip_local), srv_port=str(puerto_local)))
            
			print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
			srv_notifier.stop(5)
			print("Servidor detenido.")
    
if __name__ == "__main__":
    load_dotenv()
    startup()
