from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.dns.dns_pb2 import ServerRequest
from protos.server.server_pb2_grpc import NotifyMainServServicer, add_NotifyMainServServicer_to_server
from protos.server.server_pb2 import InfoResponse, FileInfoResponse, AckResponse2
from concurrent import futures
import grpc
import os
import socket
from dotenv import load_dotenv
from threading import Thread, Lock
import time
import configparser
from google.protobuf.empty_pb2 import Empty
from pathlib import Path
from queue import Queue
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from shared import BLOCK_SIZE

middle_ip = ""
config = configparser.ConfigParser()
config.read("server.config")

total_blocks = config['Filesystem'].getint('size') // BLOCK_SIZE
file_table_lock = Lock()
file_table = {} # {filename: [min_block, max_block]}

class FileWatchdog(FileSystemEventHandler):
    event_queue = Queue()
    
    def on_closed(self, event):
        path = Path(event.src_path)
        if path.suffix == ".swp": #No admite archivos temporales
            return
        self.event_queue.put(("MODIFY", path))
            
    def on_deleted(self, event):
        path = Path(event.src_path)
        if path.suffix == ".swp": #No admite archivos temporales
            return
        self.event_queue.put(("DELETE", path))
        
           
class ConsistencyDaemon(Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self._pending = Queue()
        self._watchdog = FileWatchdog()
    
    def _update_fs(self):
        while True:
            #Extrae la siguiente operación
            operation, file = self._watchdog.event_queue.get()
            
            try:
                num_block =file.name.split("_")[-1]
                root_name = file.name.removesuffix("_"+num_block)
                num_block = int(num_block)
                        
                with file_table_lock:
                    match operation:
                        case "MODIFY":
                            #El archivo ya había sido creado, es decir, solo se modificó
                            if root_name in file_table.keys():
                                #Verifica si el número de bloque es menor que el mínimo o mayor que el máximo 
                                #file_table[root_name][0] = min(file_table[root_name][0], num_block)
                                file_table[root_name][1] = max(file_table[root_name][1], num_block)
                                print(file_table)
                                continue
                                                
                            #El archivo no existía, entonces se crea
                            file_table[root_name] = [num_block, num_block]
                            print(file_table)
                        case "DELETE":
                            #Verifica si el número de bloque es menor que el mínimo o mayor que el máximo
                            
                            #Solo había un bloque
                            if file_table[root_name][0] == file_table[root_name][1]:
                                del file_table[root_name]
                            #Se borró el bloque máximo
                            elif file_table[root_name][1] == num_block:
                                file_table[root_name][1] -= 1
                            else:
                                print("Pánico nos atacaaaan")
            finally:
                self._watchdog.event_queue.task_done()
                
    def run(self):
        observer = Observer()
        observer.schedule(
            self._watchdog,
            config['Filesystem']['blocks_path'],
            recursive = False
        )
        observer.start()
        try:
            self._update_fs()
        except KeyboardInterrupt:
            print("Deteniendo Consistency Daemon")
        finally:
            observer.stop()
            observer.join()
            
class Notifier(NotifyMainServServicer):
    def notify(self, request, context):
        global middle_ip
        middle_ip = request.middle_ip
        print(f"Se actualizó la ip del middleware: {middle_ip}")
        
        return InfoResponse(used_blocks = 0, free_blocks = total_blocks)
    
    def get_file_info(self, request, context):
         constraints = file_table.get(request.filename, [-1, -1])
         return FileInfoResponse(min_block = constraints[0], max_block = constraints[1])
     
    def delete_file(self, request, context):
          return AckResponse2()
        
def handle_notifications(ip, port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    servicer = Notifier()
    add_NotifyMainServServicer_to_server(servicer, server)
    server.add_insecure_port(f"{ip}:{port}")
    server.start()
    
    print(f"Esperando notificaciones en {ip}:{port}")

    return server
    
def startup():
	with grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}") as channel:
		stub = DomainNameServiceStub(channel)
		with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
			s.connect(("8.8.8.8", 0)) # Asignar un puerto libre automaticamente
			ip_local, puerto_local = s.getsockname()
		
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
		ConsistencyDaemon().start()
		try:
			srv_notifier.wait_for_termination()
		except KeyboardInterrupt:
			print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
			srv_notifier.stop(5)
			print("Servidor detenido.")
    
if __name__ == "__main__":
    load_dotenv()
    startup()
