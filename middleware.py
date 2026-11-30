# El arreglo 'ip_srvs' para cada archivo se actualiza bajo demanda

from protos.middleware.fileservice_pb2_grpc import FileServiceServicer, add_FileServiceServicer_to_server
from protos.middleware.fileservice_pb2 import UploadResponse, DownloadResponse, NodeData
from protos.dns.dns_pb2 import ServerRequest, KnownServicesRequest
from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.server.server_pb2_grpc import NotifyMainServStub
from protos.server.server_pb2 import Notification, FileRequest, BlocksDeletionRequest
from math import ceil
from concurrent import futures
import grpc
import time
import os
from threading import Thread, Lock, Event
from dotenv import load_dotenv
from sortedcontainers import SortedDict
from shared import BLOCK_SIZE, UploadCodes, GRPCChannelMannager
import socket
import configparser

CLEAN_FILE = 0
DIRTY_FILE = 1

File_table = {} # {filename: [total_blocks_file, dirty_bit, [ip_srvs]]} -> Debe ser persistida en memoria
file_table_lock = Lock()
known_servs = None

total_free_blocks = 0 # No olvidar decrementar
total_free_blocks_lock = Lock()

tree_block = TreeBlock()

config = configparser.ConfigParser()
config.read("middleware.config")

class TreeBlock():
	def __init__():
		self._tree_block = SortedDict() # {bloques_libres: [(bloques_totales,"ip:puerto")]}
		self._tree_lock = Lock()
	
	def insert(self, key: int, value: tuple):
		with self._tree_lock:
			if key in self._tree_block:
				self._tree_block[key].append(value)
			else:
				self._tree_block[key] = [value]
	
	def remove(self, key: int, value: tuple):
		with self._tree_lock:
			node = self._tree_block.get(key, None)
			if node and value in node:
				node.remove(value)
				if not node:
					del self._tree_block[key]
			else:
				raise ValueError("Key o value inválidos")
	
	def get_max(self) -> tuple | None:
		with self._tree_lock:
			try:
				max_key = self._tree_block.keys(-1)
				max_ = self.__tree_block[max_key].pop()
				if not node:
					del self._tree_block[key]
			except IndexError:
				return None
				
		return max_key, max_	

class FileService(FileServiceServicer):
	
	def subir_archivo(self, request, context):
		global total_free_blocks
		filename = request.nombre_archivo
		file_size = request.tam_archivo
		clave = request.clave
		
		exist = UploadCodes._ABSENT_FILE.value
		needed_blocks = ceil(file_size / BLOCK_SIZE)
		dist_nodes = []
		with file_table_lock:
			file_status = File_table.get(filename, [0,0, []]) # TODO
			if file_status[1] == DIRTY_FILE:
				return UploadResponse(ack=UploadCodes._IN_USE.value, nodes=[])
			File_table[filename][1] = DIRTY_FILE
		
		global tree_block
		if file_status[0] != 0: #El archivo existe porque tiene bloques
			if needed_blocks < file_status[0]:
				# Hacer broadcast a todos los servidores para eliminar bloques que ya no se necesitan
				blocks_to_delete = [i for i in range(needed_blocks, file_status[0] + 1)]
				message = BlocksDeletionRequest(filename = Path(filename).stem, blocks = blocks_to_delete)
				returns = known_servs.broadcast("delete_file", message)			
				exist = UploadCodes._PRESENT_FILE.value #
				
				for ip, remain_blocks in returns:
					if remain_blocks > 0:
						tree_block.remove(,(total_blocks, ip))
						
							if srv_addr == ip:
								heappush_max(heap_block, (remain_blocks, free_blocks+used_blocks-remain_blocks, srv_addr))
			else:
				# Falta condicion para cuando se expanda el archivo existente
				needed_blocks -= file_status[0]	
				return self.distribute(needed_blocks, reupload=True)
						
		#El archivo no existía, verificar tamaño del archivo
		return self.distribute(needed_blocks)
		
	def confirm_upload(self, request, context):
		pass
			
	def distribute(needed_blocks, reupload=False):
		global total_free_blocks
		with total_free_blocks_lock:
			if total_free_blocks - needed_blocks < 0:
				return  UploadResponse(ack=UploadCodes._OUT_STORAGE.value, nodes=[])
			total_free_blocks -= needed_blocks
			
		if not reupload:
			with file_table_lock:
				File_table[filename] = [needed_blocks, DIRTY_FILE, []]
		
		global tree_block
		# Seleccion de nodos por Worst-Fit
		while needed_blocks != 0:
			free_blocks, total_blocks, srv_addr = tree_block.get_max()
			file_block_used = min(needed_blocks, free_blocks)
				
			dist_nodes.append(NodeData(srv_addr=srv_addr, nblocks_to_use=file_block_used))
			File_table[filename][2].append(srv_addr)
			needed_blocks -= file_block_used
				
			if free_blocks > file_block_used:
				free_blocks -= file_block_used
				used_blocks += file_block_used
				# Hacer PING para actualizar bajo demanda
				tree_block.insert(free_blocks, (total_blocks, srv_addr))
				
		return UploadResponse(ack=exist, nodes=dist_nodes)

	def descargar_archivo(self, request, context): # recordar lock
		filename = request.nombre_archivo
		clave = request.clave
		
		file_status = File_table.get(filename, None)
		return DownloadResponse(num_bloques = file_status[0] if file_status else -1) # TODO

class StorageDaemon(Thread):
	
	def __init__(self, channel, stub):
		super().__init__(daemon=True)
		self._channel = channel
		self._stub = stub
		self._stop_event =  Event()
		
	def run(self):
		global known_servs
		while not self._stop_event.is_set():
			resp = self._stub.get_known_services(KnownServicesRequest(get_first = False))
			known_servs.update_servers(resp.services, resp.alive, NotifyMainServStub)
			time.sleep(1)
		self._channel.close()
				
def notifyArrival(local_ip : str):
	global total_free_blocks
	message = Notification(middle_ip = local_ip)
	responses = known_servs.broadcast("notify", message)
	for server_addr, resp in responses:
		tree_block.insert(resp.free_blocks,(resp.used_blocks+resp.free_blocks, server_addr))
		total_free_blocks += resp.free_blocks
			
def serve():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(("8.8.8.8", 0))
        ip_local, _ = s.getsockname()
        
    try: 
        channel = grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}")
        stub = DomainNameServiceStub(channel)
        resp = stub.register_main_srv(ServerRequest(srv_ip = ip_local), timeout=5)
    except grpc.RpcError as e:
        print("Error al registrar el middleware en el DNS")
        print(e.code(), e.details())
        return
    
    global known_servs
    known_servs = GRPCChannelMannager(resp.services, NotifyMainServStub)
    notifyArrival(ip_local)
    
    daemon = StorageDaemon(channel, stub)
    daemon.start() #Invoca al demonio 😈
    
    fs_server = grpc.server(futures.ThreadPoolExecutor(max_workers=config['Connections'].getint('fs_workers')))
    fs_servicer = FileService()
    add_FileServiceServicer_to_server(fs_servicer, fs_server)
    
    auth_server = grpc.server(futures.ThreadPoolExecutor(max_workers=config['Connections'].getint('auth_workers')))
    #auth_servicer = AuthService()
    #add_AuthServiceServicer_to_server(auth_servicer, auth_server)

    fs_server.add_insecure_port(f"{ip_local}:{5050}")
    fs_server.start()
    
    auth_server.add_insecure_port(f"{ip_local}:{5051}")
    auth_server.start()
    
    print("-"*50)
    print(f"Servicio de Middleware y Atutenticación escuchando en {ip_local}")
    print("-"*50)
    
    try:
        fs_server.wait_for_termination()
        auth_server.wait_for_termination()
    except KeyboardInterrupt:
        print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
        fs_server.stop(5)
        auth_server.stop(5)
        daemon._stop_event.set()
        daemon.join()
        print("Middleware detenido.")

if __name__ == "__main__":
	load_dotenv()
	serve()
