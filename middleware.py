from protos.middleware.fileservice_pb2_grpc import FileServiceServicer, add_FileServiceServicer_to_server
from protos.middleware.fileservice_pb2 import UploadResponse, DownloadResponse, NodeData
from protos.middleware.authservice_pb2_grpc import AuthenticationServiceServicer, add_AuthenticationServiceServicer_to_server 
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
from sortedcontainers import SortedDict, SortedList
from shared import BLOCK_SIZE, UploadCodes, GRPCChannelMannager
import socket
import configparser
from google.protobuf.empty_pb2 import Empty

CLEAN_FILE = 0
DIRTY_FILE = 1

File_table = {} # {filename: [total_blocks_file, dirty_bit, set(ip_srvs)]} -> Debe ser persistida en memoria
file_table_lock = Lock()
known_servs = None

total_free_blocks = 0 # No olvidar decrementar
total_free_blocks_lock = Lock()

class TreeBlock():
	def __init__(self):
		self._tree_block = SortedDict() # {bloques_libres: "ip:puerto"}
		self._tree_lock = Lock()
	
	def insert(self, key: int, value: str):
		with self._tree_lock:
			if not key in self._tree_block:
				self._tree_block[key] = set()
    
			self._tree_block[key].add(value)
			print(self._tree_block)
	
	def remove(self, value: str):
		with self._tree_lock:
			for key, value_set in self._tree_block.items():
				if value in value_set:
					self._tree_block[key].remove(value)
					if not self._tree_block[key]:
						del self._tree_block[key]
					print(self._tree_block)
					return
			
		raise ValueError("value inválido")
	
	def get_max(self) -> tuple | None:
		with self._tree_lock:
			try:
				max_key = self._tree_block.keys()[-1]
				max_ = self._tree_block[max_key].pop()
				if not self._tree_block[max_key]:
					del self._tree_block[max_key]
			except IndexError:
				return None
				
		return max_key, max_	

tree_block = TreeBlock()

config = configparser.ConfigParser()
config.read("middleware.config")

class FileService(FileServiceServicer):
	
	def subir_archivo(self, request, context):
		global total_free_blocks
		filename = request.nombre_archivo
		file_size = request.tam_archivo
	
		needed_blocks = ceil(file_size / BLOCK_SIZE)
	
		with file_table_lock:
			file_status = File_table.get(filename, [0,0, set()]) # TODO
			if file_status[1] == DIRTY_FILE:
				return UploadResponse(ack=UploadCodes._IN_USE.value, nodes=[])

			file_status[1] = DIRTY_FILE
			File_table[filename] = file_status
		
		if file_status[0] != 0: #El archivo existe porque tiene bloques
			results = known_servs.multicast(file_status[-1], "get_file_info", FileRequest(filename=filename))
			if needed_blocks < file_status[0]:
				for ip, resp in results:
					freed_blocks = 0
					chunk_id = len(resp.chunk_list)-1
					while chunk_id > -1:
						if needed_blocks <= resp.chunk_list[chunk_id].max:
							freed_blocks += resp.chunk_list[chunk_id].max - needed_blocks
							break
						freed_blocks += resp.chunk_list[chunk_id].max - resp.chunk_list[chunk_id].min + 1
						chunk_id -= 1
					try:
						tree_block.remove(ip)
					finally:
						if resp.remain_blocks > 0:
							tree_block.insert(freed_blocks, ip)
								
					if chunk_id != -1:
						break	
			else:
				# Falta condicion para cuando se expanda el archivo existente
				needed_blocks -= file_status[0]	
				return self.distribute(needed_blocks, reupload=True)		
		#El archivo no existía, verificar tamaño del archivo
		return self.distribute(needed_blocks)
		
	def confirm_upload(self, request, context):
		with file_table_lock:
			if request.filename not in File_table.keys():
				return Empty()

			addresses = request.srv_addr
			if request.status: #Se subieron todos los bloques
				resp = known_servs.multicast(addresses, "commit_file", FileRequest(filename = request.filename))
				file_blocks = 0
				for srv_addr, node_data in resp:
					File_table[request.filename][2].add(srv_addr)
					file_blocks += node_data.written_blocks
     
				File_table[request.filename][0] = file_blocks
			else: #Algún bloque no se subió
				resp = known_servs.multicast(addresses, "rollback_file", FileRequest(filename = request.filename))
				for srv_addr, node_data in resp:
					# Written blocks dice cuantos archivos temporales se borraron
					# Sí no borró ninguno, el archivo es consistente en ese servidor, si borró -1 el archivo no existía en el servidor 
					if node_data.written_blocks == -1:
						tree_block.remove(srv_addr)
						tree_block.insert(node_data.real_free_blocks, srv_addr)
			
			print(File_table[request.filename])
			if File_table[request.filename][0] == 0:
				del File_table[request.filename]
			else:
				File_table[request.filename][1] = CLEAN_FILE

		return Empty()
			
	def distribute(self, needed_blocks : int, reupload=False):
		global total_free_blocks
		with total_free_blocks_lock:
			if total_free_blocks - needed_blocks < 0:
				return  UploadResponse(ack=UploadCodes._OUT_STORAGE.value, nodes=[])
			total_free_blocks -= needed_blocks
		
		global tree_block
		dist_nodes = []
		# Seleccion de nodos por Worst-Fit
		min_block = 0
		while needed_blocks != 0:
			free_blocks, srv_addr = tree_block.get_max()

			file_block_used = min(needed_blocks, free_blocks)
   
			max_block = min_block + file_block_used - 1
				
			dist_nodes.append(NodeData(srv_addr=srv_addr, min=min_block, max=max_block))
   
			min_block += file_block_used
			needed_blocks -= file_block_used
				
			if free_blocks > file_block_used:
				free_blocks -= file_block_used
				# Hacer PING para actualizar bajo demanda
				tree_block.insert(free_blocks, srv_addr)
		exist = UploadCodes._PRESENT_FILE if reupload else UploadCodes._ABSENT_FILE	
		return UploadResponse(ack=exist.value, nodes=dist_nodes)

	def descargar_archivo(self, request, context):
		with file_table_lock:
			filename = request.nombre_archivo
			file_status = File_table.get(filename, None)
			#TODO: Verificar que el servidor responde, enviar réplica sino
			return DownloadResponse(num_bloques = file_status[0] if file_status else -1)

	def eliminar_archivo(self, request, context):
		with file_table_lock:
			file_data = File_table.get(request.filename, None)
			if file_data is None:
				return Empty
			srv_addrs = file_data[-1]
			resp = known_servs.multicast(srv_addrs, "delete_file", FileRequest(filename = request.filename))
   
			# Actualizar los serviodres involucrados
   
			del file_data[request.filename]
		return Empty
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
		tree_block.insert(resp.free_blocks,server_addr)
		total_free_blocks += resp.free_blocks
			
def serve():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(("8.8.8.8", 0))
        ip_local, _ = s.getsockname()
        
    try: 
        channel = grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}")
        stub = DomainNameServiceStub(channel)
        register_data = stub.register_main_srv(ServerRequest(srv_ip = ip_local), timeout=5)
        resp = register_data.known_services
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
