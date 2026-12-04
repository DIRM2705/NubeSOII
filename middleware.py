from protos.middleware.fileservice_pb2_grpc import FileServiceServicer, add_FileServiceServicer_to_server
from protos.middleware.fileservice_pb2 import UploadResponse, DownloadResponse, NodeData
from protos.middleware.authservice_pb2_grpc import AuthenticationServiceServicer, add_AuthenticationServiceServicer_to_server 
from protos.middleware.authservice_pb2 import AuthenticationResponse
from protos.dns.dns_pb2 import ServerRequest, KnownServicesRequest
from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.server.server_pb2_grpc import NotifyMainServStub
from protos.server.server_pb2 import Notification, FileRequest, ReplicaRequest
from math import ceil
from concurrent import futures
import grpc
import time
import os
from threading import Thread, Lock, Event
from dotenv import load_dotenv
from sortedcontainers import SortedDict, SortedList
from shared import BLOCK_SIZE, UploadCodes, DownloadCodes, GRPCChannelMannager
import socket
import configparser
from google.protobuf.empty_pb2 import Empty
from circular_list import CircularList

def DIRTY_FILE(ctrl_bit : int) -> bool:
    return ctrl_bit & 0x1 == 1

def DOWNLOADING(ctrl_bit : int) -> bool:
	return ctrl_bit & 0x2 == 2

def SET_DIRTY(ctrl_bit : int) -> int:
	return ctrl_bit | 0x1

def SET_CLEAN(ctrl_bit : int) -> int:
    return ctrl_bit & (~ 0x1)

def SET_DOWNLOAD(ctrl_bit : int) -> int:
    return ctrl_bit | 0x2

def CLEAR_DOWNLOAD(ctrl_bit : int) -> int:
    return ctrl_bit & (~0x2)


File_table = {} # {filename: [total_blocks_file, ctrl_bit, download_counter, set(ip_srvs)]} -> Debe ser persistida en memoria
file_table_lock = Lock()
known_servs = None
replica_cl = CircularList()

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
			if not self._tree_block:
				return None

			max_key = self._tree_block.keys()[-1]
			max_ = self._tree_block[max_key].pop()

			if not self._tree_block[max_key]:
				del self._tree_block[max_key]

			return max_key, max_

tree_block = TreeBlock()

config = configparser.ConfigParser()
config.read("middleware.config")

class FileService(FileServiceServicer):
	
	def subir_archivo(self, request, context):
		filename = request.nombre_archivo.rsplit('.', 1)[0]
		file_size = request.tam_archivo
	
		needed_blocks = ceil(file_size / BLOCK_SIZE)
	
		with file_table_lock:
			file_status = File_table.get(request.nombre_archivo, [0,0,0,set()]) # TODO
			if DIRTY_FILE(file_status[1]) or DOWNLOADING(file_status[1]):
				return UploadResponse(ack=UploadCodes._IN_USE.value, nodes=[])

			file_status[1] = SET_DIRTY(file_status[1])
			File_table[request.nombre_archivo] = file_status
		
		if file_status[0] != 0: #El archivo existe porque tiene bloques
			existing_blocks, remain_blocks = self.get_file_chunks(file_status[-1], filename)
			if needed_blocks < file_status[0]:
				for node_data in existing_blocks:
					print(node_data)
					if node_data.min >= needed_blocks:
						existing_blocks.remove(node_data)
						remain_blocks[node_data.srv_addr] += node_data.max - node_data.min + 1
					elif node_data.max > needed_blocks:
						remain_blocks[node_data.srv_addr] += node_data.max - needed_blocks
				
				for ip, free_blocks in remain_blocks.items():
					try:
						tree_block.remove(ip)
					finally:
						tree_block.insert(free_blocks, ip)
			else:
				# Falta condicion para cuando se expanda el archivo existente
				needed_blocks -= file_status[0]	
				return self.distribute(needed_blocks, existing_blocks=existing_blocks, min_block=file_status[0])		
		#El archivo no existía, verificar tamaño del archivo
		return self.distribute(needed_blocks)
		
	def confirm_upload(self, request, context):
		global File_table
		with file_table_lock:
			if request.filename not in File_table.keys():
				return Empty()

			addresses = request.srv_addr
			root_filename = request.filename.rsplit('.', 1)[0]
			if request.status: #Se subieron todos los bloques
				resp = known_servs.multicast(addresses, "commit_file", FileRequest(filename = root_filename))
				file_blocks = 0
				for srv_addr, node_data in resp:
					File_table[request.filename][-1].add(srv_addr)
					file_blocks += node_data.written_blocks
				File_table[request.filename][0] = file_blocks
			else: #Algún bloque no se subió
				resp = known_servs.multicast(addresses, "rollback_file", FileRequest(filename = root_filename))
				deleted_blocks = 0
				for srv_addr, node_data in resp:
					# Written blocks dice cuantos archivos temporales se borraron
					# Sí no borró ninguno, el archivo es consistente en ese servidor, si borró -1 el archivo no existía en el servidor 
					tree_block.remove(srv_addr)
					tree_block.insert(node_data.real_free_blocks, srv_addr)
					deleted_blocks += node_data.written_blocks
			print("Carga confirmada:", File_table[request.filename])
			if File_table[request.filename][0] == 0:
				del File_table[request.filename]
			else:
				File_table[request.filename][1] = SET_CLEAN(File_table[request.filename][1])

		
		return Empty()

	def confirm_download(self, request, context):
		with file_table_lock:
			if request.filename not in File_table.keys():
				return Empty()

			File_table[request.filename][2] -= 1
			if File_table[request.filename][2] == 0:
				File_table[request.filename][1] = CLEAR_DOWNLOAD(File_table[request.filename][1])
    
		return Empty()
				
			
	def distribute(self, needed_blocks : int, existing_blocks : list = [], min_block = 0):
		global total_free_blocks
		with total_free_blocks_lock:
			if total_free_blocks - needed_blocks < 0:
				return  UploadResponse(ack=UploadCodes._OUT_STORAGE.value, nodes=[])
		
		global tree_block
		dist_nodes = existing_blocks.copy()
		# Seleccion de nodos por Worst-Fit
		while needed_blocks > 0:
      
			free_blocks, srv_addr = tree_block.get_max()
			while not known_servs.enabled(srv_addr):
				free_blocks, srv_addr = tree_block.get_max()
    
			result = tree_block.get_max()

			if result is None:
				return UploadResponse(
					ack=UploadCodes._OUT_STORAGE.value,
					nodes=[]
				)

			free_blocks, srv_addr = result

			while not known_servs.enabled(srv_addr):
				result = tree_block.get_max()

				if result is None:
					return UploadResponse(
						ack=UploadCodes._OUT_STORAGE.value,
						nodes=[]
					)

			file_block_used = min(needed_blocks, free_blocks)
   
			max_block = min_block + file_block_used - 1
				
			dist_nodes.append(NodeData(srv_addr=srv_addr, min=min_block, max=max_block))
   
			print(f"Asignados {file_block_used} al chunk [{min_block}, {max_block}] en el servidor {srv_addr}")
			
			needed_blocks -= file_block_used
   	
			if free_blocks > file_block_used:
				free_blocks -= file_block_used
				tree_block.insert(free_blocks, srv_addr)
			else:
				min_block = max_block

    
		exist = UploadCodes._PRESENT_FILE if (len(existing_blocks) > 0) else UploadCodes._ABSENT_FILE	
		return UploadResponse(ack=exist.value, nodes=dist_nodes)

	def descargar_archivo(self, request, context):
		with file_table_lock:
			if request.nombre_archivo not in File_table:
				return DownloadResponse(ack = DownloadCodes._ABSENT_FILE.value, chunks=[])
			file_status = File_table[request.nombre_archivo]
		
			if DIRTY_FILE(file_status[1]):
				return DownloadResponse(ack = DownloadCodes._IN_USE, chunks = [])

			File_table[request.nombre_archivo][1] = SET_DOWNLOAD(file_status[1])
			File_table[request.nombre_archivo][2] += 1

		chunks, _ = self.get_file_chunks(file_status[-1], request.nombre_archivo.rsplit('.', 1)[0])
		return DownloadResponse(ack = DownloadCodes._READY_TO_DOWNLOAD.value, chunks = chunks)

	def get_file_chunks(self, addr : list, filename : str) -> tuple[list[NodeData], dict[str, int]]:
		print("Obteniendo chunks del archivo:", filename)
		resp = known_servs.multicast(addr, "get_file_info", FileRequest(filename = filename))
		chunk_list = []
		remain_blocks = {}
		
		for srv_addr, node in resp:
			remain_blocks[srv_addr] = node.remain_blocks
			chunk_list.extend([NodeData(srv_addr = srv_addr, min = chunk.min_block, max = chunk.max_block) for chunk in node.chunk_list])
   
		return chunk_list, remain_blocks

	def eliminar_archivo(self, request, context):
		with file_table_lock:
			file_data = File_table.get(request.nombre_archivo, None)
			if file_data is None:
				return Empty()

			srv_addrs = file_data[-1]
			resp = known_servs.multicast(srv_addrs, "delete_file", FileRequest(filename = request.nombre_archivo))

			for ip, node_data in resp:
				tree_block.remove(ip)
				tree_block.insert(node_data.remain_blocks, ip)

			with file_table_lock:
				del file_data[request.nombre_archivo]
		return Empty()

class AuthService(AuthenticationServiceServicer):
    def auth(self, request, context):
        print(request.usr_name, request.pub_key)
        return AuthenticationResponse(success = 1)

class StorageDaemon(Thread):
	
	def __init__(self, channel, stub):
		super().__init__(daemon=True)
		self._channel = channel
		self._stub = stub
		self._stop_event =  Event()
		
	def run(self):
		global known_servs
		global total_free_blocks
		
		while not self._stop_event.is_set():

			resp = self._stub.get_known_services(
				KnownServicesRequest(get_first=False)
			)

			with total_free_blocks_lock:
				total_free_blocks = known_servs.update_servers(
							resp.services,
							resp.alive,
							NotifyMainServStub
						)
    
				print(total_free_blocks)

			# Obtener servidores activos.
			active_services = {
				serv
				for serv, alive in zip(resp.services, resp.alive)
				if alive
			}
   
			

			# 1. Eliminar servidores inactivos.
			for serv in replica_cl.to_list():

				if serv not in active_services:

					node = replica_cl.find(serv)

					# El servidor anterior será el sustituto.
					replica_serv = node.prev.value

					_, response = known_servs.call_srv(
						"revive",
						Empty(),
						replica_serv
					)
     
					if response:
						with file_table_lock:
							for filename in response.files:
								File_table[filename][-1] = [
									replica_serv if x == serv else x
									for x in File_table[filename][-1]
								]

					replica_cl.remove(serv)

			# 2. Insertar servidores nuevos.
			current_services = set(replica_cl.to_list())

			for serv, alive in zip(resp.services, resp.alive):

				if alive and serv not in current_services:

					# Insertar al final y obtener su predecesor.
					previous_serv = replica_cl.insert_at_end(serv)

					# Si existe un servidor anterior, actualizar réplica.
					if previous_serv != "" and previous_serv != serv:
						known_servs.call_srv(
							"update_replica",
							ReplicaRequest(replica_ip=previous_serv),
							serv
						)

					current_services.add(serv)

			# 3. Dejar el puntero al inicio.
			replica_cl.move_to_head()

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
        resp = stub.register_main_srv(ServerRequest(srv_ip = ip_local), timeout=5)
    except grpc.RpcError as e:
        print("Error al registrar el middleware en el DNS")
        print(e.code(), e.details())
        return
    
    global known_servs
    known_servs = GRPCChannelMannager(resp.services, resp.alive, NotifyMainServStub)
    
    daemon = StorageDaemon(channel, stub)
    daemon.start() #Invoca al demonio 😈
    
    notifyArrival(ip_local)
    
    fs_server = grpc.server(futures.ThreadPoolExecutor(max_workers=config['Connections'].getint('fs_workers')))
    fs_servicer = FileService()
    add_FileServiceServicer_to_server(fs_servicer, fs_server)
    
    auth_server = grpc.server(futures.ThreadPoolExecutor(max_workers=config['Connections'].getint('auth_workers')))
    auth_servicer = AuthService()
    add_AuthenticationServiceServicer_to_server(auth_servicer, auth_server)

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
