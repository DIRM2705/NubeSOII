from protos.middleware.fileservice_pb2_grpc import FileServiceServicer, add_FileServiceServicer_to_server
from protos.middleware.fileservice_pb2 import UploadResponse, DownloadResponse, NodeData
from protos.dns.dns_pb2 import ServerRequest, KnownServicesRequest
from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.server.server_pb2_grpc import NotifyMainServStub
from protos.server.server_pb2 import Notification
from math import ceil
from concurrent import futures
import grpc
import time
import os
from threading import Thread, Lock
from dotenv import load_dotenv
from heapq import heappush_max, heappop_max

archivos = {}

BLOCK_SIZE = 1024*1024
known_servs = set()
known_servs_lock = Lock()
total_free_blocks = 0 # No olvidar decrementar
heap_block = []

class FileService(FileServiceServicer):
	def subir_archivo(self, request, context):
		filename = request.nombre_archivo
		file_size = request.tam_archivo
		clave = request.clave
		
		needed_blocks = ceil(file_size / BLOCK_SIZE)
		dist_nodes = []
		if total_free_blocks - needed_blocks >= 0: #Verificar tamaño del archivo y clave registrada
			global heap_block
			# Seleccion de nodos por Worst-Fit
			with known_servs_lock:
				while needed_blocks != 0:
					free_blocks, used_blocks, srv_addr = heappop_max(heap_block)
					file_block_used = min(needed_blocks, free_blocks)
					
					dist_nodes.append(NodeData(srv_addr=srv_addr, nblocks_to_use=file_block_used))
					
					needed_blocks -= file_block_used
					
					if free_blocks > file_block_used:
						free_blocks -= file_block_used
						used_blocks += file_block_used
						heappush_max(heap_block, (free_blocks, used_blocks, svr_addr))
						
			return UploadResponse(ack=1, nodes=dist_nodes)  
		return  UploadResponse(ack=-1, nodes=[])

	def descargar_archivo(self, request, context):
		filename = request.nombre_archivo
		clave = request.clave
		
		return DownloadResponse(num_bloques = archivos.get(filename, -1))

class StorageDaemon(Thread):
	
	def __init__(self):
		super().__init__(daemon=True)
		
	def run(self):
		global known_servs
		arrival = True
		with grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}") as channel:
			while True:
				stub = DomainNameServiceStub(channel)
				resp = stub.get_known_services(KnownServicesRequest(get_first = False))
				with known_servs_lock:
					for service_addr in resp.services:
						known_servs.add(service_addr)
				
				if arrival:
					notifyArrival()
					print(known_servs)
					arrival = False
				time.sleep(1)
				
def notifyArrival():
	global total_free_blocks
	with known_servs_lock:
		for server_addr in known_servs:
			with grpc.insecure_channel(server_addr) as channel:
				stub = NotifyMainServStub(channel)
				resp = stub.notify(Notification(middle_ip = os.environ.get("HOST_NAME")))
				heappush_max(heap_block, (resp.free_blocks, resp.used_blocks, server_addr))
				total_free_blocks += resp.free_blocks
		

def serve(ip : str, port : int, workers: int):
	server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers))
	servicer = FileService()
	add_FileServiceServicer_to_server(servicer, server)
	
	server.add_insecure_port(f"{ip}:{port}")
	server.start() 
	
	with grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}") as channel:
		stub = DomainNameServiceStub(channel)
		resp = stub.register_main_srv(ServerRequest(srv_ip = os.environ.get("HOST_NAME"), srv_port = os.environ.get("HOST_PORT")))
		
		if resp.ack != 1:
			print("Error al registrar el middleware en el DNS")
			return
			
	StorageDaemon().start() #Invoca al demonio 😈
	print("-"*50)
	print("Servicio de Middleware activo")
	print("-"*50)
	
	try:
		server.wait_for_termination()
	except KeyboardInterrupt:
		print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
		server.stop(5)
	finally:
		print("Middleware detenido.")

if __name__ == "__main__":
	load_dotenv()
	serve(os.environ.get("HOST_NAME"), os.environ.get("HOST_GRPC_PORT"), 10)
