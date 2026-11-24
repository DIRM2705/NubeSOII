from protos.middleware.fileservice_pb2_grpc import FileServiceServicer, add_FileServiceServicer_to_server
from protos.middleware.fileservice_pb2 import UploadResponse, DownloadResponse
from protos.dns.dns_pb2 import ServerRequest, KnownServicesRequest
from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from math import ceil
from concurrent import futures
import grpc
import time
import os
from threading import Thread, Lock
from dotenv import load_dotenv

archivos = {}

BLOCK_SIZE = 1024*1024
known_servs = []

class FileService(FileServiceServicer):
    def subir_archivo(self, request, context):
        filename = request.nombre_archivo
        file_size = request.tam_archivo
        clave = request.clave
        
        archivos[filename] = ceil(file_size / BLOCK_SIZE)
        
        if True: #Verificar tamaño del archivo y clave registrada
            return UploadResponse(ack = 1)       
        
    def descargar_archivo(self, request, context):
        filename = request.nombre_archivo
        clave = request.clave
        
        return DownloadResponse(num_bloques = archivos.get(filename, -1))
    
class StorageDaemon(Thread):
    
    def __init__(self):
        super().__init__(daemon=True)
        
    def run(self):
        global known_servs
        with grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}") as channel:
            while True:
                stub = DomainNameServiceStub(channel)
                resp = stub.get_known_services(KnownServicesRequest(get_first = False))
                known_servs = resp.services
                time.sleep(1)       
        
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
        
        StorageDaemon().run() #Invoca al demonio 😈
        
    
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nServidor interrumpido por teclado")
        server.stop(1)   

if __name__ == "__main__":
	load_dotenv()
	serve(os.environ.get("HOST_NAME"), os.environ.get("HOST_GRPC_PORT"), 10)
