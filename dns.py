# Cada que se da de alta un servidor en la red, lo registra
# Lleva el control de quién es el orquestador (middleware) y retorna su dirección cuando un cliente la requiere

import grpc
import time
from protos.dns.dns_pb2 import AckResponse, KnownServicesResponse, IpResponse
from protos.dns.dns_pb2_grpc import DomainNameServiceServicer, add_DomainNameServiceServicer_to_server
from concurrent import futures
from dotenv import load_dotenv
import os

class DNS(DomainNameServiceServicer):
    _alive = set()
    _main_srv = ""
    
    def register(self, request, context):
        self._alive.add(f"{request.srv_ip}:{request.srv_port}")
        print(f"Servidor con ip {request.srv_ip} registrado")
        return IpResponse(ip = self._main_srv, ack = 1)
    
    def register_main_srv(self, request, context):
        self._main_srv = f"{request.srv_ip}:{request.srv_port}"
        print(f"Middleware en el servidor {request.srv_ip} registrado")
        return AckResponse(ack = 1)
        
    def delete_srv(self, request, context):
        srv = f"{request.srv_ip}:{request.srv_port}"
        if srv in self._alive:
            self._alive.remove(srv)
            return AckResponse(ack = 1)
        else:
            return AckResponse(ack = -1) 
    
    def get_known_services(self, request, context):
        if request.get_first:
            return KnownServicesResponse(services = [self._main_srv])
        else:
            return KnownServicesResponse(services = list(self._alive))
        
def serve(ip : str, port : int, workers: int):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers))
    servicer = DNS()
    add_DomainNameServiceServicer_to_server(servicer, server)
	
    server.add_insecure_port(f"{ip}:{port}")
    server.start() 
    
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
        server.stop(5)
        print("DNS detenido.")   

if __name__ == "__main__":
    load_dotenv()
    serve(os.environ.get("DNS_NAME"), os.environ.get("DNS_PORT"), 5)
