# Cada que se da de alta un servidor en la red, lo registra
# Lleva el control de quién es el orquestador (middleware) y retorna su dirección cuando un cliente la requiere

import grpc
from protos.dns.dns_pb2 import AckResponse, KnownServicesResponse, IpResponse
from protos.dns.dns_pb2_grpc import DomainNameServiceServicer, add_DomainNameServiceServicer_to_server
from concurrent import futures
from dotenv import load_dotenv
import os
from shared import ServerStatusCodes
from threading import Lock

class DNS(DomainNameServiceServicer):
    _srvs = {}
    _main_srv = ""
    _srvs_lock = Lock()
    _middle_lock = Lock()
    
    def register(self, request, context):
        with self._srvs_lock:
            self._srvs[f"{request.srv_ip}:{request.srv_port}"] = ServerStatusCodes._ALIVE
            print(f"Servidor con ip {request.srv_ip} registrado")
            
        with self._middle_lock:
            return IpResponse(ip = self._main_srv, ack = 1)
                
    def register_main_srv(self, request, context):
        srvs = []
        alive = []
        with self._middle_lock:
            self._main_srv = f"{request.srv_ip}:{request.srv_port}"
            print(f"Middleware en el servidor {request.srv_ip} registrado")
            
        
        with self._srvs_lock:
            for srv_addr, alive_stauts in self._srvs.items():
                srvs.append(srv_addr)
                alive.append(alive_stauts)
        return KnownServicesResponse(services = srvs, alive = alive)
        
    def delete_srv(self, request, context):
        with self._srvs_lock:
            srv = f"{request.srv_ip}:{request.srv_port}"
            self._srvs[srv] = ServerStatusCodes._DEAD
        print(f"Eliminado servidor {request.srv_ip}_:{request.srv_port}")
        return AckResponse(ack = 1)
    
    def get_known_services(self, request, context):
        if request.get_first:
            with self._middle_lock:
                return KnownServicesResponse(services = [self._main_srv], alive = [ServerStatusCodes._ALIVE])
        else:
            srvs = []
            alive = []
            with self._srvs_lock:
                for srv_addr, alive_status in self._srvs.items():
                    srvs.append(srv_addr)
                    alive.append(alive_status) #Alive status
            return KnownServicesResponse(services = srvs, alive = alive)
        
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
