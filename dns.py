# Cada que se da de alta un servidor en la red, lo registra
# Lleva el control de quién es el orquestador (middleware) y retorna su dirección cuando un cliente la requiere

import grpc
from protos.dns.dns_pb2 import AckResponse, KnownServicesResponse, IpResponse, MiddlewareRegisterResponse
from protos.dns.dns_pb2_grpc import DomainNameServiceServicer, add_DomainNameServiceServicer_to_server
from concurrent import futures
from dotenv import load_dotenv
import os
from shared import ServerStatusCodes
from threading import Lock

class DNS(DomainNameServiceServicer):
    _srvs = {}
    _redundancy_map = {}
    _main_srv = ""
    _srvs_lock = Lock()
    _red_map_lock = Lock()
    _middle_lock = Lock()
    
    def register(self, request, context):
        with self._srvs_lock:
            self._srvs[f"{request.srv_ip}:{request.srv_port}"] = ServerStatusCodes._ALIVE
            print(f"Servidor con ip {request.srv_ip} registrado")
            
        with self._middle_lock:
            return IpResponse(ip = self._main_srv, ack = 1)
        
    def register_passive(self, request, context):
        passive_ip = f"{request.passive_server.srv_addr}:{request.passive_server.port}"
        active_ip = f"{request.active_monitored_server.srv_addr}:{request.active_monitored_server.port}"
        
        with self._red_map_lock:
            # La clave es el activo, los pasivos los valores
            if not active_ip in self._redundancy_map:
                self._redundancy_map[active_ip] = set()
            
            self._redundancy_map[active_ip].add(passive_ip) 
            
        print(f"Servidor pasivo en {passive_ip} registrado para el servidor activo {active_ip}")
        return IpResponse(ip = self._main_srv, ack = 1)
                
    def register_main_srv(self, request, context):
        srvs = []
        alive = []
        with self._middle_lock:
            if self._main_srv != None:
                self._main_srv = f"{request.srv_ip}:{request.srv_port}"
                role = "active"
            else:
                role = "passive"
            
            print(f"Middleware en el servidor {request.srv_ip} registrado")
        
        with self._srvs_lock:
            for srv_addr, alive_stauts in self._srvs.items():
                srvs.append(srv_addr)
                alive.append(alive_stauts)
        
        return MiddlewareRegisterResponse(known_services = KnownServicesResponse(services = srvs, alive = alive), role = role)
        
    def delete_srv(self, request, context):
        with self._srvs_lock:
            srv = f"{request.srv_ip}:{request.srv_port}"
            self._srvs[srv][0] = ServerStatusCodes._DEAD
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
