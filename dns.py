# Cada que se da de alta un servidor en la red, lo registra
# Lleva el control de quién es el orquestador (middleware) y retorna su dirección cuando un cliente la requiere

import grpc
from protos.dns.dns_pb2 import AckResponse, KnownServicesResponse
from protos.dns.dns_pb2_grpc import DomainNameServiceServicer

class DNS(DomainNameServiceServicer):
    _alive = set()
    _main_srv = ""
    
    def register(self, request, context):
        self._alive.add(f"{request.srv_ip}:{request.srv_port}")
        return AckResponse(ack = 1)
    
    def register_main_srv(self, request, context):
        self._main_srv = f"{request.srv_ip}:{request.srv_port}"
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
            