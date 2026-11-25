from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.dns.dns_pb2 import ServerRequest
from protos.server.server_pb2_grpc import NotifyMainServServicer, add_NotifyMainServServicer_to_server
from protos.server.server_pb2 import InfoResponse
from concurrent import futures
import grpc
import os
import socket
from dotenv import load_dotenv
from threading import Thread
import time
import configparser
from google.protobuf.empty_pb2 import Empty

middle_ip = ""
blocks = 10


class Notifier(NotifyMainServServicer):
    def notify(self, request, context):
        global middle_ip
        middle_ip = request.middle_ip
        print(f"Se actualizó la ip del middleware: {middle_ip}")
        
        return InfoResponse(used_blocks = 0, free_blocks = blocks)
        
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
		try:
			srv_notifier.wait_for_termination()
		except KeyboardInterrupt:
			print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
			srv_notifier.stop(5)
			print("Servidor detenido.")
    
if __name__ == "__main__":
    load_dotenv()
    startup()
