from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.dns.dns_pb2 import ServerRequest, KnownServicesRequest
import grpc
import os
import socket
from dotenv import load_dotenv

def startup():
    with grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}") as channel:
        stub = DomainNameServiceStub(channel)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 0))
            ip_local, puerto_local = s.getsockname()
            
        resp = stub.register(ServerRequest(srv_ip = str(ip_local), srv_port = str(puerto_local)))
        
        if resp.ack != 1:
            print(f"Error de registro {resp.ack}")
            return
        
        if not resp.ip or resp.ip == "":
            print("No hay middleware registrado, esperando...")
            return 
if __name__ == "__main__":
    load_dotenv()
    startup()
    while True:
        pass