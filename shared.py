from enum import Enum
from threading import Lock
from concurrent.futures import ThreadPoolExecutor, as_completed
from google.protobuf.empty_pb2 import Empty
import grpc

BLOCK_SIZE = 1024*1024

class UploadCodes(Enum):
	# success
	_PRESENT_FILE = 1
	_ABSENT_FILE = 0
	# fail
	_OUT_STORAGE = -1
	_IN_USE = -2
 
class DownloadCodes(Enum):
    # success
    _READY_TO_DOWNLOAD = 1
    # fail
    _ABSENT_FILE = -1
    _IN_USE = -2
 
class ServerStatusCodes:
    _ALIVE = True
    _DEAD = False
 
class GRPCChannelMannager:
    def __init__(self, servers, alive, stub_class):
        alive_servers = [
            server for server, status in zip(servers, alive)
            if status is True
        ]

        self._channels = {
            server: grpc.insecure_channel(server)
            for server in alive_servers
        }

        self._stubs = {
            server: stub_class(channel)
            for server, channel in self._channels.items()
        }

        self._known_servers_lock = Lock()
        self._executor = ThreadPoolExecutor(max_workers=10)
       
    def get_addrs(self):
        with self._known_servers_lock:
            return self._channels.keys() 
    
    
    def update_servers(self, servers : list, alive : list, stub_class) -> int:
        with self._known_servers_lock:
            keys = self._channels.keys()
            free_blocks = 0
            for i in range(len(servers)):
                server = servers[i]
                if alive[i]:
                    print(self.call_srv("heartbeat", Empty(), server))
                    print(free_blocks)
                    if server not in keys: #El i-ésimo servidor vive? y no se ha registrado
                        self._channels[server] = grpc.insecure_channel(server)
                        self._stubs[server] = stub_class(self._channels[server])    
                elif not alive[i] and server in keys:
                    self._channels[server].close()
                    del self._channels[server]
                    del self._stubs[server]
                    
                    print(f"Se eliminó {server} de los servidores activos: {self._stubs}")
                    
            return free_blocks
        
    def call_srv(self, method_name : str, request, srv_ip : str) -> any:
        with self._known_servers_lock:
            if srv_ip not in self._stubs.keys():
                return srv_ip, None
            
            call = getattr(self._stubs[srv_ip], method_name)
            
            try:
                return srv_ip, call(request, timeout = 5)
            except grpc.RpcError as e:
                print(f"Error en la llamada al servidor {srv_ip}: ", e)
                return srv_ip, None
        
    def multicast(self, group : list[str], method_name : str, request):
        futuros = [self._executor.submit(self.call_srv, method_name, request, ip) for ip in group]
        return [futuro.result() for futuro in as_completed(futuros)]
        
    def broadcast(self, method_name : str, request) -> tuple[str, any]:
        futuros = [self._executor.submit(self.call_srv, method_name, request, ip) for ip in self._stubs.keys()]
        resultados = [futuro.result() for futuro in as_completed(futuros)]
        
        return resultados
    
    def enabled(self, ip : str):
        with self._known_servers_lock:
            return ip in self._stubs.keys()
