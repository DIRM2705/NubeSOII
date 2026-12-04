from enum import Enum
from threading import Lock
from concurrent.futures import ThreadPoolExecutor, as_completed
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
    def __init__(self, servers, stub_class):
        self._channels = {
			server : grpc.insecure_channel(server) for server in servers
		}
        
        self._stubs = {
			server : stub_class(channel) for server, channel in self._channels.items()
		}
        
        self._known_servers_lock = Lock()
        self._executor = ThreadPoolExecutor(max_workers=10)
       
    def get_addrs(self):
        with self._known_servers_lock:
            return self._channels.keys() 
    
    
    def update_servers(self, servers : list, alive : list, stub_class):
        with self._known_servers_lock:
            keys = self._channels.keys()
            for i in range(len(servers)):
                server = servers[i]
                if alive[i] and server not in keys: #El i-ésimo servidor vive? y no se ha registrado
                    self._channels[server] = grpc.insecure_channel(server)
                    self._stubs[server] = stub_class(self._channels[server])
                    
                elif not alive[i] and server in keys:
                    self._channels[server].close()
                    self._channels.pop(server)
                    self._stubs.pop(server)
        
    def call_srv(self, method_name : str, request, srv_ip : str) -> any:
        if srv_ip not in self._stubs.keys():
            raise KeyError("Ese servidor grcp no está registrado")
        
        call = getattr(self._stubs[srv_ip], method_name)
        
        try:
            return srv_ip, call(request, timeout = 5)
        except grpc.RpcError as e:
            print(e)
            return None
        
    def multicast(self, group : list[str], method_name : str, request):
        futuros = [self._executor.submit(self.call_srv, method_name, request, ip) for ip in group]
        return [futuro.result() for futuro in as_completed(futuros)]
        
    def broadcast(self, method_name : str, request) -> tuple[str, any]:
        futuros = [self._executor.submit(self.call_srv, method_name, request, ip) for ip in self._stubs.keys()]
        resultados = [futuro.result() for futuro in as_completed(futuros)]
        
        return resultados
