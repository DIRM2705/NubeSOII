from pathlib import Path
import grpc
from protos.middleware.fileservice_pb2_grpc import FileServiceStub
from protos.middleware.fileservice_pb2 import UploadRequest, FileRequest, DeletionRequest
from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.dns.dns_pb2 import KnownServicesRequest, ServerRequest
import paramiko
from io import BytesIO
from dotenv import load_dotenv
import os
from shared import UploadCodes
import socket
from concurrent.futures import ThreadPoolExecutor, wait

def particionar_archivo(archivo : Path, tamano_bloque : int) -> tuple[int, list[BytesIO]]:
    """
    Función para particionar un archivo en bloques de tamaño especificado.
    """
    bloques = []
    tam_total = 0
     
    with open(archivo, 'rb') as f:
        while True:
            bloque = f.read(tamano_bloque)
            if not bloque:
                break
            bloques.append(BytesIO(bloque))
            tam_total += len(bloque)
    return tam_total, bloques


load_dotenv()
USER = "usr1"
PASSWORD = "hardpassword1234*"
daemon_pool = ThreadPoolExecutor(max_workers=5)

dns_channel = grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}")
dns_stub = DomainNameServiceStub(dns_channel)

host_channel = None
host_stub = None

PRIVATE_KEY_FILE = "."

def update_host():
    global host_channel
    global host_stub
    
    #En caso de que antes existiera un middleware activo, cerrar el canal
    if host_channel:
        host_channel.close()
    host_services = dns_stub.get_known_services(KnownServicesRequest(get_first = True))    
        
    host_channel = grpc.insecure_channel(host_services[0])
    host_stub = FileServiceStub(host_channel)
    
class SFTPTransactionDaemon:
    _UPLOAD_TRANSACTION = 0
    _DOWNLOAD_TRANSACTION = 1
    def __init__(self, transaction : str, srv_addr : str):
        super().__init__(daemon=True)
        self._srv_addr = srv_addr
        
        assert transaction == self._UPLOAD_TRANSACTION or transaction == self._DOWNLOAD_TRANSACTION, "Id de transacción no válido"
        
        self._transaction = transaction
    
    def run(self, blocks : list[BytesIO], initial_idx : int, base_filename : str):
        try:
            self._open_sftp_channel()
        except Exception as e:
            print(f"Ocurrió un error {e}")
            return #Obtenemos luego un nuevo servidor
        
        for idx, block in enumerate(blocks, start=initial_idx):
            filename = base_filename + f"_{idx}"
            try:
                match self._transaction:
                    case self._UPLOAD_TRANSACTION:
                        self._sftp.putfo(block, filename)
                    case self._DOWNLOAD_TRANSACTION:
                        self._sftp.getfo(filename, block)
            except ConnectionRefusedError:
                print("Error de conexión")
                self.free_resources()
                return #Obtenemos luego un nuevo servidor
            except (socket.timeout, paramiko.SSHException, OSError, TimeoutError) as e:
                print(f"Error: {e}, reintentando")
                self._retry(block, filename)
        
        self.free_resources()

    def _open_sftp_channel(self):
        self._transport = None
        self._sftp = None
        
        self._transport = paramiko.Transport((self._srv_addr.split(":")[0], 22))
        
        if self._transport is None:
            raise paramiko.SSHException("Error en la conexión sftp")
        
        self._transport.banner_timeout = 5
        self._transport.auth_timeout = 5
            
        private_key = paramiko.Ed25519Key.from_private_key_file(
            PRIVATE_KEY_FILE
        )
            
        self._transport.connect(username=USER, pkey=private_key)
            
        self._sftp = paramiko.SFTPClient.from_transport(self._transport)
            
        if self._sftp is None:
            raise paramiko.SSHException("Error en la conexión sftp")
            
        self._sftp.get_channel().timeout = 5
                
        
    def retry(self, block : BytesIO, filename : str):
        max_retries = 3
        
        for _ in range(max_retries):
            try:
                #Intenta de nuevo, si logra completar la transacción sin excepciones, sale del bucle
                match self._transaction:
                    case self._UPLOAD_TRANSACTION:
                        self._sftp.putfo(block, filename)
                    case self._DOWNLOAD_TRANSACTION:
                        self._sftp.getfo(filename, block)
                return
            except ConnectionRefusedError:
                print("Conexión rechazada")
                return #Obtenemos luego otro servidor
            except Exception as e:
                print(f"Error: {e}")
                
        #En este punto, excedió el número de reintentos. Se reporta el error de conexión para obtener un servidor más adelante
        print("Error de conexión")
        self.free_resources()
        raise ConnectionRefusedError
        
    def free_resources(self):
        if self._sftp:
            self._sftp.close()
        
        if self._transport:
            self._transport.close()
            
def get_new_server(transaction : int):
    match transaction:
        case SFTPTransactionDaemon._UPLOAD_TRANSACTION:
            pass #TODO: solicitar nuevo espacio para bloques
        case SFTPTransactionDaemon._DOWNLOAD_TRANSACTION:
            pass # TODO: solicitar servidor de respaldo

def upload(archivo : Path, dest : str):
    tam_archivo, bloques = particionar_archivo(archivo, 1024*1024)
    #Mover este try except a la interfaz
    try:
        resp = host_stub.subir_archivo(UploadRequest(nombre_archivo = archivo.name, tam_archivo = tam_archivo), timeout = 5)

        match resp.ack:
            case UploadCodes._PRESENT_FILE.value:
                print("Sobreescribir archivo?")
            case UploadCodes._IN_USE.value:
                print("No se puede escribir en este archivo porque alguien más lo está usando")
                return
            case UploadCodes._OUT_STORAGE.value:
                print("Almacenamiento insuficiente para escribir este archivo")
                return
            case UploadCodes._ABSENT_FILE.value:
                print("Escribiendo el archivo")
        idx = 0  
        filename = f"{dest}/{archivo.with_suffix("").name}" 
        threads = []
        for node in resp.nodes:
            daemon = SFTPTransactionDaemon(SFTPTransactionDaemon._UPLOAD_TRANSACTION, node.srv_addr)
            
            threads.append(
                daemon_pool.submit(daemon.run, bloques[idx : node.nblocks_to_use], idx, filename)
            )
            idx += node.nblocks_to_use
            
        _, not_done = wait(threads, return_when="FIRST_EXCEPTION")
        if len(not_done) > 0: #Algún hilo falló
            pass #TODO: rollback
            
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            print("Middleware no responde, solicitando nuevo host")
            update_host()
            return
            
def download(archivo : Path, target_dir : str = "."):
        try:
            resp = host_stub.descargar_archivo(FileRequest(nombre_archivo = archivo.name), timeout = 5)
                
            if resp.num_bloques < 0:
                print("Error")
                return 
            
            blocks = [BytesIO() for _ in range(resp.num_bloques)] 
                
            filename = f"{target_dir}/{archivo.name}"
            idx = 0
            threads = []
            for node in resp.nodes:
                daemon = SFTPTransactionDaemon(SFTPTransactionDaemon._DOWNLOAD_TRANSACTION, node.srv_addr)
                threads.append(
                    daemon_pool.submit(daemon.run, blocks[idx : node.nblocks_to_use], idx, filename)
                )
                 
            _, not_done = wait(threads, return_when="FIRST_EXCEPTION")
            if len(not_done) > 0: #Algún hilo falló
                del blocks #Elimina todos los bytes de los hilos
                #TODO: Rollback
                
            with open(filename, 'wb') as f:
                for block in blocks:
                    block.seek(0)
                    f.write(block.getbuffer())       
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                print("Middleware no responde, solicitando nuevo host")
                update_host()
                return
def delete(archivo : Path):
    try:
        host_stub.eliminar_archivo(FileRequest(nombre_archivo = archivo.name), timeout = 5)
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            print("Middleware no responde, solicitando nuevo host")
            update_host()
            return
            
if __name__ == "__main__":
    archivo = Path("prueba.txt")
    dest = "upload"
    upload(archivo, dest)
    #download(Path("subdir/prueba.txt"))