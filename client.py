from pathlib import Path
import grpc
from protos.middleware.fileservice_pb2_grpc import FileServiceStub
from protos.middleware.fileservice_pb2 import UploadRequest, FilenameRequest, ConfirmRequest
from protos.middleware.authservice_pb2_grpc import AuthenticationServiceStub
from protos.middleware.authservice_pb2 import AuthenticationRequest
from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.dns.dns_pb2 import KnownServicesRequest, ServerRequest
import paramiko
from io import BytesIO
from dotenv import load_dotenv
import os
from shared import UploadCodes, DownloadCodes
from google.protobuf.empty_pb2 import Empty
import socket
from concurrent.futures import ThreadPoolExecutor, wait
import configparser
from cryptography.hazmat.primitives.asymmetric import ed25519
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.backends import default_backend

config = configparser.ConfigParser()
config.read('client.config')



TIMEOUT = config['Connections'].getfloat('timeout')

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
private_key = None
daemon_pool = ThreadPoolExecutor(max_workers=config['Connections'].getint('max_workers'))

dns_channel = grpc.insecure_channel(f"{os.environ.get("DNS_NAME")}:{os.environ.get("DNS_PORT")}")
dns_stub = DomainNameServiceStub(dns_channel)

host_channel = None
auth_channel = None
fs_stub = None
auth_stub = None

PRIVATE_KEY_FILE = Path("./nube_key")

def authenticate():
    global private_key
    if not PRIVATE_KEY_FILE.exists() or not PRIVATE_KEY_FILE.is_file():
        private_key = ed25519.Ed25519PrivateKey.generate()
        public_key = private_key.public_key()
        
        private_pem = private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.OpenSSH,
            encryption_algorithm=serialization.NoEncryption()
        )
        
        public_pem = public_key.public_bytes(
            encoding=serialization.Encoding.OpenSSH,
            format=serialization.PublicFormat.OpenSSH
        )
        
        with open(PRIVATE_KEY_FILE, "wb") as f:
            f.write(private_pem)
            
        with open(PRIVATE_KEY_FILE.name + ".pub", "wb") as f:
            f.write(public_pem)
            
    private_key = paramiko.Ed25519Key.from_private_key_file(PRIVATE_KEY_FILE)

    if not auth_stub:
        print("No se ha conectado con el servicio, por favor espere")
        update_host()
        return
        
    #auth_stub.auth(AuthenticationRequest(usr_name = USER, pub_key = public_key))

def update_host():
    global host_channel
    global auth_channel
    global fs_stub
    global auth_stub
    
    #En caso de que antes existiera un middleware activo, cerrar el canal
    if host_channel:
        host_channel.close()
    resp = dns_stub.get_known_services(KnownServicesRequest(get_first = True))    
        
    ip = resp.services[0].split(":")[0]
    host_channel = grpc.insecure_channel(ip + ":5050")
    auth_channel = grpc.insecure_channel(ip + ":5051")
    fs_stub = FileServiceStub(host_channel)
    auth_stub = AuthenticationServiceStub(auth_channel)
    
class SFTPTransactionDaemon:
    _UPLOAD_TRANSACTION = 0
    _DOWNLOAD_TRANSACTION = 1
    def __init__(self, transaction : str, srv_addr : str):
        self._srv_addr = srv_addr
        
        assert transaction == self._UPLOAD_TRANSACTION or transaction == self._DOWNLOAD_TRANSACTION, "Id de transacción no válido"
        
        self._transaction = transaction
    
    def run(self, blocks : list[BytesIO], initial_idx : int, base_filename : str):
        try:
            self._open_sftp_channel()
        except paramiko.AuthenticationException:
            print("Error de autenticación")
            authenticate()
            raise
        except Exception as e:
            print(f"Ocurrió un error {e}")
            raise
        
        try:
            for idx, block in enumerate(blocks, start=initial_idx):
                filename = base_filename + f"_{idx}"
                try:
                    match self._transaction:
                        case self._UPLOAD_TRANSACTION:
                            self._sftp.putfo(block, filename + ".temp")
                        case self._DOWNLOAD_TRANSACTION:
                            self._sftp.getfo(filename, block)
                except ConnectionRefusedError:
                    print("Error de conexión")
                    raise #Se reporta la falla para que la transacción no se dé por exitosa
                except (socket.timeout, paramiko.SSHException, OSError, TimeoutError) as e:
                    print(f"Error: {e}, reintentando")
                    self.retry(block, filename)
        finally:
            self.free_resources()

    def _open_sftp_channel(self):
        self._transport = None
        self._sftp = None
        
        self._transport = paramiko.Transport((self._srv_addr.split(":")[0], 22))
        
        if self._transport is None:
            raise paramiko.SSHException("Error en la conexión sftp")
        
        self._transport.banner_timeout = TIMEOUT
        self._transport.auth_timeout = TIMEOUT
        
        if not private_key:
            print("El cliente no se ha autenticado")
            return
            
        self._transport.connect(username=USER, pkey=private_key)
            
        self._sftp = paramiko.SFTPClient.from_transport(self._transport)
            
        if self._sftp is None:
            raise paramiko.SSHException("Error en la conexión sftp")
            
        channel = self._sftp.get_channel()
        channel.timeout = TIMEOUT
        return channel                
        
    def retry(self, block : BytesIO, filename : str):
        max_retries = 3
        
        for _ in range(max_retries):
            try:
                #Intenta de nuevo, si logra completar la transacción sin excepciones, sale del bucle
                match self._transaction:
                    case self._UPLOAD_TRANSACTION:
                        block.seek(0) #El intento fallido pudo dejar el cursor a la mitad
                        self._sftp.putfo(block, filename + ".temp")
                    case self._DOWNLOAD_TRANSACTION:
                        block.seek(0)
                        block.truncate() #Descarta los datos parciales del intento fallido
                        self._sftp.getfo(filename, block)
                return
            except ConnectionRefusedError:
                print("Conexión rechazada")
                raise #Se reporta la falla
            except Exception as e:
                print(f"Error: {e}")
                
        #En este punto, excedió el número de reintentos. Se reporta el error de conexión para obtener un servidor más adelante
        print("Error de conexión")
        raise ConnectionRefusedError
        
    def free_resources(self):
        if self._sftp:
            self._sftp.close()
        
        if self._transport:
            self._transport.close()

def upload(archivo : Path, dest : str):
    tam_archivo, bloques = particionar_archivo(archivo, 1024*1024)
    #Mover este try except a la interfaz    
    try:
        resp = fs_stub.subir_archivo(UploadRequest(nombre_archivo = archivo.name, tam_archivo = tam_archivo), timeout = TIMEOUT)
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
        filename = f"{dest}/{archivo.name}" 
        threads = []
        addresses = []
        for node in resp.nodes:
            daemon = SFTPTransactionDaemon(SFTPTransactionDaemon._UPLOAD_TRANSACTION, node.srv_addr)
            threads.append(
                daemon_pool.submit(daemon.run, bloques[node.min : node.max + 1], node.min, filename)
            )
            addresses.append(node.srv_addr)
            
        done, not_done = wait(threads, return_when="FIRST_EXCEPTION")   
        
        for task in not_done:
            print("Cancelando cargas")
            task.cancel() # Evita seguir mandando archivos
            
        for task in done:
            if task.exception():
                print("La carga de archivos falló, intente de nuevo más tarde")  
                fs_stub.confirm_upload(ConfirmRequest(status=False, filename=archivo.name, srv_addr = addresses))
                return
        
        #Todo salió bien
        fs_stub.confirm_upload(ConfirmRequest(status=True, filename=archivo.name, srv_addr = addresses))
        print("Carga completada")
              
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            print("Middleware no responde, solicitando nuevo host")
            update_host()
        else:
            print(f"Error gRPC: {e}")
            return
def plan_download(chunks) -> tuple[int, list]:
    """
    Asigna cada bloque a un único servidor. Devuelve (total_bloques, [(srv, primero, ultimo)]).
    El plan es None si falta algún bloque; si un bloque está en varios servidores se usa solo uno
    (dos hilos escribiendo el mismo BytesIO corromperían el bloque).
    """
    owner = {}
    for chunk in chunks:
        for idx in range(chunk.min, chunk.max + 1):
            owner.setdefault(idx, chunk.srv_addr)

    total = max(owner, default=-1) + 1
    if total == 0 or len(owner) != total:
        return total, None

    plan = []
    for idx in range(total):
        if plan and plan[-1][0] == owner[idx] and plan[-1][2] == idx - 1:
            plan[-1][2] = idx
        else:
            plan.append([owner[idx], idx, idx])
    return total, [tuple(r) for r in plan]

def download(archivo : Path, target_dir : str = "."):
        try:
            resp = fs_stub.descargar_archivo(FilenameRequest(nombre_archivo = archivo.name), timeout = TIMEOUT)
                
            match resp.ack:
                case DownloadCodes._ABSENT_FILE.value:
                    print("El archivo no se encontró en el servidor")
                    return
                case DownloadCodes._IN_USE.value:
                    print("El archivo se está sobreescribiendo")
                    return
                case DownloadCodes._READY_TO_DOWNLOAD.value:
                    print("Descargando")
                case _: 
                    print(resp.ack)
            total_blocks, plan = plan_download(resp.chunks)
            if not plan:
                print("La descarga de archivos falló: faltan bloques del archivo en los servidores")
                fs_stub.confirm_download(ConfirmRequest(status=False, filename=archivo.name, srv_addr = []))
                return
            #Un BytesIO por cada bloque del archivo (no por cada rango/chunk)
            blocks = [BytesIO() for _ in range(total_blocks)]
                
            filename = f"{target_dir}/{archivo.name}"
            threads = []
            for srv_addr, first, last in plan:
                daemon = SFTPTransactionDaemon(SFTPTransactionDaemon._DOWNLOAD_TRANSACTION, srv_addr)
                threads.append(
                    daemon_pool.submit(daemon.run, blocks[first : last + 1], first, str(archivo))
                )
                 
            done, not_done = wait(threads, return_when="FIRST_EXCEPTION")
            
            for task in not_done:
                    print("Cancelando cargas")
                    task.cancel() # Evita seguir mandando archivos
                        
            for task in done:
                if task.exception():
                    print("La descarga de archivos falló, intente de nuevo más tarde")  
                    fs_stub.confirm_download(ConfirmRequest(status=False, filename=archivo.name, srv_addr = []))
                    print(task.exception())
                    return

            with open(filename, 'wb') as f:
                for block in blocks:
                    block.seek(0)
                    f.write(block.getbuffer())   
                    
            fs_stub.confirm_download(ConfirmRequest(status=True, filename=archivo.name, srv_addr=[]))    
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                print("Middleware no responde, solicitando nuevo host")
                update_host()
            else:
                print(f"Error grpc: {e}")
                return
def delete(archivo : Path):
    try:
        # El middleware guarda el nombre con extensión
        fs_stub.eliminar_archivo(FilenameRequest(nombre_archivo = archivo.name), timeout = TIMEOUT)
        print("Archivo eliminado")
    except grpc.RpcError as e:
        match e.code():
            case grpc.StatusCode.DEADLINE_EXCEEDED:
                print("Middleware no responde, solicitando nuevo host")
                update_host()
            case grpc.StatusCode.NOT_FOUND:
                print("El archivo no existe")
            case grpc.StatusCode.FAILED_PRECONDITION:
                print("No se puede eliminar: el archivo se está usando")
            case grpc.StatusCode.ABORTED:
                print(f"No se pudo completar la eliminación: {e.details()}")
            case _:
                print(f"Error grpc: {e}")

def list_files():
    try:
        resp = fs_stub.listar_archivos(Empty(), timeout = TIMEOUT)
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            print("Middleware no responde, solicitando nuevo host")
            update_host()
        else:
            print(f"Error grpc: {e}")
        return []

    for f in resp.archivos:
        print(f"{f.nombre_archivo} - {f.bloques} bloques{' (en uso)' if f.en_uso else ''}")
    return list(resp.archivos)

if __name__ == "__main__":
    update_host()
    authenticate()
    
    archivo = Path("prueba6.txt")
    dest = "upload"
    upload(archivo, dest)
    download(Path("upload/prueba4.txt"), target_dir="./prueba")
    delete(Path("upload/prueba6.txt"))