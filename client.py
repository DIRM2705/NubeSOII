from pathlib import Path
import grpc
from protos.middleware.fileservice_pb2_grpc import FileServiceStub
from protos.middleware.fileservice_pb2 import UploadRequest, DownloadRequest
import paramiko
from io import BytesIO
from dotenv import load_dotenv
import os
from shared import UploadCodes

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
HOST = os.environ.get("HOST_NAME")
port = os.environ.get("HOST_GRPC_PORT")
USER = "usr1"
PASSWORD = "hardpassword1234*"

def upload(archivo : Path, dest : str):
    tam_archivo, bloques = particionar_archivo(archivo, 1024*1024)
    
    with grpc.insecure_channel(f"{HOST}:{port}") as channel:
        stub = FileServiceStub(channel)
        #Mover este try except a la interfaz
        try:
            resp = stub.subir_archivo(UploadRequest(nombre_archivo = archivo.name, tam_archivo = tam_archivo, clave ="clave"), timeout = 5)
            if resp.ack != UploadCodes._ABSENT_FILE.value and resp.ack != UploadCodes._PRESENT_FILE.value:
                print(f"Error al solicitar espacio en el servidor para el archivo: {archivo.name} error {resp.ack}")
                return
            
            idx = 0
            for node in resp.nodes:
                srv_addr = node.srv_addr
                nblocks = node.nblocks_to_use
                transport = paramiko.Transport((srv_addr.split(":")[0], 22))
                transport.connect(username=USER, password=PASSWORD)
                sftp = paramiko.SFTPClient.from_transport(transport)
                
                print(f"Enviando {nblocks} al servidor {srv_addr}")
                    
                for _ in range(nblocks):
                    filename = f"{dest}/{archivo.with_suffix("").name}_{idx}"     
                    try:
                        sftp.putfo(bloques[idx], filename)
                        idx += 1
                    except Exception as e:
                        print(e)
                    finally:
                        sftp.close()
                        transport.close()
        except grpc.RpcError as e:
            print(e)
            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                print("Timeout de conexión")
                return
            
def download(archivo : Path):
    with grpc.insecure_channel(f"{HOST}:{port}") as channel:
            stub = FileServiceStub(channel)
            try:
                resp = stub.descargar_archivo(DownloadRequest(nombre_archivo = archivo.name, clave = "clave"), timeout = 5)
            except grpc.RpcError as e:
                if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                    print("No me contesta el middleware :(")
                    return
            
    if resp.num_bloques < 0:
        print("Error")
        return  
    
    for bloque in range(1, resp.num_bloques+1):
        filename = f"{archivo.parent}/{archivo.with_suffix("").name}_{bloque}"
        with open("archivo.txt", 'wb') as f:
            try:
                sftp.getfo(filename, f)
            finally:
                sftp.close()
                transport.close()   
            
if __name__ == "__main__":
    archivo = Path("prueba.txt")
    dest = "subdir"
    upload(archivo, dest)
    #download(Path("subdir/prueba.txt"))