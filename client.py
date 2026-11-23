from pathlib import Path
import grpc
from protos.middleware.fileservice_pb2_grpc import FileServiceStub
from protos.middleware.fileservice_pb2 import UploadRequest, DownloadRequest
import paramiko
from io import BytesIO
from dotenv import load_dotenv
import os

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

transport = paramiko.Transport((HOST, 22))
transport.connect(username=USER, password=PASSWORD  )
sftp = paramiko.SFTPClient.from_transport(transport)

def upload(archivo : Path, dest : str):
    tam_archivo, bloques = particionar_archivo(archivo, 1024*1024)
    
    with grpc.insecure_channel(f"{HOST}:{port}") as channel:
        stub = FileServiceStub(channel)
        resp = stub.subir_archivo(UploadRequest(nombre_archivo = archivo.name, tam_archivo = tam_archivo, clave ="clave"))
        
    if resp.ack != 1:
        print("Error")
        return
        
    for i, bloque in enumerate(bloques, 1):
        filename = f"{dest}/{archivo.with_suffix("").name}_{i}"
        try:
            sftp.putfo(bloque, filename)
        finally:
            sftp.close()
            transport.close()
            
def download(archivo : Path):
    with grpc.insecure_channel(f"{HOST}:{port}") as channel:
            stub = FileServiceStub(channel)
            resp = stub.descargar_archivo(DownloadRequest(nombre_archivo = archivo.name, clave = "clave"))
            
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
    download(Path("subdir/prueba.txt"))