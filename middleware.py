from protos import fileservice_pb2, fileservice_pb2_grpc
from protos.fileservice_pb2 import UploadResponse, DownloadResponse
from math import ceil
from concurrent import futures
import grpc

archivos = {}

BLOCK_SIZE = 1024*1024


class FileService(fileservice_pb2_grpc.FileServiceServicer):
    def subir_archivo(self, request, context):
        filename = request.nombre_archivo
        file_size = request.tam_archivo
        clave = request.clave
        
        archivos[filename] = ceil(file_size / BLOCK_SIZE)
        
        if True: #Verificar tamaño del archivo y clave registrada
            return UploadResponse(ack = 1)       
        
    def descargar_archivo(self, request, context):
        filename = request.nombre_archivo
        clave = request.clave
        
        return DownloadResponse(num_bloques = archivos.get(filename, -1))
        
        
def serve(ip : str, port : int, workers: int):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers))
    servicer = FileService()
    fileservice_pb2_grpc.add_FileServiceServicer_to_server(servicer, server)
    
    server.add_insecure_port(f"{ip}:{port}")
    server.start()    
        
if __name__ == "__main__":
    serve("172.31.15.232", 22, 10)