from protos.middleware.fileservice_pb2_grpc import (
    FileServiceServicer,
    add_FileServiceServicer_to_server,
)
from protos.middleware.fileservice_pb2 import (
    UploadResponse,
    DownloadResponse,
    NodeData,
    ArchivoInfo,
    ListaArchivosResponse,
)
from protos.middleware.authservice_pb2_grpc import (
    AuthenticationServiceServicer,
    add_AuthenticationServiceServicer_to_server,
)
from protos.middleware.authservice_pb2 import AuthenticationResponse
from protos.dns.dns_pb2 import ServerRequest, KnownServicesRequest
from protos.dns.dns_pb2_grpc import DomainNameServiceStub
from protos.server.server_pb2_grpc import NotifyMainServStub
from protos.server.server_pb2 import (
    Notification,
    FileRequest,
    ReplicaRequest,
    DeleteRequest,
)
from math import ceil
from concurrent import futures
import grpc
import time
import os
from threading import Thread, Lock, Event
from dotenv import load_dotenv
from sortedcontainers import SortedDict
from shared import (
    BLOCK_SIZE,
    UploadCodes,
    DownloadCodes,
    GRPCChannelMannager,
)
import socket
import configparser
from google.protobuf.empty_pb2 import Empty
from circular_list import CircularList


def DIRTY_FILE(ctrl_bit: int) -> bool:
    return (ctrl_bit & 0x1) == 1


def DOWNLOADING(ctrl_bit: int) -> bool:
    return (ctrl_bit & 0x2) == 2


def SET_DIRTY(ctrl_bit: int) -> int:
    return ctrl_bit | 0x1


def SET_CLEAN(ctrl_bit: int) -> int:
    return ctrl_bit & (~0x1)


def SET_DOWNLOAD(ctrl_bit: int) -> int:
    return ctrl_bit | 0x2


def CLEAR_DOWNLOAD(ctrl_bit: int) -> int:
    return ctrl_bit & (~0x2)


# {filename: [total_blocks_file, ctrl_bit, download_counter, set(server_addresses)]}
File_table = {}
file_table_lock = Lock()

def _root_name(filename: str) -> str:
    """Nombre sin extensión: así se guardan los bloques en los servidores."""
    return filename.rsplit(".", 1)[0]


def _resolve_key(filename: str):
    """
    Devuelve la llave de File_table que corresponde al nombre del cliente.

    Las entradas reconstruidas desde los servidores no conservan la extensión
    (los bloques se guardan como "<nombre>_<n>"). La primera vez que el cliente
    se refiere a una de ellas con su nombre completo, la entrada se renombra.
    Debe llamarse con file_table_lock adquirido.
    """
    if filename in File_table:
        return filename

    root = _root_name(filename)
    if root != filename and root in File_table:
        File_table[filename] = File_table.pop(root)
        return filename

    return None


known_servs = None
replica_cl = CircularList()

total_free_blocks = 0
total_free_blocks_lock = Lock()

# Serializa las asignaciones para que dos subidas no reserven simultáneamente
# la misma capacidad del árbol.
allocation_lock = Lock()
# Serializa cambios de topología para evitar reconfiguraciones simultáneas.
topology_lock = Lock()


class TreeBlock:
    """Árbol ordenado por bloques libres, con una entrada por servidor."""

    def __init__(self):
        self._tree_block = SortedDict()
        self._tree_lock = Lock()

    def insert(self, key: int, value: str):
        """
        Inserta o actualiza un servidor.

        Si el servidor ya estaba en el árbol, primero elimina su capacidad
        anterior para evitar entradas duplicadas.
        """
        with self._tree_lock:
            for old_key in list(self._tree_block.keys()):
                if value in self._tree_block[old_key]:
                    self._tree_block[old_key].remove(value)
                    if not self._tree_block[old_key]:
                        del self._tree_block[old_key]
                    break

            if key is None or key <= 0:
                return

            self._tree_block.setdefault(key, set()).add(value)
            print("tree_block:", self._tree_block)

    def remove(self, value: str):
        with self._tree_lock:
            for key in list(self._tree_block.keys()):
                if value in self._tree_block[key]:
                    self._tree_block[key].remove(value)

                    if not self._tree_block[key]:
                        del self._tree_block[key]

                    print("tree_block:", self._tree_block)
                    return

        raise ValueError(f"Servidor {value} no encontrado en tree_block")

    def get_max(self):
        """Extrae y devuelve (bloques_libres, dirección), o None."""
        with self._tree_lock:
            if not self._tree_block:
                return None

            max_key = self._tree_block.keys()[-1]
            server = self._tree_block[max_key].pop()

            if not self._tree_block[max_key]:
                del self._tree_block[max_key]

            return max_key, server

    def get_total_free_blocks(self) -> int:
        with self._tree_lock:
            return sum(
                blocks * len(servers)
                for blocks, servers in self._tree_block.items()
            )


tree_block = TreeBlock()

config = configparser.ConfigParser()
config.read("middleware.config")


class FileService(FileServiceServicer):

    def subir_archivo(self, request, context):
        filename = request.nombre_archivo.rsplit(".", 1)[0]
        file_size = request.tam_archivo
        needed_blocks = ceil(file_size / BLOCK_SIZE)

        with file_table_lock:
            _resolve_key(request.nombre_archivo)
            file_status = File_table.get(
                request.nombre_archivo,
                [0, 0, 0, set()],
            )

            if DIRTY_FILE(file_status[1]) or DOWNLOADING(file_status[1]):
                return UploadResponse(
                    ack=UploadCodes._IN_USE.value,
                    nodes=[],
                )

            # Bloquea el archivo hasta que llegue confirm_upload.
            file_status[1] = SET_DIRTY(file_status[1])
            File_table[request.nombre_archivo] = file_status

        if file_status[0] != 0:
            existing_blocks, remain_blocks = self.get_file_chunks(
                file_status[-1],
                filename,
            )

            if needed_blocks < file_status[0]:
                # Recorta los rangos existentes y devuelve al árbol los
                # bloques que quedan fuera del nuevo tamaño.
                kept_blocks = []

                for node_data in existing_blocks:
                    if node_data.min >= needed_blocks:
                        remain_blocks[node_data.srv_addr] += (
                            node_data.max - node_data.min + 1
                        )
                    elif node_data.max >= needed_blocks:
                        remain_blocks[node_data.srv_addr] += (
                            node_data.max - needed_blocks + 1
                        )
                        kept_blocks.append(
                            NodeData(
                                srv_addr=node_data.srv_addr,
                                min=node_data.min,
                                max=needed_blocks - 1,
                            )
                        )
                    else:
                        kept_blocks.append(node_data)

                for srv_addr, free_blocks in remain_blocks.items():
                    try:
                        tree_block.remove(srv_addr)
                    except ValueError:
                        pass
                    tree_block.insert(free_blocks, srv_addr)

                # El archivo se reduce sin necesitar reservar capacidad nueva.
                return UploadResponse(
                    ack=UploadCodes._PRESENT_FILE.value,
                    nodes=kept_blocks,
                )

            # Expansión: solo se distribuyen los bloques adicionales.
            additional_blocks = needed_blocks - file_status[0]
            response = self.distribute(
                additional_blocks,
                existing_blocks=existing_blocks,
                min_block=file_status[0],
            )

            if response.ack == UploadCodes._OUT_STORAGE.value:
                self._cancel_upload_lock(request.nombre_archivo)

            return response

        # Archivo nuevo.
        response = self.distribute(needed_blocks)

        if response.ack == UploadCodes._OUT_STORAGE.value:
            self._cancel_upload_lock(request.nombre_archivo)

        return response

    def _cancel_upload_lock(self, filename: str):
        """Libera el estado DIRTY si la asignación inicial no pudo hacerse."""
        with file_table_lock:
            file_status = File_table.get(filename)

            if file_status is None:
                return

            file_status[1] = SET_CLEAN(file_status[1])

            if file_status[0] == 0 and not file_status[-1]:
                del File_table[filename]

    def confirm_upload(self, request, context):
        with file_table_lock:
            _resolve_key(request.filename)
            if request.filename not in File_table:
                return Empty()

            addresses = request.srv_addr
            root_filename = request.filename.rsplit(".", 1)[0]

            if request.status:
                # La carga terminó correctamente: los bloques ya reservados
                # permanecen fuera del espacio libre.
                responses = known_servs.multicast(
                    addresses,
                    "commit_file",
                    FileRequest(filename=root_filename),
                )

                file_blocks = 0
                committed_servers = set()

                for srv_addr, node_data in responses:
                    committed_servers.add(srv_addr)
                    file_blocks += node_data.written_blocks

                File_table[request.filename][-1] = committed_servers
                File_table[request.filename][0] = file_blocks

            else:
                # La carga falló: se revierten los temporales y se recupera
                # la capacidad real reportada por cada servidor.
                responses = known_servs.multicast(
                    addresses,
                    "rollback_file",
                    FileRequest(filename=root_filename),
                )

                for srv_addr, node_data in responses:
                    try:
                        tree_block.remove(srv_addr)
                    except ValueError:
                        pass

                    tree_block.insert(
                        node_data.real_free_blocks,
                        srv_addr,
                    )

            print("Carga confirmada:", File_table[request.filename])

            if File_table[request.filename][0] == 0:
                del File_table[request.filename]
            else:
                File_table[request.filename][1] = SET_CLEAN(
                    File_table[request.filename][1]
                )

        return Empty()

    def confirm_download(self, request, context):
        with file_table_lock:
            _resolve_key(request.filename)
            if request.filename not in File_table:
                return Empty()

            File_table[request.filename][2] -= 1

            if File_table[request.filename][2] <= 0:
                File_table[request.filename][2] = 0
                File_table[request.filename][1] = CLEAR_DOWNLOAD(
                    File_table[request.filename][1]
                )

        return Empty()

    def distribute(
        self,
        needed_blocks: int,
        existing_blocks: list = None,
        min_block: int = 0,
    ):
        """
        Reserva espacio inmediatamente en tree_block.

        Si no puede completar toda la asignación, restaura las capacidades
        originales de los servidores seleccionados.
        """
        if existing_blocks is None:
            existing_blocks = []

        print(f"Distribuyendo {needed_blocks} bloques")

        with allocation_lock:
            if tree_block.get_total_free_blocks() < needed_blocks:
                return UploadResponse(
                    ack=UploadCodes._OUT_STORAGE.value,
                    nodes=[],
                )

            dist_nodes = list(existing_blocks)
            original_capacity = {}
            temporarily_skipped = []

            try:
                while needed_blocks > 0:
                    result = tree_block.get_max()

                    if result is None:
                        raise RuntimeError("No hay servidores disponibles")

                    free_blocks, srv_addr = result

                    # Un servidor deshabilitado no se asigna, pero se
                    # conserva temporalmente fuera del árbol para poder
                    # examinar los siguientes servidores.
                    if not known_servs.enabled(srv_addr):
                        temporarily_skipped.append((free_blocks, srv_addr))
                        continue

                    # Guarda la capacidad previa a la primera reserva de
                    # este servidor. Se usa para deshacer toda la operación.
                    original_capacity.setdefault(srv_addr, free_blocks)

                    file_block_used = min(needed_blocks, free_blocks)
                    max_block = min_block + file_block_used - 1

                    dist_nodes.append(
                        NodeData(
                            srv_addr=srv_addr,
                            min=min_block,
                            max=max_block,
                        )
                    )

                    print(
                        f"Reservados {file_block_used} bloques "
                        f"[{min_block}, {max_block}] en {srv_addr}"
                    )

                    needed_blocks -= file_block_used
                    min_block = max_block + 1

                    remaining_blocks = free_blocks - file_block_used

                    if remaining_blocks > 0:
                        tree_block.insert(remaining_blocks, srv_addr)

                # La asignación terminó. Los servidores omitidos por estar
                # deshabilitados vuelven al árbol con su capacidad intacta.
                for free_blocks, srv_addr in temporarily_skipped:
                    tree_block.insert(free_blocks, srv_addr)

            except RuntimeError:
                # Restaura el espacio de todos los servidores usados.
                for srv_addr, original_blocks in original_capacity.items():
                    try:
                        tree_block.remove(srv_addr)
                    except ValueError:
                        pass
                    tree_block.insert(original_blocks, srv_addr)

                # Restaura los servidores que se habían omitido.
                for free_blocks, srv_addr in temporarily_skipped:
                    tree_block.insert(free_blocks, srv_addr)

                return UploadResponse(
                    ack=UploadCodes._OUT_STORAGE.value,
                    nodes=[],
                )

            exist = (
                UploadCodes._PRESENT_FILE
                if existing_blocks
                else UploadCodes._ABSENT_FILE
            )

            return UploadResponse(
                ack=exist.value,
                nodes=dist_nodes,
            )

    def descargar_archivo(self, request, context):
        with file_table_lock:
            _resolve_key(request.nombre_archivo)
            if request.nombre_archivo not in File_table:
                return DownloadResponse(
                    ack=DownloadCodes._ABSENT_FILE.value,
                    chunks=[],
                )

            file_status = File_table[request.nombre_archivo]

            if DIRTY_FILE(file_status[1]):
                return DownloadResponse(
                    ack=DownloadCodes._IN_USE.value,
                    chunks=[],
                )

            File_table[request.nombre_archivo][1] = SET_DOWNLOAD(
                file_status[1]
            )
            File_table[request.nombre_archivo][2] += 1

        chunks, _ = self.get_file_chunks(
            file_status[-1],
            request.nombre_archivo.rsplit(".", 1)[0],
        )

        return DownloadResponse(
            ack=DownloadCodes._READY_TO_DOWNLOAD.value,
            chunks=chunks,
        )

    def get_file_chunks(
        self,
        addr: list,
        filename: str,
    ) -> tuple:
        print("Obteniendo chunks del archivo:", filename)

        responses = known_servs.multicast(
            addr,
            "get_file_info",
            FileRequest(filename=filename),
        )

        chunk_list = []
        remain_blocks = {}

        for srv_addr, node in responses:
            remain_blocks[srv_addr] = node.remain_blocks

            chunk_list.extend(
                [
                    NodeData(
                        srv_addr=srv_addr,
                        min=chunk.min_block,
                        max=chunk.max_block,
                    )
                    for chunk in node.chunk_list
                ]
            )

        return chunk_list, remain_blocks

    def eliminar_archivo(self, request, context):
        with file_table_lock:
            if _resolve_key(request.nombre_archivo) is None:
                context.abort(
                    grpc.StatusCode.NOT_FOUND,
                    "El archivo no existe",
                )

            file_data = File_table[request.nombre_archivo]

            # No se borra un archivo que se está subiendo o descargando.
            if DIRTY_FILE(file_data[1]) or DOWNLOADING(file_data[1]):
                context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    "El archivo está en uso",
                )

            # Los servidores guardan los bloques sin la extensión.
            root_filename = _root_name(request.nombre_archivo)
            srv_addrs = file_data[-1]

            # Se consultan los bloques que realmente existen en los
            # servidores; todos reciben la misma lista y omiten los que no
            # tienen.
            chunks, remain_blocks = self.get_file_chunks(
                srv_addrs,
                root_filename,
            )

            silent_servers = set(srv_addrs) - set(remain_blocks)
            if silent_servers:
                context.abort(
                    grpc.StatusCode.ABORTED,
                    f"Servidores sin respuesta: {sorted(silent_servers)}. "
                    "Intente de nuevo más tarde",
                )

            blocks = sorted(
                {
                    block
                    for chunk in chunks
                    for block in range(chunk.min, chunk.max + 1)
                }
            )

            if blocks:
                try:
                    responses = known_servs.multicast(
                        srv_addrs,
                        "delete_file",
                        DeleteRequest(filename=root_filename, blocks=blocks),
                    )
                except grpc.RpcError as error:
                    context.abort(
                        grpc.StatusCode.ABORTED,
                        f"Falló la eliminación en los servidores: {error}",
                    )

                responded = set()

                for srv_addr, node_data in responses:
                    responded.add(srv_addr)

                    try:
                        tree_block.remove(srv_addr)
                    except ValueError:
                        pass

                    tree_block.insert(
                        node_data.remain_blocks,
                        srv_addr,
                    )

                # Si algún servidor no confirmó, la entrada se conserva para
                # poder reintentar (los bloques ya borrados se omiten).
                pending = set(srv_addrs) - responded
                if pending:
                    context.abort(
                        grpc.StatusCode.ABORTED,
                        f"Eliminación incompleta, pendientes: {sorted(pending)}",
                    )

            del File_table[request.nombre_archivo]

        return Empty()

    def listar_archivos(self, request, context):
        """Envía al cliente los archivos confirmados de la tabla de archivos."""
        with file_table_lock:
            archivos = [
                ArchivoInfo(
                    nombre_archivo=name,
                    bloques=file_status[0],
                    en_uso=DIRTY_FILE(file_status[1])
                    or DOWNLOADING(file_status[1]),
                )
                for name, file_status in File_table.items()
                # bloques == 0: primera subida todavía sin confirmar.
                if file_status[0] > 0
            ]

        return ListaArchivosResponse(archivos=archivos)


class AuthService(AuthenticationServiceServicer):

    def auth(self, request, context):
        print(request.usr_name, request.pub_key)
        return AuthenticationResponse(success=1)


class StorageDaemon(Thread):

    def __init__(self, channel, stub, local_ip):
        super().__init__(daemon=True)
        self._channel = channel
        self._stub = stub
        self._local_ip = local_ip
        self._stop_event = Event()

    def _remove_from_tree(self, server_addr: str):
        try:
            tree_block.remove(server_addr)
        except ValueError:
            pass

    def _recover_failed_server(self, dead_server: str, active_services: set):
        """Repara el anillo tras la caída de un servidor.

        La topología es S -> siguiente(S): el siguiente servidor conserva
        los .bak de S. Por eso se ejecuta revive en el sucesor, y después
        el predecesor de S empieza a replicar en ese sucesor.
        """
        node = replica_cl.find(dead_server)
        if node is None:
            self._remove_from_tree(dead_server)
            return

        predecessor = node.prev.value
        successor = node.next.value

        # El servidor inmediatamente siguiente es quien contiene los .bak
        # del servidor caído. No se puede recuperar esa copia desde otro nodo.
        recovered_files = set()
        recovery_ok = False

        if successor in active_services:
            try:
                _, revive_response = known_servs.call_srv(
                    "revive",
                    Empty(),
                    successor,
                )
                if revive_response is not None:
                    recovered_files = set(revive_response.files)
                    recovery_ok = True
                    print(
                        f"{successor} recuperó los respaldos de "
                        f"{dead_server}: {sorted(recovered_files)}"
                    )
            except grpc.RpcError as error:
                print(
                    f"ERROR: no se pudieron recuperar en {successor} "
                    f"los respaldos de {dead_server}: {error}"
                )
        else:
            print(
                f"ERROR: el sucesor {successor} de {dead_server} también "
                "está inactivo; no hay una copia disponible para revive"
            )

        # Actualizar el catálogo solo para los archivos que revive confirmó.
        if recovery_ok and recovered_files:
            with file_table_lock:
                for filename, file_status in File_table.items():
                    root_filename = filename.rsplit(".", 1)[0]
                    if root_filename in recovered_files and dead_server in file_status[-1]:
                        file_status[-1].discard(dead_server)
                        file_status[-1].add(successor)

        # El servidor muerto deja de pertenecer al anillo y al árbol de espacio.
        replica_cl.remove(dead_server)
        self._remove_from_tree(dead_server)

        # revive convirtió .bak en archivos reales; refrescar la capacidad
        # del sucesor antes de que el middleware vuelva a asignarle bloques.
        if recovery_ok:
            try:
                _, info = known_servs.call_srv("heartbeat", Empty(), successor)
                if info is not None:
                    tree_block.insert(info.free_blocks, successor)
            except grpc.RpcError as error:
                print(f"No se pudo actualizar el espacio libre de {successor}: {error}")

        # El predecesor perdió su destino de réplica. Ahora replica en el
        # sucesor del servidor caído. update_replica vuelve a enviar todos
        # sus bloques reales como .bak al nuevo destino.
        if predecessor != dead_server and predecessor in active_services:
            if successor in active_services and predecessor != successor:
                try:
                    known_servs.call_srv(
                        "update_replica",
                        ReplicaRequest(ip=successor),
                        predecessor,
                    )
                    print(
                        f"Topología reparada: {predecessor} -> {successor}; "
                        "se inició la resincronización de sus bloques"
                    )
                except grpc.RpcError as error:
                    print(
                        f"ERROR conectando la réplica {predecessor} -> "
                        f"{successor}: {error}"
                    )
            else:
                print(
                    f"No es posible mantener dos copias: solo queda "
                    f"{predecessor} para cubrir el enlace de {dead_server}. "
                    "Se necesita otro servidor activo."
                )

    def _add_new_server(self, server_addr: str):
        """Inserta un nodo y cierra el anillo de replicación."""
        previous_serv = replica_cl.insert_at_end(server_addr)

        try:
            _, info = known_servs.call_srv(
                "notify",
                Notification(middle_ip=self._local_ip),
                server_addr,
            )
            if info is not None:
                tree_block.insert(info.free_blocks, server_addr)
                print(
                    f"Servidor nuevo {server_addr}: "
                    f"{info.free_blocks} bloques libres"
                )
        except grpc.RpcError as error:
            print(f"No se pudo consultar el espacio de {server_addr}: {error}")

        # El nodo anterior pasa a replicar en el nodo recién incorporado.
        if previous_serv and previous_serv != server_addr:
            try:
                known_servs.call_srv(
                    "update_replica",
                    ReplicaRequest(ip=server_addr),
                    previous_serv,
                )
            except grpc.RpcError as error:
                print(
                    f"No se pudo configurar {previous_serv} -> "
                    f"{server_addr}: {error}"
                )

            # Cerrar el anillo: el nodo nuevo replica en el head.
            head = replica_cl.to_list()[0]
            if head != server_addr:
                try:
                    known_servs.call_srv(
                        "update_replica",
                        ReplicaRequest(ip=head),
                        server_addr,
                    )
                except grpc.RpcError as error:
                    print(
                        f"No se pudo configurar {server_addr} -> {head}: {error}"
                    )

    def run(self):
        global known_servs
        global total_free_blocks

        while not self._stop_event.is_set():
            try:
                resp = self._stub.get_known_services(
                    KnownServicesRequest(get_first=False)
                )
            except grpc.RpcError as error:
                print("Error consultando servidores conocidos:", error)
                time.sleep(1)
                continue

            with total_free_blocks_lock:
                total_free_blocks = known_servs.update_servers(
                    resp.services,
                    resp.alive,
                    NotifyMainServStub,
                )

            active_services = {
                serv
                for serv, alive in zip(resp.services, resp.alive)
                if alive
            }

            with topology_lock:
                # Primero reparar los servidores que desaparecieron.
                for serv in replica_cl.to_list():
                    if serv not in active_services:
                        self._recover_failed_server(serv, active_services)

                # Después incorporar los servidores nuevos.
                current_services = set(replica_cl.to_list())
                for serv, alive in zip(resp.services, resp.alive):
                    if alive and serv not in current_services:
                        self._add_new_server(serv)
                        current_services.add(serv)

                replica_cl.move_to_head()

            time.sleep(1)

        self._channel.close()


def rebuild_file_table() -> int:
    """
    Reconstruye File_table consultando a los servidores (rpc list_files).

    Cada servidor reporta los rangos de bloques reales que guarda (sin
    respaldos .bak). Se unen los rangos de todos los servidores por archivo;
    el total de bloques es la cantidad de bloques distintos y las direcciones
    son los servidores que tienen al menos un bloque.

    Los servidores no guardan la extensión, por lo que las entradas quedan con
    el nombre sin extensión hasta que el cliente las referencia (ver
    _resolve_key). No sobrescribe archivos que ya estén en la tabla.
    Devuelve cuántos archivos se agregaron.
    """
    try:
        responses = known_servs.broadcast("list_files", Empty())
    except grpc.RpcError as error:
        print(f"No se pudo reconstruir la tabla de archivos: {error}")
        return 0

    # {nombre_raiz: (set(bloques), set(servidores))}
    recovered = {}

    for srv_addr, srv_files in responses:
        for file_info in srv_files.files:
            blocks, servers = recovered.setdefault(
                file_info.filename,
                (set(), set()),
            )
            servers.add(srv_addr)

            for chunk in file_info.chunk_list:
                blocks.update(range(chunk.min_block, chunk.max_block + 1))

    added = 0

    with file_table_lock:
        known_roots = {_root_name(name) for name in File_table}

        for root_filename, (blocks, servers) in recovered.items():
            if not blocks or root_filename in known_roots:
                continue

            if len(blocks) != max(blocks) + 1:
                print(
                    f"Aviso: el archivo {root_filename} está incompleto "
                    "(faltan bloques); se registra de todas formas para "
                    "poder eliminarlo"
                )

            # [total_bloques, ctrl_bit, contador_descargas, servidores]
            File_table[root_filename] = [len(blocks), 0, 0, servers]
            added += 1

    print(f"Tabla de archivos reconstruida: {added} archivos")
    return added


def notifyArrival(local_ip: str):
    global total_free_blocks

    message = Notification(middle_ip=local_ip)
    responses = known_servs.broadcast("notify", message)

    for server_addr, response in responses:
        tree_block.insert(response.free_blocks, server_addr)

        with total_free_blocks_lock:
            total_free_blocks += response.free_blocks


def serve():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect(("8.8.8.8", 0))
        ip_local, _ = sock.getsockname()

    dns_name = os.environ.get("DNS_NAME")
    dns_port = os.environ.get("DNS_PORT")

    if not dns_name or not dns_port:
        raise RuntimeError("Faltan DNS_NAME o DNS_PORT en el entorno")

    channel = grpc.insecure_channel(f"{dns_name}:{dns_port}")
    stub = DomainNameServiceStub(channel)

    try:
        response = stub.register_main_srv(
            ServerRequest(srv_ip=ip_local),
            timeout=5,
        )
    except grpc.RpcError as error:
        print("Error al registrar el middleware en el DNS")
        print(error.code(), error.details())
        channel.close()
        return

    global known_servs
    known_servs = GRPCChannelMannager(
        response.services,
        response.alive,
        NotifyMainServStub,
    )

    daemon = StorageDaemon(channel, stub, ip_local)
    daemon.start()

    notifyArrival(ip_local)
    rebuild_file_table()

    fs_server = grpc.server(
        futures.ThreadPoolExecutor(
            max_workers=config["Connections"].getint("fs_workers")
        )
    )
    fs_servicer = FileService()
    add_FileServiceServicer_to_server(fs_servicer, fs_server)

    auth_server = grpc.server(
        futures.ThreadPoolExecutor(
            max_workers=config["Connections"].getint("auth_workers")
        )
    )
    auth_servicer = AuthService()
    add_AuthenticationServiceServicer_to_server(auth_servicer, auth_server)

    fs_server.add_insecure_port(f"{ip_local}:5050")
    fs_server.start()

    auth_server.add_insecure_port(f"{ip_local}:5051")
    auth_server.start()

    print("-" * 50)
    print(f"Servicio de Middleware y Autenticación escuchando en {ip_local}")
    print("-" * 50)

    try:
        fs_server.wait_for_termination()
        auth_server.wait_for_termination()
    except KeyboardInterrupt:
        print("\nInterrupción desde teclado. Iniciando graceful shutdown...")
        fs_server.stop(5)
        auth_server.stop(5)
        daemon._stop_event.set()
        daemon.join()
        print("Middleware detenido.")


if __name__ == "__main__":
    load_dotenv()
    serve()
