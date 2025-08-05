from threading import Thread, Lock
from typing import Tuple, List, Optional, Dict
import socket
import time
import sys
from dataclasses import dataclass
from uuid import uuid4
from connections import Peer
from datetime import datetime


@dataclass
class Address:
    ip: str
    port: int

class Peer:
    def __init__(self, handle_id: int, address: Address):
        self.handle_id = handle_id
        self.src_ip = address.ip
        self.src_port = address.port
        self.created_at = datetime.now()

    def seconds_since_creation(self):
        return (datetime.now() - self.created_at).total_seconds

@dataclass
class AllocationHandle:
    socket: socket.socket
    assigned_port: int
    ptr: int


@dataclass
class PortDeclaration:
    ptr: int
    assigned_port: int

    def as_handle(self, socket: socket.socket):
        return AllocationHandle(socket, self.assigned_port, self.ptr)


class PortStrategy:
    def next(
        self, sock_buffer: List[socket.socket], port_range: Tuple[int, int]
    ) -> PortDeclaration:
        raise NotImplementedError()


class HoleFilling(PortStrategy):
    def next(
        self, sock_buffer: List[socket.socket], port_range: Tuple[int, int]
    ) -> PortDeclaration:
        for i, slot in enumerate(sock_buffer):
            if slot is None:
                new_ptr = i
                new_port = port_range[0] + i
                return PortDeclaration(new_ptr, new_port)
        raise Exception(
            "Could not find an open port to allocate to with PortStrategy: 'HoleFilling'."
        )


class SocketAllocator:

    def __init__(self, port_range: Tuple[int, int], port_strategy=HoleFilling()):
        self._port_range = port_range
        self.PORT_BUFFER_SIZE = port_range[1] - port_range[0]
        self._sock_buffer: List[Optional[AllocationHandle]] = [
            None
        ] * self.PORT_BUFFER_SIZE
        self.pstrat = port_strategy
        self._lock = Lock()
        return

    def alloc(self):
        with self._lock:
            proposal = self.pstrat.next(self._sock_buffer, self._port_range)
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)  # UDP socket
            handle = proposal.as_handle(sock)
            self._sock_buffer[handle.ptr] = handle
            try:
                handle.socket.bind((TURN.HOST, handle.assigned_port))
                return handle
            except OSError as e:
                handle.socket.close()
                self._sock_buffer[handle.ptr] = None
                raise RuntimeError(
                    f"[SocketAllocator] Could not bind port {handle.assigned_port}: {e}"
                )

    def dealloc(self, handle: AllocationHandle):
        with self._lock:
            if handle.ptr < 0 or handle.ptr >= len(self._sock_buffer):
                raise Exception(f"Invalid pointer: f{handle.ptr} in handle.")
            if self._sock_buffer[handle.ptr]:
                self._sock_buffer[handle.ptr].socket.close()
                self._sock_buffer[handle.ptr] = None

    def list_active(self) -> List[int]:
        return [
            self._port_range[0] + i
            for i, h in enumerate(self._sock_buffer)
            if h is not None
        ]


class PacketProcessingStrategy:
    def process_packet(self, data: bytes, addr):
        raise NotImplementedError(
            "PacketProcessingStrategy process_packet() not implemented."
        )


class BasicPacketProcessingStrategy(PacketProcessingStrategy):
    def process_packet(self, data: bytes, addr):
        # do stuff (stub)
        return


class AllocatedSocket:

    _allocator = SocketAllocator(port_range=[49152, 65535])

    def __init__(
        self,
        addr,
        packet_strategy: BasicPacketProcessingStrategy = BasicPacketProcessingStrategy(),
    ):
        self.handle: AllocationHandle = None
        self.thread: Thread = None
        self.processor = packet_strategy
        self.open = False
        self.handle = self._allocator.alloc()
        self.addr = addr
        return

    def _start_recv(self):
        while self.open:
            data, addr = self.handle.socket.recvfrom(4096)
            self.processor.process_packet(data, addr)

    def send(self, data):
        return self.handle.socket.send(data)

    def shake(self):
        return self.handle.socket.send("heartbeat")

    def listen(self):
        self.open = True
        self.thread = Thread(target=self._start_recv)
        self.thread.start()

    def close(self):
        self.open = False
        self.thread.join()


class SessionPeers:
    def __init__(self, server: "TURNServer"):
        self.server = TURNServer
        self.peers: Dict[Tuple[str, int], Peer] = {}

    def loop(self):
        for info, peer in self.peers.items():
            mins = peer.seconds_since_creation() / 60
            if mins > 5.0:
                # if the connection has been alive for 5 minutes
                # regardless of traffic, send a shake (can optimize later)
                self.server.control_socket.send()  # need to fill this in to use (info=ip,port)


class TURNServer:
    HOST = "0.0.0.0"
    CONTROL_PORT = 3478

    def __init__(self):
        self.thread: Thread = None
        self.peers: Dict[Tuple[str, int], Peer] = {}
        self.control_socket: socket.socket = None
        return

    def _keepalive(self):
        return

    def _handle_connection(self, addr):
        socket = AllocatedSocket()
        self.peers[addr] = Peer(socket.handle.ptr, addr)

        # runs on its own thread
        socket.listen()
        return

    def _control_loop(self):
        # create control socket
        self.control_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.control_socket.bind((self.HOST, self.CONTROL_PORT))

        while True:
            data, addr = self.control_socket.recvfrom(1024)
            if addr not in self.peers:
                self._handle_connection(addr)  # allocates a relay socket
            # Handle control data (JOIN, etc.)

    def start(self):
        self.thread = Thread(target=self._control_loop)
        self.thread.start()
        return
