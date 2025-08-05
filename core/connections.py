from dataclasses import dataclass, field
from typing import List, Tuple
from socket import _RetAddress
from datetime import datetime
import time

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