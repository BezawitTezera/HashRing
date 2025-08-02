"""
Utility functions for the HashRing distributed key-value store.
"""

import hashlib
import json
import time
from typing import Any, Dict, List, Optional
from dataclasses import dataclass, asdict
from enum import Enum


class NodeStatus(Enum):
    """Node status enumeration."""
    ACTIVE = "active"
    FAILED = "failed"
    JOINING = "joining"
    LEAVING = "leaving"


@dataclass
class NodeInfo:
    """Information about a node in the cluster."""
    id: str
    host: str
    port: int
    status: NodeStatus
    last_heartbeat: float
    virtual_nodes: int = 150

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        data = asdict(self)
        data['status'] = self.status.value
        return data

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'NodeInfo':
        """Create from dictionary representation."""
        data['status'] = NodeStatus(data['status'])
        return cls(**data)


def generate_hash(key: str) -> int:
    """
    Generate a consistent hash for a given key.
    
    Args:
        key: The key to hash
        
    Returns:
        Integer hash value
    """
    return int(hashlib.md5(key.encode()).hexdigest(), 16)


def get_timestamp() -> float:
    """Get current timestamp in seconds."""
    return time.time()


def serialize_data(data: Any) -> str:
    """Serialize data to JSON string."""
    return json.dumps(data, default=str)


def deserialize_data(data: str) -> Any:
    """Deserialize data from JSON string."""
    return json.loads(data)


def is_node_alive(last_heartbeat: float, timeout: float = 15.0) -> bool:
    """
    Check if a node is alive based on its last heartbeat.
    
    Args:
        last_heartbeat: Timestamp of last heartbeat
        timeout: Timeout in seconds
        
    Returns:
        True if node is alive, False otherwise
    """
    return (get_timestamp() - last_heartbeat) < timeout


def calculate_replica_nodes(
    primary_node: str, 
    all_nodes: List[str], 
    replication_factor: int
) -> List[str]:
    """
    Calculate replica nodes for a given primary node.
    
    Args:
        primary_node: ID of the primary node
        all_nodes: List of all available node IDs
        replication_factor: Number of replicas to create
        
    Returns:
        List of replica node IDs
    """
    if len(all_nodes) <= 1:
        return []
    
    # Find the index of the primary node
    try:
        primary_index = all_nodes.index(primary_node)
    except ValueError:
        return []
    
    replicas = []
    for i in range(1, replication_factor + 1):
        replica_index = (primary_index + i) % len(all_nodes)
        replica_node = all_nodes[replica_index]
        if replica_node != primary_node:
            replicas.append(replica_node)
    
    return replicas


def format_bytes(size_bytes: int) -> str:
    """Format bytes into human readable format."""
    if size_bytes == 0:
        return "0B"
    
    size_names = ["B", "KB", "MB", "GB", "TB"]
    i = 0
    while size_bytes >= 1024 and i < len(size_names) - 1:
        size_bytes /= 1024.0
        i += 1
    
    return f"{size_bytes:.1f}{size_names[i]}"


def validate_key(key: str) -> bool:
    """
    Validate if a key is acceptable.
    
    Args:
        key: The key to validate
        
    Returns:
        True if key is valid, False otherwise
    """
    if not key or not isinstance(key, str):
        return False
    
    # Check for reasonable length
    if len(key) > 1024:
        return False
    
    # Check for valid characters (basic validation)
    invalid_chars = ['\x00', '\x01', '\x02', '\x03', '\x04', '\x05', '\x06', '\x07']
    return not any(char in key for char in invalid_chars) 