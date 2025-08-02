"""
Consistent Hashing implementation for the HashRing distributed key-value store.

This module implements the consistent hashing algorithm that efficiently
distributes keys across nodes while minimizing data movement when nodes
are added or removed from the cluster.
"""

import bisect
from typing import Dict, List, Optional, Tuple
from utils import generate_hash, NodeInfo, NodeStatus


class HashRing:
    """
    Consistent hashing ring implementation.
    
    This class implements the consistent hashing algorithm that maps keys
    to nodes in a distributed system. It uses virtual nodes to ensure
    better load distribution and minimize data movement when the cluster
    topology changes.
    """
    
    def __init__(self, virtual_nodes: int = 150):
        """
        Initialize the hash ring.
        
        Args:
            virtual_nodes: Number of virtual nodes per physical node
        """
        self.virtual_nodes = virtual_nodes
        self.ring: Dict[int, str] = {}  # hash -> node_id
        self.sorted_hashes: List[int] = []
        self.nodes: Dict[str, NodeInfo] = {}
        
    def add_node(self, node_info: NodeInfo) -> None:
        """
        Add a node to the hash ring.
        
        Args:
            node_info: Information about the node to add
        """
        node_id = node_info.id
        self.nodes[node_id] = node_info
        
        # Add virtual nodes for this physical node
        for i in range(self.virtual_nodes):
            virtual_node_key = f"{node_id}-{i}"
            hash_value = generate_hash(virtual_node_key)
            self.ring[hash_value] = node_id
            
        # Rebuild sorted hash list
        self._rebuild_sorted_hashes()
        
    def remove_node(self, node_id: str) -> None:
        """
        Remove a node from the hash ring.
        
        Args:
            node_id: ID of the node to remove
        """
        if node_id not in self.nodes:
            return
            
        # Remove all virtual nodes for this physical node
        hashes_to_remove = []
        for hash_value, ring_node_id in self.ring.items():
            if ring_node_id == node_id:
                hashes_to_remove.append(hash_value)
                
        for hash_value in hashes_to_remove:
            del self.ring[hash_value]
            
        # Remove the node from nodes dict
        del self.nodes[node_id]
        
        # Rebuild sorted hash list
        self._rebuild_sorted_hashes()
        
    def get_node(self, key: str) -> Optional[str]:
        """
        Get the primary node for a given key.
        
        Args:
            key: The key to find a node for
            
        Returns:
            Node ID responsible for the key, or None if no nodes available
        """
        if not self.sorted_hashes:
            return None
            
        # Generate hash for the key
        key_hash = generate_hash(key)
        
        # Find the first node with hash >= key_hash
        idx = bisect.bisect_right(self.sorted_hashes, key_hash)
        
        # If we're at the end, wrap around to the beginning
        if idx == len(self.sorted_hashes):
            idx = 0
            
        # Get the node ID for this hash
        hash_value = self.sorted_hashes[idx]
        node_id = self.ring[hash_value]
        
        # Verify the node is still active
        if node_id in self.nodes and self.nodes[node_id].status == NodeStatus.ACTIVE:
            return node_id
            
        # If the primary node is not active, find the next active node
        return self._find_next_active_node(idx)
        
    def get_replica_nodes(self, key: str, replication_factor: int) -> List[str]:
        """
        Get replica nodes for a given key.
        
        Args:
            key: The key to find replicas for
            replication_factor: Number of replicas to return
            
        Returns:
            List of replica node IDs
        """
        primary_node = self.get_node(key)
        if not primary_node:
            return []
            
        active_nodes = [
            node_id for node_id, node_info in self.nodes.items()
            if node_info.status == NodeStatus.ACTIVE
        ]
        
        if len(active_nodes) <= 1:
            return []
            
        # Find the index of the primary node in active nodes
        try:
            primary_index = active_nodes.index(primary_node)
        except ValueError:
            return []
            
        replicas = []
        for i in range(1, replication_factor + 1):
            replica_index = (primary_index + i) % len(active_nodes)
            replica_node = active_nodes[replica_index]
            if replica_node != primary_node:
                replicas.append(replica_node)
                
        return replicas
        
    def get_all_nodes(self) -> List[str]:
        """
        Get all active node IDs.
        
        Returns:
            List of active node IDs
        """
        return [
            node_id for node_id, node_info in self.nodes.items()
            if node_info.status == NodeStatus.ACTIVE
        ]
        
    def get_node_info(self, node_id: str) -> Optional[NodeInfo]:
        """
        Get information about a specific node.
        
        Args:
            node_id: ID of the node
            
        Returns:
            NodeInfo object or None if node doesn't exist
        """
        return self.nodes.get(node_id)
        
    def update_node_status(self, node_id: str, status: NodeStatus) -> None:
        """
        Update the status of a node.
        
        Args:
            node_id: ID of the node to update
            status: New status for the node
        """
        if node_id in self.nodes:
            self.nodes[node_id].status = status
            
    def get_ring_distribution(self) -> Dict[str, int]:
        """
        Get the distribution of keys across nodes.
        
        Returns:
            Dictionary mapping node IDs to their virtual node count
        """
        distribution = {}
        for node_id in self.nodes:
            distribution[node_id] = sum(
                1 for ring_node_id in self.ring.values() 
                if ring_node_id == node_id
            )
        return distribution
        
    def get_ring_size(self) -> int:
        """
        Get the total number of virtual nodes in the ring.
        
        Returns:
            Number of virtual nodes
        """
        return len(self.ring)
        
    def _rebuild_sorted_hashes(self) -> None:
        """Rebuild the sorted list of hash values."""
        self.sorted_hashes = sorted(self.ring.keys())
        
    def _find_next_active_node(self, start_idx: int) -> Optional[str]:
        """
        Find the next active node starting from a given index.
        
        Args:
            start_idx: Starting index in the sorted hashes list
            
        Returns:
            ID of the next active node, or None if none found
        """
        if not self.sorted_hashes:
            return None
            
        # Check nodes starting from start_idx
        for i in range(len(self.sorted_hashes)):
            idx = (start_idx + i) % len(self.sorted_hashes)
            hash_value = self.sorted_hashes[idx]
            node_id = self.ring[hash_value]
            
            if (node_id in self.nodes and 
                self.nodes[node_id].status == NodeStatus.ACTIVE):
                return node_id
                
        return None
        
    def __len__(self) -> int:
        """Return the number of physical nodes in the ring."""
        return len(self.nodes)
        
    def __contains__(self, node_id: str) -> bool:
        """Check if a node exists in the ring."""
        return node_id in self.nodes 