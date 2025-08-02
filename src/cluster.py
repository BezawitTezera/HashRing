"""
Cluster management for the HashRing distributed key-value store.

This module handles cluster membership, node health monitoring, and
coordination between nodes in the distributed system.
"""

import asyncio
import httpx
from typing import Dict, List, Optional, Set
from dataclasses import dataclass
from utils import NodeInfo, NodeStatus, get_timestamp, is_node_alive
from hashring import HashRing


@dataclass
class ClusterConfig:
    """Configuration for the cluster."""
    heartbeat_interval: float = 5.0  # seconds
    node_timeout: float = 15.0  # seconds
    virtual_nodes: int = 150
    replication_factor: int = 2


class ClusterManager:
    """
    Manages cluster membership and coordination.
    
    This class handles node discovery, health monitoring, and cluster
    state management. It coordinates with other nodes to maintain
    a consistent view of the cluster topology.
    """
    
    def __init__(self, node_id: str, host: str, port: int, config: ClusterConfig):
        """
        Initialize the cluster manager.
        
        Args:
            node_id: ID of this node
            host: Host address of this node
            port: Port of this node
            config: Cluster configuration
        """
        self.node_id = node_id
        self.host = host
        self.port = port
        self.config = config
        
        # Initialize hash ring
        self.hash_ring = HashRing(config.virtual_nodes)
        
        # Add this node to the ring
        self_node_info = NodeInfo(
            id=node_id,
            host=host,
            port=port,
            status=NodeStatus.ACTIVE,
            last_heartbeat=get_timestamp(),
            virtual_nodes=config.virtual_nodes
        )
        self.hash_ring.add_node(self_node_info)
        
        # Cluster state
        self.nodes: Dict[str, NodeInfo] = {node_id: self_node_info}
        self.failed_nodes: Set[str] = set()
        
        # Background tasks
        self.heartbeat_task: Optional[asyncio.Task] = None
        self.health_check_task: Optional[asyncio.Task] = None
        
    async def start(self) -> None:
        """Start the cluster manager."""
        self.heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        self.health_check_task = asyncio.create_task(self._health_check_loop())
        
    async def stop(self) -> None:
        """Stop the cluster manager."""
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
        if self.health_check_task:
            self.health_check_task.cancel()
            
        # Wait for tasks to complete
        if self.heartbeat_task:
            try:
                await self.heartbeat_task
            except asyncio.CancelledError:
                pass
                
        if self.health_check_task:
            try:
                await self.health_check_task
            except asyncio.CancelledError:
                pass
                
    async def add_node(self, node_info: NodeInfo) -> bool:
        """
        Add a node to the cluster.
        
        Args:
            node_info: Information about the node to add
            
        Returns:
            True if node was added successfully, False otherwise
        """
        if node_info.id in self.nodes:
            return False
            
        self.nodes[node_info.id] = node_info
        self.hash_ring.add_node(node_info)
        
        # Remove from failed nodes if it was there
        self.failed_nodes.discard(node_info.id)
        
        print(f"Added node {node_info.id} to cluster")
        return True
        
    async def remove_node(self, node_id: str) -> bool:
        """
        Remove a node from the cluster.
        
        Args:
            node_id: ID of the node to remove
            
        Returns:
            True if node was removed successfully, False otherwise
        """
        if node_id not in self.nodes:
            return False
            
        # Mark node as leaving
        self.nodes[node_id].status = NodeStatus.LEAVING
        
        # Remove from hash ring
        self.hash_ring.remove_node(node_id)
        
        # Remove from nodes dict
        del self.nodes[node_id]
        
        # Add to failed nodes
        self.failed_nodes.add(node_id)
        
        print(f"Removed node {node_id} from cluster")
        return True
        
    async def mark_node_failed(self, node_id: str) -> None:
        """
        Mark a node as failed.
        
        Args:
            node_id: ID of the failed node
        """
        if node_id in self.nodes:
            self.nodes[node_id].status = NodeStatus.FAILED
            self.hash_ring.update_node_status(node_id, NodeStatus.FAILED)
            self.failed_nodes.add(node_id)
            print(f"Marked node {node_id} as failed")
            
    async def update_node_heartbeat(self, node_id: str) -> None:
        """
        Update the heartbeat timestamp for a node.
        
        Args:
            node_id: ID of the node to update
        """
        if node_id in self.nodes:
            self.nodes[node_id].last_heartbeat = get_timestamp()
            
    def get_node(self, key: str) -> Optional[str]:
        """
        Get the primary node for a given key.
        
        Args:
            key: The key to find a node for
            
        Returns:
            Node ID responsible for the key, or None if no nodes available
        """
        return self.hash_ring.get_node(key)
        
    def get_replica_nodes(self, key: str) -> List[str]:
        """
        Get replica nodes for a given key.
        
        Args:
            key: The key to find replicas for
            
        Returns:
            List of replica node IDs
        """
        return self.hash_ring.get_replica_nodes(key, self.config.replication_factor)
        
    def get_all_active_nodes(self) -> List[str]:
        """
        Get all active node IDs.
        
        Returns:
            List of active node IDs
        """
        return self.hash_ring.get_all_nodes()
        
    def get_cluster_status(self) -> Dict:
        """
        Get the current cluster status.
        
        Returns:
            Dictionary with cluster status information
        """
        active_nodes = self.get_all_active_nodes()
        total_nodes = len(self.nodes)
        
        return {
            "total_nodes": total_nodes,
            "active_nodes": len(active_nodes),
            "failed_nodes": len(self.failed_nodes),
            "node_ids": list(self.nodes.keys()),
            "active_node_ids": active_nodes,
            "failed_node_ids": list(self.failed_nodes),
            "ring_size": self.hash_ring.get_ring_size(),
            "ring_distribution": self.hash_ring.get_ring_distribution()
        }
        
    async def _heartbeat_loop(self) -> None:
        """Background task that sends heartbeats to other nodes."""
        while True:
            try:
                await asyncio.sleep(self.config.heartbeat_interval)
                await self._send_heartbeats()
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Error in heartbeat loop: {e}")
                
    async def _health_check_loop(self) -> None:
        """Background task that checks node health."""
        while True:
            try:
                await asyncio.sleep(self.config.heartbeat_interval)
                await self._check_node_health()
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Error in health check loop: {e}")
                
    async def _send_heartbeats(self) -> None:
        """Send heartbeats to other nodes in the cluster."""
        for node_id, node_info in self.nodes.items():
            if node_id == self.node_id:
                continue
                
            try:
                await self._send_heartbeat_to_node(node_info)
            except Exception as e:
                print(f"Failed to send heartbeat to {node_id}: {e}")
                
    async def _send_heartbeat_to_node(self, node_info: NodeInfo) -> None:
        """
        Send a heartbeat to a specific node.
        
        Args:
            node_info: Information about the target node
        """
        heartbeat_url = f"http://{node_info.host}:{node_info.port}/heartbeat"
        
        heartbeat_data = {
            "node_id": self.node_id,
            "timestamp": get_timestamp(),
            "cluster_state": self.get_cluster_status()
        }
        
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.post(heartbeat_url, json=heartbeat_data)
            
            if response.status_code == 200:
                # Update our view of the other node's heartbeat
                await self.update_node_heartbeat(node_info.id)
                
    async def _check_node_health(self) -> None:
        """Check the health of all nodes in the cluster."""
        current_time = get_timestamp()
        
        for node_id, node_info in self.nodes.items():
            if node_id == self.node_id:
                continue
                
            # Check if node is alive based on last heartbeat
            if not is_node_alive(node_info.last_heartbeat, self.config.node_timeout):
                if node_info.status == NodeStatus.ACTIVE:
                    await self.mark_node_failed(node_id)
                    
    async def handle_heartbeat(self, heartbeat_data: Dict) -> Dict:
        """
        Handle an incoming heartbeat from another node.
        
        Args:
            heartbeat_data: Heartbeat data from the sending node
            
        Returns:
            Response data for the heartbeat
        """
        sender_node_id = heartbeat_data.get("node_id")
        timestamp = heartbeat_data.get("timestamp")
        cluster_state = heartbeat_data.get("cluster_state", {})
        
        if sender_node_id and sender_node_id != self.node_id:
            # Update heartbeat for the sending node
            if sender_node_id in self.nodes:
                self.nodes[sender_node_id].last_heartbeat = timestamp
                
            # Merge cluster state if provided
            if cluster_state:
                await self._merge_cluster_state(cluster_state)
                
        # Return our cluster state
        return {
            "node_id": self.node_id,
            "timestamp": get_timestamp(),
            "cluster_state": self.get_cluster_status()
        }
        
    async def _merge_cluster_state(self, remote_state: Dict) -> None:
        """
        Merge cluster state from another node.
        
        Args:
            remote_state: Cluster state from another node
        """
        remote_nodes = remote_state.get("node_ids", [])
        
        # Add any nodes we don't know about
        for node_id in remote_nodes:
            if node_id not in self.nodes and node_id != self.node_id:
                # In a real implementation, you'd get full node info
                # For now, we'll create a basic node info
                node_info = NodeInfo(
                    id=node_id,
                    host="localhost",  # This would be provided in real implementation
                    port=8000,  # This would be provided in real implementation
                    status=NodeStatus.ACTIVE,
                    last_heartbeat=get_timestamp(),
                    virtual_nodes=self.config.virtual_nodes
                )
                await self.add_node(node_info) 