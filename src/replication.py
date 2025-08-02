"""
Replication manager for the HashRing distributed key-value store.

This module handles data replication across nodes to ensure fault tolerance
and high availability of the distributed system.
"""

import asyncio
import httpx
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass
from utils import NodeInfo, NodeStatus, get_timestamp


@dataclass
class ReplicationResult:
    """Result of a replication operation."""
    success: bool
    message: str
    successful_replicas: List[str]
    failed_replicas: List[str]
    total_replicas: int


class ReplicationManager:
    """
    Manages data replication across nodes in the cluster.
    
    This class handles the replication of data to multiple nodes to ensure
    fault tolerance and high availability. It coordinates with other nodes
    to maintain consistent copies of data.
    """
    
    def __init__(self, node_id: str, replication_factor: int = 2):
        """
        Initialize the replication manager.
        
        Args:
            node_id: ID of this node
            replication_factor: Number of replicas to maintain
        """
        self.node_id = node_id
        self.replication_factor = replication_factor
        self.client_timeout = 5.0  # seconds
        
    async def replicate_data(
        self, 
        key: str, 
        value: Any, 
        replica_nodes: List[str],
        base_url: str
    ) -> ReplicationResult:
        """
        Replicate data to other nodes.
        
        Args:
            key: The key to replicate
            value: The value to replicate
            replica_nodes: List of node IDs to replicate to
            base_url: Base URL for this node (for constructing replica URLs)
            
        Returns:
            ReplicationResult with success status and details
        """
        if not replica_nodes:
            return ReplicationResult(
                success=True,
                message="No replicas to replicate to",
                successful_replicas=[],
                failed_replicas=[],
                total_replicas=0
            )
            
        successful_replicas = []
        failed_replicas = []
        
        # Create tasks for concurrent replication
        tasks = []
        for replica_node in replica_nodes:
            task = self._replicate_to_node(key, value, replica_node, base_url)
            tasks.append(task)
            
        # Wait for all replication tasks to complete
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Process results
        for i, result in enumerate(results):
            replica_node = replica_nodes[i]
            if isinstance(result, Exception):
                failed_replicas.append(replica_node)
            elif result:
                successful_replicas.append(replica_node)
            else:
                failed_replicas.append(replica_node)
                
        success = len(successful_replicas) >= len(replica_nodes) * 0.5  # At least 50% success
        
        return ReplicationResult(
            success=success,
            message=f"Replicated to {len(successful_replicas)}/{len(replica_nodes)} nodes",
            successful_replicas=successful_replicas,
            failed_replicas=failed_replicas,
            total_replicas=len(replica_nodes)
        )
        
    async def _replicate_to_node(
        self, 
        key: str, 
        value: Any, 
        replica_node: str, 
        base_url: str
    ) -> bool:
        """
        Replicate data to a specific node.
        
        Args:
            key: The key to replicate
            value: The value to replicate
            replica_node: ID of the node to replicate to
            base_url: Base URL for constructing the replica URL
            
        Returns:
            True if replication was successful, False otherwise
        """
        try:
            # Construct the replica URL
            replica_url = self._get_replica_url(base_url, replica_node, key)
            
            # Prepare the replication data
            replication_data = {
                "key": key,
                "value": value,
                "source_node": self.node_id,
                "timestamp": get_timestamp()
            }
            
            async with httpx.AsyncClient(timeout=self.client_timeout) as client:
                response = await client.put(
                    replica_url,
                    json=replication_data,
                    headers={"Content-Type": "application/json"}
                )
                
                return response.status_code == 200
                
        except Exception as e:
            print(f"Failed to replicate to {replica_node}: {e}")
            return False
            
    async def get_replica_data(
        self, 
        key: str, 
        replica_nodes: List[str],
        base_url: str
    ) -> Tuple[Optional[Any], List[str]]:
        """
        Get data from replica nodes.
        
        Args:
            key: The key to retrieve
            replica_nodes: List of node IDs to try
            base_url: Base URL for constructing replica URLs
            
        Returns:
            Tuple of (value, list of successful nodes)
        """
        if not replica_nodes:
            return None, []
            
        # Try to get data from replica nodes concurrently
        tasks = []
        for replica_node in replica_nodes:
            task = self._get_from_replica(key, replica_node, base_url)
            tasks.append(task)
            
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        successful_nodes = []
        for i, result in enumerate(results):
            replica_node = replica_nodes[i]
            if not isinstance(result, Exception) and result is not None:
                successful_nodes.append(replica_node)
                return result, successful_nodes
                
        return None, successful_nodes
        
    async def _get_from_replica(
        self, 
        key: str, 
        replica_node: str, 
        base_url: str
    ) -> Optional[Any]:
        """
        Get data from a specific replica node.
        
        Args:
            key: The key to retrieve
            replica_node: ID of the node to get from
            base_url: Base URL for constructing the replica URL
            
        Returns:
            The value if found, None otherwise
        """
        try:
            replica_url = self._get_replica_url(base_url, replica_node, key)
            
            async with httpx.AsyncClient(timeout=self.client_timeout) as client:
                response = await client.get(replica_url)
                
                if response.status_code == 200:
                    data = response.json()
                    return data.get("value")
                    
        except Exception as e:
            print(f"Failed to get data from replica {replica_node}: {e}")
            
        return None
        
    def _get_replica_url(self, base_url: str, replica_node: str, key: str) -> str:
        """
        Construct the URL for a replica operation.
        
        Args:
            base_url: Base URL for this node
            replica_node: ID of the replica node
            key: The key being operated on
            
        Returns:
            Full URL for the replica operation
        """
        # Extract host and port from base_url
        if base_url.endswith('/'):
            base_url = base_url[:-1]
            
        # For simplicity, we'll use the same host but different port
        # In a real implementation, you'd have a mapping of node_id to host:port
        parts = base_url.split(':')
        if len(parts) >= 2:
            host = parts[0].replace('http://', '').replace('https://', '')
            port = int(parts[1])
            
            # Simple mapping: node-1 -> port+1, node-2 -> port+2, etc.
            try:
                node_num = int(replica_node.split('-')[1])
                replica_port = port + node_num
            except (IndexError, ValueError):
                replica_port = port
                
            return f"http://{host}:{replica_port}/keys/{key}"
            
        return f"{base_url}/keys/{key}"
        
    async def check_replica_health(
        self, 
        replica_nodes: List[str],
        base_url: str
    ) -> Dict[str, bool]:
        """
        Check the health of replica nodes.
        
        Args:
            replica_nodes: List of node IDs to check
            base_url: Base URL for constructing health check URLs
            
        Returns:
            Dictionary mapping node IDs to health status
        """
        health_status = {}
        
        tasks = []
        for replica_node in replica_nodes:
            task = self._check_node_health(replica_node, base_url)
            tasks.append(task)
            
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        for i, result in enumerate(results):
            replica_node = replica_nodes[i]
            health_status[replica_node] = not isinstance(result, Exception) and result
            
        return health_status
        
    async def _check_node_health(self, replica_node: str, base_url: str) -> bool:
        """
        Check the health of a specific node.
        
        Args:
            replica_node: ID of the node to check
            base_url: Base URL for constructing health check URL
            
        Returns:
            True if node is healthy, False otherwise
        """
        try:
            health_url = self._get_health_url(base_url, replica_node)
            
            async with httpx.AsyncClient(timeout=self.client_timeout) as client:
                response = await client.get(health_url)
                return response.status_code == 200
                
        except Exception:
            return False
            
    def _get_health_url(self, base_url: str, replica_node: str) -> str:
        """
        Construct the health check URL for a node.
        
        Args:
            base_url: Base URL for this node
            replica_node: ID of the replica node
            
        Returns:
            Health check URL for the replica node
        """
        if base_url.endswith('/'):
            base_url = base_url[:-1]
            
        parts = base_url.split(':')
        if len(parts) >= 2:
            host = parts[0].replace('http://', '').replace('https://', '')
            port = int(parts[1])
            
            try:
                node_num = int(replica_node.split('-')[1])
                replica_port = port + node_num
            except (IndexError, ValueError):
                replica_port = port
                
            return f"http://{host}:{replica_port}/health"
            
        return f"{base_url}/health" 