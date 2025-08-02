"""
Node implementation for the HashRing distributed key-value store.

This module implements the main Node class that combines all components
and provides the core key-value store functionality.
"""

import asyncio
import threading
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass
from utils import NodeInfo, NodeStatus, get_timestamp, validate_key, format_bytes
from hashring import HashRing
from cluster import ClusterManager, ClusterConfig
from replication import ReplicationManager, ReplicationResult


@dataclass
class NodeConfig:
    """Configuration for a node."""
    node_id: str
    host: str = "localhost"
    port: int = 8000
    virtual_nodes: int = 150
    replication_factor: int = 2
    heartbeat_interval: float = 5.0
    node_timeout: float = 15.0
    data_dir: str = "./data"


class Node:
    """
    A node in the HashRing distributed key-value store.
    
    This class represents a single node in the distributed system. It
    combines the hash ring, cluster management, and replication components
    to provide a complete key-value store implementation.
    """
    
    def __init__(self, config: NodeConfig):
        """
        Initialize the node.
        
        Args:
            config: Node configuration
        """
        self.config = config
        self.node_id = config.node_id
        
        # Initialize cluster configuration
        cluster_config = ClusterConfig(
            heartbeat_interval=config.heartbeat_interval,
            node_timeout=config.node_timeout,
            virtual_nodes=config.virtual_nodes,
            replication_factor=config.replication_factor
        )
        
        # Initialize components
        self.cluster_manager = ClusterManager(
            config.node_id, 
            config.host, 
            config.port, 
            cluster_config
        )
        
        self.replication_manager = ReplicationManager(
            config.node_id,
            config.replication_factor
        )
        
        # Local storage
        self.storage: Dict[str, Any] = {}
        self.storage_lock = threading.RLock()
        
        # Statistics
        self.stats = {
            "total_requests": 0,
            "successful_requests": 0,
            "failed_requests": 0,
            "total_keys": 0,
            "total_size": 0
        }
        
        # Node state
        self.is_running = False
        
    async def start(self) -> None:
        """Start the node."""
        if self.is_running:
            return
            
        print(f"Starting node {self.node_id} on {self.config.host}:{self.config.port}")
        
        # Start cluster manager
        await self.cluster_manager.start()
        
        self.is_running = True
        print(f"Node {self.node_id} started successfully")
        
    async def stop(self) -> None:
        """Stop the node."""
        if not self.is_running:
            return
            
        print(f"Stopping node {self.node_id}")
        
        # Stop cluster manager
        await self.cluster_manager.stop()
        
        self.is_running = False
        print(f"Node {self.node_id} stopped")
        
    async def put(self, key: str, value: Any) -> Dict[str, Any]:
        """
        Store a value for a given key.
        
        Args:
            key: The key to store
            value: The value to store
            
        Returns:
            Dictionary with operation result
        """
        self.stats["total_requests"] += 1
        
        try:
            # Validate key
            if not validate_key(key):
                self.stats["failed_requests"] += 1
                return {
                    "success": False,
                    "error": "Invalid key"
                }
                
            # Determine primary node for this key
            primary_node = self.cluster_manager.get_node(key)
            
            if not primary_node:
                self.stats["failed_requests"] += 1
                return {
                    "success": False,
                    "error": "No available nodes"
                }
                
            # If this node is the primary node, store locally and replicate
            if primary_node == self.node_id:
                return await self._handle_primary_put(key, value)
            else:
                # Forward to primary node
                return await self._forward_to_primary(key, value, primary_node)
                
        except Exception as e:
            self.stats["failed_requests"] += 1
            return {
                "success": False,
                "error": str(e)
            }
            
    async def get(self, key: str) -> Dict[str, Any]:
        """
        Retrieve a value for a given key.
        
        Args:
            key: The key to retrieve
            
        Returns:
            Dictionary with operation result
        """
        self.stats["total_requests"] += 1
        
        try:
            # Validate key
            if not validate_key(key):
                self.stats["failed_requests"] += 1
                return {
                    "success": False,
                    "error": "Invalid key"
                }
                
            # Determine primary node for this key
            primary_node = self.cluster_manager.get_node(key)
            
            if not primary_node:
                self.stats["failed_requests"] += 1
                return {
                    "success": False,
                    "error": "No available nodes"
                }
                
            # If this node is the primary node, get locally
            if primary_node == self.node_id:
                return await self._handle_primary_get(key)
            else:
                # Try to get from primary node
                return await self._get_from_primary(key, primary_node)
                
        except Exception as e:
            self.stats["failed_requests"] += 1
            return {
                "success": False,
                "error": str(e)
            }
            
    async def _handle_primary_put(self, key: str, value: Any) -> Dict[str, Any]:
        """
        Handle a PUT operation when this node is the primary.
        
        Args:
            key: The key to store
            value: The value to store
            
        Returns:
            Dictionary with operation result
        """
        # Store locally
        with self.storage_lock:
            old_value = self.storage.get(key)
            self.storage[key] = value
            
            # Update statistics
            if old_value is None:
                self.stats["total_keys"] += 1
                
            # Calculate size change
            old_size = len(str(old_value)) if old_value else 0
            new_size = len(str(value))
            self.stats["total_size"] += new_size - old_size
            
        # Get replica nodes
        replica_nodes = self.cluster_manager.get_replica_nodes(key)
        
        # Replicate to other nodes
        base_url = f"http://{self.config.host}:{self.config.port}"
        replication_result = await self.replication_manager.replicate_data(
            key, value, replica_nodes, base_url
        )
        
        self.stats["successful_requests"] += 1
        
        return {
            "success": True,
            "message": "Value stored successfully",
            "primary_node": self.node_id,
            "replicas": replica_nodes,
            "replication_result": {
                "success": replication_result.success,
                "successful_replicas": replication_result.successful_replicas,
                "failed_replicas": replication_result.failed_replicas,
                "total_replicas": replication_result.total_replicas
            }
        }
        
    async def _handle_primary_get(self, key: str) -> Dict[str, Any]:
        """
        Handle a GET operation when this node is the primary.
        
        Args:
            key: The key to retrieve
            
        Returns:
            Dictionary with operation result
        """
        # Get from local storage
        with self.storage_lock:
            value = self.storage.get(key)
            
        if value is None:
            # Try to get from replicas
            replica_nodes = self.cluster_manager.get_replica_nodes(key)
            base_url = f"http://{self.config.host}:{self.config.port}"
            
            replica_value, successful_nodes = await self.replication_manager.get_replica_data(
                key, replica_nodes, base_url
            )
            
            if replica_value is not None:
                # Store the value locally for future requests
                with self.storage_lock:
                    self.storage[key] = replica_value
                    self.stats["total_keys"] += 1
                    self.stats["total_size"] += len(str(replica_value))
                    
                self.stats["successful_requests"] += 1
                return {
                    "success": True,
                    "value": replica_value,
                    "node": self.node_id,
                    "source": "replica",
                    "replica_nodes": successful_nodes
                }
            else:
                self.stats["failed_requests"] += 1
                return {
                    "success": False,
                    "error": "Key not found"
                }
        else:
            self.stats["successful_requests"] += 1
            return {
                "success": True,
                "value": value,
                "node": self.node_id,
                "source": "local"
            }
            
    async def _forward_to_primary(self, key: str, value: Any, primary_node: str) -> Dict[str, Any]:
        """
        Forward a PUT operation to the primary node.
        
        Args:
            key: The key to store
            value: The value to store
            primary_node: ID of the primary node
            
        Returns:
            Dictionary with operation result
        """
        # In a real implementation, you would make an HTTP request to the primary node
        # For now, we'll simulate this by checking if the primary node is this node
        # (which shouldn't happen in this code path)
        
        return {
            "success": False,
            "error": f"Forwarding to primary node {primary_node} not implemented"
        }
        
    async def _get_from_primary(self, key: str, primary_node: str) -> Dict[str, Any]:
        """
        Get a value from the primary node.
        
        Args:
            key: The key to retrieve
            primary_node: ID of the primary node
            
        Returns:
            Dictionary with operation result
        """
        # In a real implementation, you would make an HTTP request to the primary node
        # For now, we'll simulate this by checking if the primary node is this node
        # (which shouldn't happen in this code path)
        
        return {
            "success": False,
            "error": f"Getting from primary node {primary_node} not implemented"
        }
        
    async def handle_replication_put(self, key: str, value: Any, source_node: str) -> Dict[str, Any]:
        """
        Handle a replication PUT request from another node.
        
        Args:
            key: The key to store
            value: The value to store
            source_node: ID of the source node
            
        Returns:
            Dictionary with operation result
        """
        try:
            with self.storage_lock:
                old_value = self.storage.get(key)
                self.storage[key] = value
                
                # Update statistics
                if old_value is None:
                    self.stats["total_keys"] += 1
                    
                # Calculate size change
                old_size = len(str(old_value)) if old_value else 0
                new_size = len(str(value))
                self.stats["total_size"] += new_size - old_size
                
            return {
                "success": True,
                "message": "Replication successful",
                "node": self.node_id
            }
            
        except Exception as e:
            return {
                "success": False,
                "error": str(e)
            }
            
    def get_status(self) -> Dict[str, Any]:
        """
        Get the current status of this node.
        
        Returns:
            Dictionary with node status information
        """
        cluster_status = self.cluster_manager.get_cluster_status()
        
        with self.storage_lock:
            storage_info = {
                "total_keys": len(self.storage),
                "total_size": format_bytes(self.stats["total_size"]),
                "keys": list(self.storage.keys())
            }
            
        return {
            "node_id": self.node_id,
            "host": self.config.host,
            "port": self.config.port,
            "is_running": self.is_running,
            "cluster_status": cluster_status,
            "storage": storage_info,
            "statistics": self.stats.copy(),
            "config": {
                "virtual_nodes": self.config.virtual_nodes,
                "replication_factor": self.config.replication_factor,
                "heartbeat_interval": self.config.heartbeat_interval,
                "node_timeout": self.config.node_timeout
            }
        }
        
    def get_health(self) -> Dict[str, Any]:
        """
        Get the health status of this node.
        
        Returns:
            Dictionary with health information
        """
        return {
            "status": "healthy" if self.is_running else "stopped",
            "node_id": self.node_id,
            "timestamp": get_timestamp(),
            "uptime": get_timestamp() - get_timestamp(),  # Would calculate actual uptime
            "cluster_size": len(self.cluster_manager.get_all_active_nodes())
        }
        
    async def handle_heartbeat(self, heartbeat_data: Dict) -> Dict[str, Any]:
        """
        Handle an incoming heartbeat from another node.
        
        Args:
            heartbeat_data: Heartbeat data from the sending node
            
        Returns:
            Response data for the heartbeat
        """
        return await self.cluster_manager.handle_heartbeat(heartbeat_data) 