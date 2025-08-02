"""
FastAPI REST API for the HashRing distributed key-value store.

This module provides the HTTP endpoints for interacting with the distributed
key-value store, including key-value operations and cluster management.
"""

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Dict, Any, Optional
import uvicorn
from node import Node, NodeConfig


class KeyValueRequest(BaseModel):
    """Request model for key-value operations."""
    value: Any = Field(..., description="The value to store")


class KeyValueResponse(BaseModel):
    """Response model for key-value operations."""
    success: bool
    message: Optional[str] = None
    value: Optional[Any] = None
    error: Optional[str] = None
    node: Optional[str] = None
    primary_node: Optional[str] = None
    replicas: Optional[list] = None
    replication_result: Optional[Dict[str, Any]] = None
    source: Optional[str] = None
    replica_nodes: Optional[list] = None


class ReplicationRequest(BaseModel):
    """Request model for replication operations."""
    key: str = Field(..., description="The key to replicate")
    value: Any = Field(..., description="The value to replicate")
    source_node: str = Field(..., description="ID of the source node")
    timestamp: float = Field(..., description="Timestamp of the operation")


class HeartbeatRequest(BaseModel):
    """Request model for heartbeat operations."""
    node_id: str = Field(..., description="ID of the sending node")
    timestamp: float = Field(..., description="Timestamp of the heartbeat")
    cluster_state: Optional[Dict[str, Any]] = Field(None, description="Current cluster state")


class HashRingAPI:
    """
    FastAPI application for the HashRing distributed key-value store.
    
    This class provides the HTTP endpoints for the distributed key-value store,
    including key-value operations, cluster management, and monitoring.
    """
    
    def __init__(self, node: Node):
        """
        Initialize the API with a node instance.
        
        Args:
            node: The node instance to use for operations
        """
        self.node = node
        self.app = FastAPI(
            title="HashRing Distributed Key-Value Store",
            description="A distributed key-value store with consistent hashing",
            version="0.1.0"
        )
        
        self._setup_routes()
        
    def _setup_routes(self) -> None:
        """Set up the API routes."""
        
        @self.app.get("/")
        async def root():
            """Root endpoint with API information."""
            return {
                "name": "HashRing Distributed Key-Value Store",
                "version": "0.1.0",
                "node_id": self.node.node_id,
                "endpoints": {
                    "health": "/health",
                    "status": "/status",
                    "cluster": "/cluster",
                    "keys": "/keys/{key}",
                    "heartbeat": "/heartbeat"
                }
            }
            
        @self.app.get("/health")
        async def health():
            """Health check endpoint."""
            health_info = self.node.get_health()
            return JSONResponse(content=health_info)
            
        @self.app.get("/status")
        async def status():
            """Get detailed node status."""
            status_info = self.node.get_status()
            return JSONResponse(content=status_info)
            
        @self.app.get("/cluster")
        async def cluster():
            """Get cluster information."""
            cluster_status = self.node.cluster_manager.get_cluster_status()
            return JSONResponse(content=cluster_status)
            
        @self.app.put("/keys/{key}")
        async def put_key(key: str, request: KeyValueRequest):
            """
            Store a value for a given key.
            
            Args:
                key: The key to store
                request: The request containing the value
                
            Returns:
                Response with operation result
            """
            try:
                result = await self.node.put(key, request.value)
                
                if result["success"]:
                    return KeyValueResponse(
                        success=True,
                        message=result.get("message"),
                        primary_node=result.get("primary_node"),
                        replicas=result.get("replicas"),
                        replication_result=result.get("replication_result")
                    )
                else:
                    raise HTTPException(status_code=400, detail=result.get("error", "Operation failed"))
                    
            except Exception as e:
                raise HTTPException(status_code=500, detail=str(e))
                
        @self.app.get("/keys/{key}")
        async def get_key(key: str):
            """
            Retrieve a value for a given key.
            
            Args:
                key: The key to retrieve
                
            Returns:
                Response with the value
            """
            try:
                result = await self.node.get(key)
                
                if result["success"]:
                    return KeyValueResponse(
                        success=True,
                        value=result.get("value"),
                        node=result.get("node"),
                        source=result.get("source"),
                        replica_nodes=result.get("replica_nodes")
                    )
                else:
                    if result.get("error") == "Key not found":
                        raise HTTPException(status_code=404, detail="Key not found")
                    else:
                        raise HTTPException(status_code=400, detail=result.get("error", "Operation failed"))
                        
            except HTTPException:
                raise
            except Exception as e:
                raise HTTPException(status_code=500, detail=str(e))
                
        @self.app.delete("/keys/{key}")
        async def delete_key(key: str):
            """
            Delete a key-value pair.
            
            Args:
                key: The key to delete
                
            Returns:
                Response with operation result
            """
            try:
                # For now, we'll implement deletion by setting the value to None
                # In a real implementation, you'd want proper deletion
                result = await self.node.put(key, None)
                
                if result["success"]:
                    return KeyValueResponse(
                        success=True,
                        message="Key deleted successfully"
                    )
                else:
                    raise HTTPException(status_code=400, detail=result.get("error", "Operation failed"))
                    
            except Exception as e:
                raise HTTPException(status_code=500, detail=str(e))
                
        @self.app.post("/heartbeat")
        async def heartbeat(request: HeartbeatRequest):
            """
            Handle heartbeat from another node.
            
            Args:
                request: Heartbeat request data
                
            Returns:
                Response with heartbeat acknowledgment
            """
            try:
                heartbeat_data = {
                    "node_id": request.node_id,
                    "timestamp": request.timestamp,
                    "cluster_state": request.cluster_state
                }
                
                result = await self.node.handle_heartbeat(heartbeat_data)
                return JSONResponse(content=result)
                
            except Exception as e:
                raise HTTPException(status_code=500, detail=str(e))
                
        @self.app.put("/replicate/{key}")
        async def replicate_key(key: str, request: ReplicationRequest):
            """
            Handle replication request from another node.
            
            Args:
                key: The key to replicate
                request: Replication request data
                
            Returns:
                Response with replication result
            """
            try:
                result = await self.node.handle_replication_put(
                    key, 
                    request.value, 
                    request.source_node
                )
                
                if result["success"]:
                    return JSONResponse(content=result)
                else:
                    raise HTTPException(status_code=400, detail=result.get("error", "Replication failed"))
                    
            except Exception as e:
                raise HTTPException(status_code=500, detail=str(e))
                
        @self.app.get("/stats")
        async def stats():
            """Get node statistics."""
            status_info = self.node.get_status()
            return JSONResponse(content=status_info.get("statistics", {}))
            
        @self.app.get("/storage")
        async def storage():
            """Get storage information."""
            status_info = self.node.get_status()
            return JSONResponse(content=status_info.get("storage", {}))
            
        @self.app.exception_handler(Exception)
        async def global_exception_handler(request: Request, exc: Exception):
            """Global exception handler."""
            return JSONResponse(
                status_code=500,
                content={
                    "success": False,
                    "error": str(exc),
                    "node_id": self.node.node_id
                }
            )
            
    def run(self, host: str = "0.0.0.0", port: int = 8000, **kwargs):
        """
        Run the FastAPI application.
        
        Args:
            host: Host to bind to
            port: Port to bind to
            **kwargs: Additional arguments for uvicorn.run
        """
        uvicorn.run(
            self.app,
            host=host,
            port=port,
            log_level="info",
            **kwargs
        )


def create_api_app(node: Node) -> FastAPI:
    """
    Create a FastAPI application for the given node.
    
    Args:
        node: The node instance
        
    Returns:
        FastAPI application instance
    """
    api = HashRingAPI(node)
    return api.app


async def start_node(config: NodeConfig) -> Node:
    """
    Start a node with the given configuration.
    
    Args:
        config: Node configuration
        
    Returns:
        Started node instance
    """
    node = Node(config)
    await node.start()
    return node


def main():
    """Main entry point for running a node."""
    import argparse
    
    parser = argparse.ArgumentParser(description="HashRing Node")
    parser.add_argument("--node-id", required=True, help="Node ID")
    parser.add_argument("--host", default="localhost", help="Host to bind to")
    parser.add_argument("--port", type=int, default=8000, help="Port to bind to")
    parser.add_argument("--virtual-nodes", type=int, default=150, help="Number of virtual nodes")
    parser.add_argument("--replication-factor", type=int, default=2, help="Replication factor")
    
    args = parser.parse_args()
    
    config = NodeConfig(
        node_id=args.node_id,
        host=args.host,
        port=args.port,
        virtual_nodes=args.virtual_nodes,
        replication_factor=args.replication_factor
    )
    
    # Create and start the node
    import asyncio
    
    async def run():
        node = await start_node(config)
        
        # Create and run the API
        api = HashRingAPI(node)
        api.run(host=args.host, port=args.port)
        
    asyncio.run(run())


if __name__ == "__main__":
    main() 