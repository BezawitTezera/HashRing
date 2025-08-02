#!/usr/bin/env python3
"""
Script to start a 3-node HashRing cluster for demonstration.

This script starts three nodes on different ports to demonstrate
the distributed key-value store functionality.
"""

import asyncio
import subprocess
import sys
import time
import os
from pathlib import Path

# Add the src directory to the Python path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from node import Node, NodeConfig


async def start_node_async(config: NodeConfig):
    """Start a node asynchronously."""
    from api import HashRingAPI
    import uvicorn
    
    node = Node(config)
    await node.start()
    
    api = HashRingAPI(node)
    
    # Run the API server
    config = uvicorn.Config(
        api.app,
        host=config.host,
        port=config.port,
        log_level="info"
    )
    server = uvicorn.Server(config)
    await server.serve()


async def main():
    """Main function to start the cluster."""
    print("🚀 Starting HashRing 3-node cluster...")
    
    # Node configurations
    nodes = [
        NodeConfig(
            node_id="node-1",
            host="localhost",
            port=8001,
            virtual_nodes=150,
            replication_factor=2
        ),
        NodeConfig(
            node_id="node-2", 
            host="localhost",
            port=8002,
            virtual_nodes=150,
            replication_factor=2
        ),
        NodeConfig(
            node_id="node-3",
            host="localhost", 
            port=8003,
            virtual_nodes=150,
            replication_factor=2
        )
    ]
    
    # Start all nodes concurrently
    tasks = []
    for node_config in nodes:
        task = asyncio.create_task(start_node_async(node_config))
        tasks.append(task)
    
    print("✅ All nodes started successfully!")
    print("\n📋 Cluster Information:")
    print("  Node 1: http://localhost:8001")
    print("  Node 2: http://localhost:8002") 
    print("  Node 3: http://localhost:8003")
    print("\n🔗 API Endpoints:")
    print("  Health: GET /health")
    print("  Status: GET /status")
    print("  Cluster: GET /cluster")
    print("  Put Key: PUT /keys/{key}")
    print("  Get Key: GET /keys/{key}")
    print("  Delete Key: DELETE /keys/{key}")
    print("\n💡 Example Usage:")
    print("  curl -X PUT 'http://localhost:8001/keys/my-key' \\")
    print("       -H 'Content-Type: application/json' \\")
    print("       -d '{\"value\": \"my-value\"}'")
    print("\n  curl 'http://localhost:8001/keys/my-key'")
    print("\n⏹️  Press Ctrl+C to stop all nodes")
    
    try:
        # Wait for all nodes to run
        await asyncio.gather(*tasks)
    except KeyboardInterrupt:
        print("\n🛑 Stopping cluster...")
        # Cancel all tasks
        for task in tasks:
            task.cancel()
        
        # Wait for tasks to complete
        await asyncio.gather(*tasks, return_exceptions=True)
        print("✅ Cluster stopped successfully!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Goodbye!")
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1) 