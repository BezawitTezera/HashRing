#!/usr/bin/env python3
"""
Client example for the HashRing distributed key-value store.

This script demonstrates how to interact with the distributed key-value
store using HTTP requests.
"""

import asyncio
import httpx
import json
import time
from typing import Dict, Any, List


class HashRingClient:
    """
    Client for interacting with the HashRing distributed key-value store.
    
    This client provides methods to interact with the distributed key-value
    store through HTTP requests.
    """
    
    def __init__(self, nodes: List[str]):
        """
        Initialize the client.
        
        Args:
            nodes: List of node URLs (e.g., ["http://localhost:8001", ...])
        """
        self.nodes = nodes
        self.current_node_index = 0
        self.client = httpx.AsyncClient(timeout=10.0)
        
    async def close(self):
        """Close the HTTP client."""
        await self.client.aclose()
        
    def _get_next_node(self) -> str:
        """Get the next node URL using round-robin."""
        node = self.nodes[self.current_node_index]
        self.current_node_index = (self.current_node_index + 1) % len(self.nodes)
        return node
        
    async def put(self, key: str, value: Any) -> Dict[str, Any]:
        """
        Store a value for a given key.
        
        Args:
            key: The key to store
            value: The value to store
            
        Returns:
            Response from the server
        """
        node_url = self._get_next_node()
        url = f"{node_url}/keys/{key}"
        
        try:
            response = await self.client.put(
                url,
                json={"value": value},
                headers={"Content-Type": "application/json"}
            )
            return response.json()
        except Exception as e:
            return {"success": False, "error": str(e)}
            
    async def get(self, key: str) -> Dict[str, Any]:
        """
        Retrieve a value for a given key.
        
        Args:
            key: The key to retrieve
            
        Returns:
            Response from the server
        """
        node_url = self._get_next_node()
        url = f"{node_url}/keys/{key}"
        
        try:
            response = await self.client.get(url)
            return response.json()
        except Exception as e:
            return {"success": False, "error": str(e)}
            
    async def delete(self, key: str) -> Dict[str, Any]:
        """
        Delete a key-value pair.
        
        Args:
            key: The key to delete
            
        Returns:
            Response from the server
        """
        node_url = self._get_next_node()
        url = f"{node_url}/keys/{key}"
        
        try:
            response = await self.client.delete(url)
            return response.json()
        except Exception as e:
            return {"success": False, "error": str(e)}
            
    async def get_cluster_status(self) -> Dict[str, Any]:
        """
        Get cluster status from a node.
        
        Returns:
            Cluster status information
        """
        node_url = self._get_next_node()
        url = f"{node_url}/cluster"
        
        try:
            response = await self.client.get(url)
            return response.json()
        except Exception as e:
            return {"error": str(e)}
            
    async def get_node_status(self) -> Dict[str, Any]:
        """
        Get status from a node.
        
        Returns:
            Node status information
        """
        node_url = self._get_next_node()
        url = f"{node_url}/status"
        
        try:
            response = await self.client.get(url)
            return response.json()
        except Exception as e:
            return {"error": str(e)}


async def demo_basic_operations():
    """Demonstrate basic key-value operations."""
    print("🔧 Basic Key-Value Operations Demo")
    print("=" * 50)
    
    # Initialize client
    nodes = ["http://localhost:8001", "http://localhost:8002", "http://localhost:8003"]
    client = HashRingClient(nodes)
    
    try:
        # Store some values
        print("\n📝 Storing values...")
        
        test_data = [
            ("user:1", {"name": "Alice", "age": 30, "email": "alice@example.com"}),
            ("user:2", {"name": "Bob", "age": 25, "email": "bob@example.com"}),
            ("config:app", {"version": "1.0.0", "debug": True, "port": 8000}),
            ("cache:session:123", {"user_id": 123, "expires": time.time() + 3600}),
            ("counter:visits", 42)
        ]
        
        for key, value in test_data:
            result = await client.put(key, value)
            if result.get("success"):
                print(f"  ✅ Stored {key}: {result.get('primary_node')} (replicas: {result.get('replicas')})")
            else:
                print(f"  ❌ Failed to store {key}: {result.get('error')}")
                
        # Retrieve values
        print("\n📖 Retrieving values...")
        
        for key, expected_value in test_data:
            result = await client.get(key)
            if result.get("success"):
                retrieved_value = result.get("value")
                print(f"  ✅ Retrieved {key}: {retrieved_value} (from {result.get('node')})")
                
                # Verify the value matches
                if retrieved_value == expected_value:
                    print(f"     ✓ Value matches expected")
                else:
                    print(f"     ⚠️  Value mismatch!")
            else:
                print(f"  ❌ Failed to retrieve {key}: {result.get('error')}")
                
        # Test with different nodes
        print("\n🔄 Testing with different nodes...")
        
        for i, node in enumerate(nodes):
            print(f"\n  Testing with node {i+1} ({node})...")
            result = await client.get("user:1")
            if result.get("success"):
                print(f"    ✅ Retrieved user:1 from {result.get('node')}")
            else:
                print(f"    ❌ Failed: {result.get('error')}")
                
    finally:
        await client.close()


async def demo_cluster_operations():
    """Demonstrate cluster operations."""
    print("\n\n🏗️  Cluster Operations Demo")
    print("=" * 50)
    
    nodes = ["http://localhost:8001", "http://localhost:8002", "http://localhost:8003"]
    client = HashRingClient(nodes)
    
    try:
        # Get cluster status
        print("\n📊 Cluster Status:")
        cluster_status = await client.get_cluster_status()
        print(f"  Total nodes: {cluster_status.get('total_nodes')}")
        print(f"  Active nodes: {cluster_status.get('active_nodes')}")
        print(f"  Failed nodes: {cluster_status.get('failed_nodes')}")
        print(f"  Ring size: {cluster_status.get('ring_size')}")
        
        # Get node status
        print("\n📋 Node Status:")
        node_status = await client.get_node_status()
        print(f"  Node ID: {node_status.get('node_id')}")
        print(f"  Host: {node_status.get('host')}:{node_status.get('port')}")
        print(f"  Running: {node_status.get('is_running')}")
        
        storage_info = node_status.get('storage', {})
        print(f"  Total keys: {storage_info.get('total_keys')}")
        print(f"  Total size: {storage_info.get('total_size')}")
        
        stats = node_status.get('statistics', {})
        print(f"  Total requests: {stats.get('total_requests')}")
        print(f"  Successful requests: {stats.get('successful_requests')}")
        print(f"  Failed requests: {stats.get('failed_requests')}")
        
    finally:
        await client.close()


async def demo_load_testing():
    """Demonstrate load testing with multiple concurrent operations."""
    print("\n\n⚡ Load Testing Demo")
    print("=" * 50)
    
    nodes = ["http://localhost:8001", "http://localhost:8002", "http://localhost:8003"]
    client = HashRingClient(nodes)
    
    try:
        print("\n🚀 Starting load test with 50 concurrent operations...")
        
        async def single_operation(i: int):
            """Perform a single operation."""
            key = f"load_test:{i}"
            value = f"value_{i}_{int(time.time())}"
            
            # Store value
            put_result = await client.put(key, value)
            if not put_result.get("success"):
                return f"PUT failed for {key}: {put_result.get('error')}"
                
            # Retrieve value
            get_result = await client.get(key)
            if not get_result.get("success"):
                return f"GET failed for {key}: {get_result.get('error')}"
                
            retrieved_value = get_result.get("value")
            if retrieved_value != value:
                return f"Value mismatch for {key}: expected {value}, got {retrieved_value}"
                
            return f"✅ {key} - {get_result.get('node')}"
            
        # Run concurrent operations
        start_time = time.time()
        tasks = [single_operation(i) for i in range(50)]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        end_time = time.time()
        
        # Analyze results
        successful = sum(1 for r in results if isinstance(r, str) and r.startswith("✅"))
        failed = len(results) - successful
        
        print(f"\n📈 Load Test Results:")
        print(f"  Total operations: {len(results)}")
        print(f"  Successful: {successful}")
        print(f"  Failed: {failed}")
        print(f"  Success rate: {(successful/len(results)*100):.1f}%")
        print(f"  Total time: {end_time - start_time:.2f} seconds")
        print(f"  Operations per second: {len(results)/(end_time - start_time):.1f}")
        
        # Show some sample results
        print(f"\n📋 Sample Results:")
        for i, result in enumerate(results[:10]):
            if isinstance(result, str):
                print(f"  {result}")
            else:
                print(f"  ❌ Operation {i}: {result}")
                
    finally:
        await client.close()


async def main():
    """Main function to run all demos."""
    print("🎯 HashRing Client Demo")
    print("=" * 60)
    print("This demo shows how to interact with the HashRing distributed key-value store.")
    print("Make sure you have a 3-node cluster running (python examples/start_cluster.py)")
    print()
    
    # Wait a moment for user to read
    await asyncio.sleep(2)
    
    try:
        # Run demos
        await demo_basic_operations()
        await demo_cluster_operations()
        await demo_load_testing()
        
        print("\n\n🎉 Demo completed successfully!")
        print("💡 Try running the cluster with different configurations")
        print("   and experiment with the API endpoints.")
        
    except Exception as e:
        print(f"\n❌ Demo failed: {e}")
        print("Make sure the cluster is running: python examples/start_cluster.py")


if __name__ == "__main__":
    asyncio.run(main()) 