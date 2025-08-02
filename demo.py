#!/usr/bin/env python3
"""
Comprehensive demonstration of the HashRing distributed key-value store.

This script demonstrates all the key features including:
- Consistent hashing
- Data replication
- Fault tolerance
- Load balancing
- Cluster management
"""

import asyncio
import sys
import time
from pathlib import Path

# Add src to Python path
sys.path.insert(0, str(Path(__file__).parent / "src"))

from src.node import Node, NodeConfig
from src.hashring import HashRing
from src.utils import NodeInfo, NodeStatus, generate_hash


def print_header(title: str):
    """Print a formatted header."""
    print(f"\n{'='*60}")
    print(f"🎯 {title}")
    print(f"{'='*60}")


def print_section(title: str):
    """Print a formatted section."""
    print(f"\n📋 {title}")
    print("-" * 40)


async def demo_consistent_hashing():
    """Demonstrate consistent hashing."""
    print_header("Consistent Hashing Demonstration")
    
    # Create a hash ring with 3 nodes
    ring = HashRing(virtual_nodes=10)
    
    # Add nodes
    nodes = []
    for i in range(3):
        node_info = NodeInfo(
            id=f"node-{i+1}",
            host="localhost",
            port=8001 + i,
            status=NodeStatus.ACTIVE,
            last_heartbeat=time.time(),
            virtual_nodes=10
        )
        ring.add_node(node_info)
        nodes.append(node_info)
        
    print(f"✅ Created hash ring with {len(ring.nodes)} nodes")
    print(f"   Virtual nodes per physical node: {ring.virtual_nodes}")
    print(f"   Total virtual nodes in ring: {ring.get_ring_size()}")
    
    # Test key distribution
    print_section("Key Distribution Test")
    
    test_keys = [
        "user:alice", "user:bob", "user:charlie",
        "config:app", "config:database", "config:cache",
        "session:123", "session:456", "session:789",
        "cache:key1", "cache:key2", "cache:key3"
    ]
    
    distribution = {}
    for key in test_keys:
        node = ring.get_node(key)
        distribution[node] = distribution.get(node, 0) + 1
        print(f"   {key} → {node}")
        
    print(f"\n📊 Distribution:")
    for node, count in distribution.items():
        print(f"   {node}: {count} keys ({count/len(test_keys)*100:.1f}%)")
        
    # Test adding a new node
    print_section("Adding New Node")
    
    new_node = NodeInfo(
        id="node-4",
        host="localhost",
        port=8004,
        status=NodeStatus.ACTIVE,
        last_heartbeat=time.time(),
        virtual_nodes=10
    )
    ring.add_node(new_node)
    
    print(f"✅ Added node-4 to the ring")
    print(f"   New ring size: {ring.get_ring_size()} virtual nodes")
    
    # Check redistribution
    print_section("Key Redistribution After Adding Node")
    
    new_distribution = {}
    for key in test_keys:
        node = ring.get_node(key)
        new_distribution[node] = new_distribution.get(node, 0) + 1
        
    print(f"📊 New Distribution:")
    for node, count in new_distribution.items():
        print(f"   {node}: {count} keys ({count/len(test_keys)*100:.1f}%)")
        
    # Show how many keys moved
    moved_keys = 0
    for key in test_keys:
        old_node = distribution.get(key, "unknown")
        new_node = ring.get_node(key)
        if old_node != new_node:
            moved_keys += 1
            
    print(f"\n🔄 Keys moved: {moved_keys}/{len(test_keys)} ({moved_keys/len(test_keys)*100:.1f}%)")
    print("   This demonstrates the efficiency of consistent hashing!")


async def demo_replication():
    """Demonstrate data replication."""
    print_header("Data Replication Demonstration")
    
    # Create a hash ring with 4 nodes
    ring = HashRing(virtual_nodes=10)
    
    for i in range(4):
        node_info = NodeInfo(
            id=f"node-{i+1}",
            host="localhost",
            port=8001 + i,
            status=NodeStatus.ACTIVE,
            last_heartbeat=time.time(),
            virtual_nodes=10
        )
        ring.add_node(node_info)
        
    print(f"✅ Created hash ring with {len(ring.nodes)} nodes")
    
    # Test replication
    print_section("Replication Test")
    
    test_keys = ["user:alice", "config:app", "session:123", "cache:key1"]
    
    for key in test_keys:
        primary_node = ring.get_node(key)
        replica_nodes = ring.get_replica_nodes(key, replication_factor=2)
        
        print(f"\n🔑 Key: {key}")
        print(f"   Primary: {primary_node}")
        print(f"   Replicas: {replica_nodes}")
        
        # Verify replicas are different from primary
        assert primary_node not in replica_nodes, f"Primary node {primary_node} found in replicas!"
        print(f"   ✅ Replicas are correctly distributed")


async def demo_node_operations():
    """Demonstrate node operations."""
    print_header("Node Operations Demonstration")
    
    # Create a node
    config = NodeConfig(
        node_id="demo-node",
        host="localhost",
        port=8001,
        virtual_nodes=10,
        replication_factor=2
    )
    
    node = Node(config)
    print(f"✅ Created node: {node.node_id}")
    
    # Start the node
    await node.start()
    print(f"✅ Started node")
    
    # Test basic operations
    print_section("Basic Key-Value Operations")
    
    # Test PUT operation
    result = await node.put("test-key", "test-value")
    print(f"PUT result: {result}")
    
    # Test GET operation
    result = await node.get("test-key")
    print(f"GET result: {result}")
    
    # Test GET non-existent key
    result = await node.get("non-existent")
    print(f"GET non-existent result: {result}")
    
    # Get node status
    status = node.get_status()
    print_section("Node Status")
    print(f"Node ID: {status['node_id']}")
    print(f"Host: {status['host']}:{status['port']}")
    print(f"Running: {status['is_running']}")
    print(f"Total keys: {status['storage']['total_keys']}")
    print(f"Total requests: {status['statistics']['total_requests']}")
    
    # Stop the node
    await node.stop()
    print(f"✅ Stopped node")


async def demo_cluster_management():
    """Demonstrate cluster management."""
    print_header("Cluster Management Demonstration")
    
    # Create cluster configuration
    config = NodeConfig(
        node_id="cluster-demo",
        host="localhost",
        port=8001,
        virtual_nodes=10,
        replication_factor=2
    )
    
    # Create and start node
    node = Node(config)
    await node.start()
    
    print(f"✅ Created and started node: {node.node_id}")
    
    # Get cluster status
    cluster_status = node.cluster_manager.get_cluster_status()
    print_section("Initial Cluster Status")
    print(f"Total nodes: {cluster_status['total_nodes']}")
    print(f"Active nodes: {cluster_status['active_nodes']}")
    print(f"Failed nodes: {cluster_status['failed_nodes']}")
    print(f"Ring size: {cluster_status['ring_size']}")
    
    # Simulate adding another node
    print_section("Simulating Node Addition")
    
    new_node_info = NodeInfo(
        id="node-2",
        host="localhost",
        port=8002,
        status=NodeStatus.ACTIVE,
        last_heartbeat=time.time(),
        virtual_nodes=10
    )
    
    await node.cluster_manager.add_node(new_node_info)
    
    # Get updated cluster status
    cluster_status = node.cluster_manager.get_cluster_status()
    print(f"✅ Added node-2 to cluster")
    print(f"Total nodes: {cluster_status['total_nodes']}")
    print(f"Active nodes: {cluster_status['active_nodes']}")
    
    # Test key distribution with multiple nodes
    print_section("Key Distribution with Multiple Nodes")
    
    test_keys = ["key1", "key2", "key3", "key4", "key5"]
    for key in test_keys:
        primary_node = node.cluster_manager.get_node(key)
        replica_nodes = node.cluster_manager.get_replica_nodes(key)
        print(f"   {key} → Primary: {primary_node}, Replicas: {replica_nodes}")
    
    # Stop the node
    await node.stop()
    print(f"✅ Stopped cluster demo node")


async def demo_fault_tolerance():
    """Demonstrate fault tolerance."""
    print_header("Fault Tolerance Demonstration")
    
    # Create a hash ring with 3 nodes
    ring = HashRing(virtual_nodes=10)
    
    # Add nodes
    for i in range(3):
        node_info = NodeInfo(
            id=f"node-{i+1}",
            host="localhost",
            port=8001 + i,
            status=NodeStatus.ACTIVE,
            last_heartbeat=time.time(),
            virtual_nodes=10
        )
        ring.add_node(node_info)
        
    print(f"✅ Created hash ring with {len(ring.nodes)} nodes")
    
    # Test key distribution before failure
    print_section("Key Distribution Before Node Failure")
    
    test_keys = ["user:alice", "config:app", "session:123"]
    before_distribution = {}
    
    for key in test_keys:
        node = ring.get_node(key)
        before_distribution[key] = node
        print(f"   {key} → {node}")
    
    # Simulate node failure
    print_section("Simulating Node Failure")
    
    ring.update_node_status("node-2", NodeStatus.FAILED)
    print(f"❌ Marked node-2 as failed")
    
    # Test key distribution after failure
    print_section("Key Distribution After Node Failure")
    
    after_distribution = {}
    for key in test_keys:
        node = ring.get_node(key)
        after_distribution[key] = node
        print(f"   {key} → {node}")
        
        # Check if the key moved to a different node
        if before_distribution[key] != node:
            print(f"      🔄 Moved from {before_distribution[key]} to {node}")
    
    # Count how many keys were affected
    affected_keys = sum(1 for key in test_keys 
                       if before_distribution[key] != after_distribution[key])
    
    print(f"\n📊 Fault Tolerance Summary:")
    print(f"   Keys affected by node failure: {affected_keys}/{len(test_keys)}")
    print(f"   System continues to function with remaining nodes!")


async def main():
    """Run all demonstrations."""
    print("🎯 HashRing Distributed Key-Value Store - Complete Demonstration")
    print("This demo showcases all the key features of the distributed system.")
    
    try:
        # Run all demos
        await demo_consistent_hashing()
        await demo_replication()
        await demo_node_operations()
        await demo_cluster_management()
        await demo_fault_tolerance()
        
        print_header("Demonstration Complete")
        print("🎉 All demonstrations completed successfully!")
        print("\n💡 Key Features Demonstrated:")
        print("   ✅ Consistent Hashing - Efficient data distribution")
        print("   ✅ Data Replication - Fault tolerance")
        print("   ✅ Node Operations - Basic key-value operations")
        print("   ✅ Cluster Management - Dynamic membership")
        print("   ✅ Fault Tolerance - System resilience")
        print("\n🚀 Next Steps:")
        print("   1. Run the cluster: python examples/start_cluster.py")
        print("   2. Test the API: python examples/client_example.py")
        print("   3. Run tests: python run_tests.py")
        
    except Exception as e:
        print(f"\n❌ Demonstration failed: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main()) 