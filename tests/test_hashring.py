"""
Tests for the HashRing consistent hashing implementation.
"""

import pytest
from src.hashring import HashRing
from src.utils import NodeInfo, NodeStatus


class TestHashRing:
    """Test cases for the HashRing class."""
    
    def test_init(self):
        """Test HashRing initialization."""
        ring = HashRing(virtual_nodes=100)
        assert ring.virtual_nodes == 100
        assert len(ring.ring) == 0
        assert len(ring.sorted_hashes) == 0
        assert len(ring.nodes) == 0
        
    def test_add_node(self):
        """Test adding a node to the hash ring."""
        ring = HashRing(virtual_nodes=10)
        
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=0.0,
            virtual_nodes=10
        )
        
        ring.add_node(node_info)
        
        assert len(ring.nodes) == 1
        assert "node-1" in ring.nodes
        assert len(ring.ring) == 10  # 10 virtual nodes
        assert len(ring.sorted_hashes) == 10
        
    def test_remove_node(self):
        """Test removing a node from the hash ring."""
        ring = HashRing(virtual_nodes=10)
        
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=0.0,
            virtual_nodes=10
        )
        
        ring.add_node(node_info)
        assert len(ring.nodes) == 1
        
        ring.remove_node("node-1")
        assert len(ring.nodes) == 0
        assert len(ring.ring) == 0
        assert len(ring.sorted_hashes) == 0
        
    def test_get_node_empty_ring(self):
        """Test getting a node from an empty ring."""
        ring = HashRing()
        assert ring.get_node("test-key") is None
        
    def test_get_node_single_node(self):
        """Test getting a node from a ring with one node."""
        ring = HashRing(virtual_nodes=10)
        
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=0.0,
            virtual_nodes=10
        )
        
        ring.add_node(node_info)
        
        # Should always return the same node for any key
        node1 = ring.get_node("key1")
        node2 = ring.get_node("key2")
        node3 = ring.get_node("key3")
        
        assert node1 == "node-1"
        assert node2 == "node-1"
        assert node3 == "node-1"
        
    def test_get_node_multiple_nodes(self):
        """Test getting a node from a ring with multiple nodes."""
        ring = HashRing(virtual_nodes=10)
        
        # Add multiple nodes
        for i in range(3):
            node_info = NodeInfo(
                id=f"node-{i+1}",
                host="localhost",
                port=8001 + i,
                status=NodeStatus.ACTIVE,
                last_heartbeat=0.0,
                virtual_nodes=10
            )
            ring.add_node(node_info)
            
        assert len(ring.nodes) == 3
        
        # Test that different keys map to different nodes
        keys = ["key1", "key2", "key3", "key4", "key5"]
        nodes = [ring.get_node(key) for key in keys]
        
        # Should get different nodes for different keys
        assert len(set(nodes)) > 1
        
    def test_get_replica_nodes(self):
        """Test getting replica nodes."""
        ring = HashRing(virtual_nodes=10)
        
        # Add multiple nodes
        for i in range(3):
            node_info = NodeInfo(
                id=f"node-{i+1}",
                host="localhost",
                port=8001 + i,
                status=NodeStatus.ACTIVE,
                last_heartbeat=0.0,
                virtual_nodes=10
            )
            ring.add_node(node_info)
            
        # Test with replication factor 2
        replicas = ring.get_replica_nodes("test-key", 2)
        assert len(replicas) == 2
        
        # Replicas should be different from primary
        primary = ring.get_node("test-key")
        assert primary not in replicas
        
    def test_get_replica_nodes_insufficient_nodes(self):
        """Test getting replica nodes when there aren't enough nodes."""
        ring = HashRing(virtual_nodes=10)
        
        # Add only one node
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=0.0,
            virtual_nodes=10
        )
        ring.add_node(node_info)
        
        # Should return empty list when replication factor > available nodes
        replicas = ring.get_replica_nodes("test-key", 2)
        assert replicas == []
        
    def test_update_node_status(self):
        """Test updating node status."""
        ring = HashRing(virtual_nodes=10)
        
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=0.0,
            virtual_nodes=10
        )
        ring.add_node(node_info)
        
        # Update status to failed
        ring.update_node_status("node-1", NodeStatus.FAILED)
        assert ring.nodes["node-1"].status == NodeStatus.FAILED
        
    def test_get_ring_distribution(self):
        """Test getting ring distribution."""
        ring = HashRing(virtual_nodes=10)
        
        # Add multiple nodes
        for i in range(3):
            node_info = NodeInfo(
                id=f"node-{i+1}",
                host="localhost",
                port=8001 + i,
                status=NodeStatus.ACTIVE,
                last_heartbeat=0.0,
                virtual_nodes=10
            )
            ring.add_node(node_info)
            
        distribution = ring.get_ring_distribution()
        
        assert len(distribution) == 3
        assert all(count == 10 for count in distribution.values())
        
    def test_get_ring_size(self):
        """Test getting ring size."""
        ring = HashRing(virtual_nodes=10)
        
        # Add multiple nodes
        for i in range(3):
            node_info = NodeInfo(
                id=f"node-{i+1}",
                host="localhost",
                port=8001 + i,
                status=NodeStatus.ACTIVE,
                last_heartbeat=0.0,
                virtual_nodes=10
            )
            ring.add_node(node_info)
            
        assert ring.get_ring_size() == 30  # 3 nodes * 10 virtual nodes each
        
    def test_contains(self):
        """Test the __contains__ method."""
        ring = HashRing(virtual_nodes=10)
        
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=0.0,
            virtual_nodes=10
        )
        ring.add_node(node_info)
        
        assert "node-1" in ring
        assert "node-2" not in ring
        
    def test_len(self):
        """Test the __len__ method."""
        ring = HashRing(virtual_nodes=10)
        
        assert len(ring) == 0
        
        # Add multiple nodes
        for i in range(3):
            node_info = NodeInfo(
                id=f"node-{i+1}",
                host="localhost",
                port=8001 + i,
                status=NodeStatus.ACTIVE,
                last_heartbeat=0.0,
                virtual_nodes=10
            )
            ring.add_node(node_info)
            
        assert len(ring) == 3 