"""
Tests for utility functions.
"""

import pytest
import time
from src.utils import (
    NodeStatus, NodeInfo, generate_hash, get_timestamp, serialize_data,
    deserialize_data, is_node_alive, calculate_replica_nodes, format_bytes,
    validate_key
)


class TestNodeStatus:
    """Test cases for NodeStatus enum."""
    
    def test_node_status_values(self):
        """Test NodeStatus enum values."""
        assert NodeStatus.ACTIVE.value == "active"
        assert NodeStatus.FAILED.value == "failed"
        assert NodeStatus.JOINING.value == "joining"
        assert NodeStatus.LEAVING.value == "leaving"


class TestNodeInfo:
    """Test cases for NodeInfo dataclass."""
    
    def test_node_info_creation(self):
        """Test creating a NodeInfo instance."""
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=123.456,
            virtual_nodes=150
        )
        
        assert node_info.id == "node-1"
        assert node_info.host == "localhost"
        assert node_info.port == 8001
        assert node_info.status == NodeStatus.ACTIVE
        assert node_info.last_heartbeat == 123.456
        assert node_info.virtual_nodes == 150
        
    def test_node_info_to_dict(self):
        """Test converting NodeInfo to dictionary."""
        node_info = NodeInfo(
            id="node-1",
            host="localhost",
            port=8001,
            status=NodeStatus.ACTIVE,
            last_heartbeat=123.456,
            virtual_nodes=150
        )
        
        data = node_info.to_dict()
        
        assert data["id"] == "node-1"
        assert data["host"] == "localhost"
        assert data["port"] == 8001
        assert data["status"] == "active"
        assert data["last_heartbeat"] == 123.456
        assert data["virtual_nodes"] == 150
        
    def test_node_info_from_dict(self):
        """Test creating NodeInfo from dictionary."""
        data = {
            "id": "node-1",
            "host": "localhost",
            "port": 8001,
            "status": "active",
            "last_heartbeat": 123.456,
            "virtual_nodes": 150
        }
        
        node_info = NodeInfo.from_dict(data)
        
        assert node_info.id == "node-1"
        assert node_info.host == "localhost"
        assert node_info.port == 8001
        assert node_info.status == NodeStatus.ACTIVE
        assert node_info.last_heartbeat == 123.456
        assert node_info.virtual_nodes == 150


class TestHashFunctions:
    """Test cases for hash-related functions."""
    
    def test_generate_hash(self):
        """Test hash generation."""
        hash1 = generate_hash("test-key")
        hash2 = generate_hash("test-key")
        hash3 = generate_hash("different-key")
        
        # Same key should produce same hash
        assert hash1 == hash2
        
        # Different keys should produce different hashes
        assert hash1 != hash3
        
        # Hash should be an integer
        assert isinstance(hash1, int)
        assert isinstance(hash2, int)
        assert isinstance(hash3, int)


class TestTimeFunctions:
    """Test cases for time-related functions."""
    
    def test_get_timestamp(self):
        """Test timestamp generation."""
        timestamp1 = get_timestamp()
        time.sleep(0.001)  # Small delay
        timestamp2 = get_timestamp()
        
        # Timestamps should be different
        assert timestamp1 < timestamp2
        
        # Timestamps should be floats
        assert isinstance(timestamp1, float)
        assert isinstance(timestamp2, float)
        
    def test_is_node_alive(self):
        """Test node alive status checking."""
        current_time = time.time()
        
        # Node with recent heartbeat should be alive
        assert is_node_alive(current_time - 5.0, timeout=15.0)
        
        # Node with old heartbeat should be dead
        assert not is_node_alive(current_time - 20.0, timeout=15.0)
        
        # Node with exact timeout should be alive (edge case)
        assert is_node_alive(current_time - 15.0, timeout=15.0)


class TestDataFunctions:
    """Test cases for data serialization/deserialization."""
    
    def test_serialize_deserialize(self):
        """Test data serialization and deserialization."""
        test_data = {
            "string": "hello world",
            "number": 42,
            "boolean": True,
            "list": [1, 2, 3],
            "dict": {"key": "value"},
            "none": None
        }
        
        # Serialize
        serialized = serialize_data(test_data)
        assert isinstance(serialized, str)
        
        # Deserialize
        deserialized = deserialize_data(serialized)
        assert deserialized == test_data
        
    def test_serialize_complex_data(self):
        """Test serialization of complex data types."""
        import datetime
        
        complex_data = {
            "timestamp": datetime.datetime.now(),
            "date": datetime.date.today(),
            "set": {1, 2, 3},  # Sets are converted to lists
            "tuple": (1, 2, 3)  # Tuples are converted to lists
        }
        
        serialized = serialize_data(complex_data)
        deserialized = deserialize_data(serialized)
        
        # Basic structure should be preserved
        assert "timestamp" in deserialized
        assert "date" in deserialized
        assert "set" in deserialized
        assert "tuple" in deserialized


class TestReplicaFunctions:
    """Test cases for replica-related functions."""
    
    def test_calculate_replica_nodes(self):
        """Test replica node calculation."""
        all_nodes = ["node-1", "node-2", "node-3", "node-4"]
        
        # Test with replication factor 2
        replicas = calculate_replica_nodes("node-1", all_nodes, 2)
        assert len(replicas) == 2
        assert "node-1" not in replicas  # Primary should not be in replicas
        assert all(replica in all_nodes for replica in replicas)
        
        # Test with replication factor 1
        replicas = calculate_replica_nodes("node-1", all_nodes, 1)
        assert len(replicas) == 1
        assert "node-1" not in replicas
        
    def test_calculate_replica_nodes_insufficient(self):
        """Test replica calculation with insufficient nodes."""
        all_nodes = ["node-1"]
        
        # Should return empty list when not enough nodes
        replicas = calculate_replica_nodes("node-1", all_nodes, 2)
        assert replicas == []
        
    def test_calculate_replica_nodes_primary_not_found(self):
        """Test replica calculation when primary node not found."""
        all_nodes = ["node-2", "node-3"]
        
        # Should return empty list when primary not in all_nodes
        replicas = calculate_replica_nodes("node-1", all_nodes, 2)
        assert replicas == []


class TestFormatFunctions:
    """Test cases for formatting functions."""
    
    def test_format_bytes(self):
        """Test byte formatting."""
        assert format_bytes(0) == "0B"
        assert format_bytes(1024) == "1.0KB"
        assert format_bytes(1024 * 1024) == "1.0MB"
        assert format_bytes(1024 * 1024 * 1024) == "1.0GB"
        assert format_bytes(1500) == "1.5KB"
        assert format_bytes(1536) == "1.5KB"


class TestValidationFunctions:
    """Test cases for validation functions."""
    
    def test_validate_key_valid(self):
        """Test valid key validation."""
        valid_keys = [
            "normal-key",
            "key_with_underscores",
            "key-with-dashes",
            "key123",
            "a" * 100,  # Long but valid
            "key with spaces",
            "key.with.dots"
        ]
        
        for key in valid_keys:
            assert validate_key(key) is True
            
    def test_validate_key_invalid(self):
        """Test invalid key validation."""
        invalid_keys = [
            "",  # Empty
            None,  # None
            123,  # Not string
            "a" * 1025,  # Too long
            "key\x00with\x01null",  # Contains null bytes
            "key\x02with\x03control",  # Contains control chars
        ]
        
        for key in invalid_keys:
            assert validate_key(key) is False 