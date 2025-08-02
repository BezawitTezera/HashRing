# HashRing - Distributed Key-Value Store

A simplified, yet fully functional, distributed key-value store inspired by foundational systems like Amazon DynamoDB. This project demonstrates core distributed systems concepts including consistent hashing, data replication, fault tolerance, and inter-node communication.

## 🚀 Key Features

- **REST API**: Simple HTTP endpoints for storing and retrieving data
- **Consistent Hashing**: Efficient data partitioning with minimal data movement on cluster changes
- **Data Replication**: Configurable replication factor for fault tolerance
- **Inter-node Communication**: Nodes coordinate for data placement and replication
- **Fault Tolerance**: System remains operational even when nodes fail
- **Concurrent Request Handling**: Thread-safe operations with proper locking

## 🏗️ Architecture

### Core Components

1. **HashRing**: Implements consistent hashing algorithm for data partitioning
2. **Node**: Individual server instances that store and serve data
3. **Cluster**: Manages node membership and coordinates operations
4. **Replication Manager**: Handles data replication across nodes
5. **API Server**: FastAPI-based REST endpoints

### Data Flow

1. Client sends request to any node
2. Node uses consistent hashing to determine primary node for the key
3. Primary node stores data and replicates to other nodes
4. Replicas acknowledge successful storage
5. Response returned to client

## 📁 Project Structure

```
hashring/
├── src/
│   ├── __init__.py
│   ├── hashring.py          # Consistent hashing implementation
│   ├── node.py              # Individual node implementation
│   ├── cluster.py           # Cluster management
│   ├── replication.py       # Data replication logic
│   ├── api.py               # FastAPI REST endpoints
│   └── utils.py             # Utility functions
├── tests/
│   ├── __init__.py
│   ├── test_hashring.py
│   ├── test_node.py
│   ├── test_cluster.py
│   └── test_replication.py
├── examples/
│   ├── start_cluster.py     # Example cluster startup
│   └── client_example.py    # Example client usage
├── requirements.txt
├── setup.py
└── README.md
```

## 🛠️ Installation

1. Clone the repository:

```bash
git clone <repository-url>
cd hashring
```

2. Install dependencies:

```bash
pip install -r requirements.txt
```

## 🚀 Quick Start

### Start a 3-node cluster:

```bash
python examples/start_cluster.py
```

This will start 3 nodes on ports 8001, 8002, and 8003.

### Using the API:

```bash
# Store a value
curl -X PUT "http://localhost:8001/keys/my-key" \
     -H "Content-Type: application/json" \
     -d '{"value": "my-value"}'

# Retrieve a value
curl "http://localhost:8001/keys/my-key"
```

## 📚 API Reference

### PUT /keys/{key}

Store a value for a given key.

**Request:**

```json
{
  "value": "string"
}
```

**Response:**

```json
{
  "success": true,
  "message": "Value stored successfully",
  "primary_node": "node-1",
  "replicas": ["node-2", "node-3"]
}
```

### GET /keys/{key}

Retrieve a value for a given key.

**Response:**

```json
{
  "success": true,
  "value": "stored-value",
  "node": "node-1"
}
```

## 🔧 Configuration

Key configuration parameters:

- `REPLICATION_FACTOR`: Number of replicas per key (default: 2)
- `VIRTUAL_NODES`: Number of virtual nodes per physical node (default: 150)
- `HEARTBEAT_INTERVAL`: Node health check interval in seconds (default: 5)
- `NODE_TIMEOUT`: Time before marking node as failed (default: 15)

## 🧪 Testing

Run the test suite:

```bash
python -m pytest tests/
```

## 🎯 Distributed Systems Concepts Demonstrated

1. **Consistent Hashing**: Efficient data partitioning with minimal redistribution
2. **Data Replication**: Fault tolerance through multiple copies
3. **Node Failure Handling**: Automatic failover and recovery
4. **Load Balancing**: Even distribution of data across nodes
5. **Eventual Consistency**: Replication with eventual consistency model
6. **Inter-node Communication**: HTTP-based coordination between nodes

## 🔍 Monitoring

Each node provides health and status endpoints:

- `GET /health`: Node health status
- `GET /status`: Detailed node information including data distribution
- `GET /cluster`: Cluster membership information

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📄 License

MIT License - see LICENSE file for details.

