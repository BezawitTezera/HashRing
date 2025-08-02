#!/usr/bin/env python3
"""
Installation script for the HashRing distributed key-value store.

This script helps users set up the project by installing dependencies
and running initial tests.
"""

import subprocess
import sys
import os
from pathlib import Path


def run_command(command, description):
    """Run a command and handle errors."""
    print(f"🔄 {description}...")
    try:
        result = subprocess.run(command, shell=True, check=True, capture_output=True, text=True)
        print(f"✅ {description} completed successfully")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ {description} failed:")
        print(f"   Error: {e}")
        if e.stdout:
            print(f"   Output: {e.stdout}")
        if e.stderr:
            print(f"   Error output: {e.stderr}")
        return False


def check_python_version():
    """Check if Python version is compatible."""
    print("🐍 Checking Python version...")
    
    if sys.version_info < (3, 8):
        print(f"❌ Python 3.8 or higher is required. Current version: {sys.version}")
        return False
    
    print(f"✅ Python version {sys.version.split()[0]} is compatible")
    return True


def install_dependencies():
    """Install project dependencies."""
    print("\n📦 Installing dependencies...")
    
    # Check if pip is available
    try:
        subprocess.run([sys.executable, "-m", "pip", "--version"], check=True, capture_output=True)
    except subprocess.CalledProcessError:
        print("❌ pip is not available. Please install pip first.")
        return False
    
    # Install dependencies
    if not run_command(f"{sys.executable} -m pip install -r requirements.txt", "Installing dependencies"):
        return False
    
    return True


def run_tests():
    """Run the test suite."""
    print("\n🧪 Running tests...")
    
    if not run_command(f"{sys.executable} run_tests.py", "Running test suite"):
        return False
    
    return True


def create_directories():
    """Create necessary directories."""
    print("\n📁 Creating directories...")
    
    directories = ["data", "logs"]
    
    for directory in directories:
        dir_path = Path(directory)
        if not dir_path.exists():
            dir_path.mkdir(parents=True, exist_ok=True)
            print(f"✅ Created directory: {directory}")
        else:
            print(f"✅ Directory already exists: {directory}")
    
    return True


def show_next_steps():
    """Show next steps for the user."""
    print("\n🎉 Installation completed successfully!")
    print("\n📋 Next Steps:")
    print("   1. Run the demonstration:")
    print("      python demo.py")
    print("\n   2. Start a 3-node cluster:")
    print("      python examples/start_cluster.py")
    print("\n   3. Test the API with the client:")
    print("      python examples/client_example.py")
    print("\n   4. Run tests:")
    print("      python run_tests.py")
    print("\n📚 Documentation:")
    print("   - README.md: Project overview and API reference")
    print("   - src/: Source code with detailed comments")
    print("   - examples/: Example scripts and usage")
    print("   - tests/: Test suite")
    print("\n💡 Tips:")
    print("   - Make sure ports 8001, 8002, 8003 are available for the cluster")
    print("   - The system uses consistent hashing for data distribution")
    print("   - Data is replicated across nodes for fault tolerance")
    print("   - Each node provides a REST API for key-value operations")


def main():
    """Main installation function."""
    print("🚀 HashRing Distributed Key-Value Store - Installation")
    print("=" * 60)
    
    # Check Python version
    if not check_python_version():
        sys.exit(1)
    
    # Create directories
    if not create_directories():
        sys.exit(1)
    
    # Install dependencies
    if not install_dependencies():
        print("\n❌ Installation failed. Please check the error messages above.")
        sys.exit(1)
    
    # Run tests
    if not run_tests():
        print("\n⚠️  Tests failed, but installation completed. You may want to investigate the test failures.")
    
    # Show next steps
    show_next_steps()


if __name__ == "__main__":
    main() 