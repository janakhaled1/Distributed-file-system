#!/bin/bash

# Compilation script for Distributed File System

echo "╔════════════════════════════════════════════════════╗"
echo "║     COMPILING DISTRIBUTED FILE SYSTEM              ║"
echo "╚════════════════════════════════════════════════════╝"
echo ""

# Create bin directory for compiled classes
mkdir -p bin

# Compile all Java files
echo "[COMPILE] Compiling Java source files..."
javac -d bin -sourcepath src/main/java \
    src/main/java/dfs/utils/*.java \
    src/main/java/dfs/messaging/*.java \
    src/main/java/dfs/raft/*.java \
    src/main/java/dfs/node/*.java

if [ $? -eq 0 ]; then
    echo "[COMPILE] ✓ Compilation successful!"
    echo ""
    echo "Compiled classes are in: bin/"
    echo ""
    echo "Next steps:"
    echo "  1. Start each node in separate terminals:"
    echo "     ./start_node.sh node1"
    echo "     ./start_node.sh node2"
    echo "     ./start_node.sh node3"
    echo "     ./start_node.sh node4"
    echo ""
else
    echo "[COMPILE] ✗ Compilation failed!"
    exit 1
fi