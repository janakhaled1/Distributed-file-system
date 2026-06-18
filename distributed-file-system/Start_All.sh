#!/bin/bash

# Start all nodes in separate terminal windows

echo "╔════════════════════════════════════════════════════╗"
echo "║     STARTING DISTRIBUTED FILE SYSTEM               ║"
echo "╚════════════════════════════════════════════════════╝"
echo ""

# Check if compiled
if [ ! -d "bin" ]; then
    echo "✗ Error: Project not compiled."
    echo ""
    echo "Please run: ./compile.sh"
    exit 1
fi

# Check if security.policy exists
if [ ! -f "security.policy" ]; then
    echo "Creating security.policy..."
    cat > security.policy << 'EOF'
// RMI Security Policy - Grant all permissions for local testing
grant {
    permission java.security.AllPermission;
};
EOF
    echo "✓ security.policy created"
fi

echo "[CLEANUP] Checking for existing processes on ports..."
CLEANED=0

for port in 1099 1100 1101 1102; do
    # Try with lsof first
    if command -v lsof &> /dev/null; then
        pid=$(sudo lsof -ti:$port 2>/dev/null)
        if [ ! -z "$pid" ]; then
            echo "  Killing process on port $port (PID: $pid)"
            sudo kill -9 $pid 2>/dev/null
            CLEANED=1
        fi
    else
        # Fallback to netstat/ss
        if command -v ss &> /dev/null; then
            pid=$(sudo ss -lptn "sport = :$port" 2>/dev/null | grep -oP "pid=\K[0-9]+")
            if [ ! -z "$pid" ]; then
                echo "  Killing process on port $port (PID: $pid)"
                sudo kill -9 $pid 2>/dev/null
                CLEANED=1
            fi
        fi
    fi
done

if [ $CLEANED -eq 1 ]; then
    echo "  Waiting for ports to be released..."
    sleep 3
else
    echo "  All ports clear"
fi

echo ""
echo "[START] Launching nodes..."
echo ""

# Detect available terminal emulator
TERMINAL=""
if command -v gnome-terminal &> /dev/null; then
    TERMINAL="gnome-terminal"
    echo "Using: gnome-terminal"
elif command -v xterm &> /dev/null; then
    TERMINAL="xterm"
    echo "Using: xterm"
elif command -v konsole &> /dev/null; then
    TERMINAL="konsole"
    echo "Using: konsole"
elif command -v xfce4-terminal &> /dev/null; then
    TERMINAL="xfce4-terminal"
    echo "Using: xfce4-terminal"
elif command -v mate-terminal &> /dev/null; then
    TERMINAL="mate-terminal"
    echo "Using: mate-terminal"
else
    echo "✗ No suitable terminal emulator found!"
    echo ""
    echo "Please install one of:"
    echo "  - gnome-terminal: sudo apt install gnome-terminal"
    echo "  - xterm: sudo apt install xterm"
    echo "  - konsole: sudo apt install konsole"
    echo ""
    echo "OR manually start each node in separate terminals:"
    echo "  Terminal 1: ./start_node.sh node1"
    echo "  Terminal 2: ./start_node.sh node2"
    echo "  Terminal 3: ./start_node.sh node3"
    echo "  Terminal 4: ./start_node.sh node4"
    exit 1
fi

echo ""

# Start each node in a new terminal
for node in node1 node2 node3 node4; do
    echo "  Starting $node..."
    
    if [ "$TERMINAL" = "gnome-terminal" ]; then
        gnome-terminal --title="DFS - $node" -- bash -c "./start_node.sh $node; echo ''; echo 'Press Enter to close...'; read" &
    elif [ "$TERMINAL" = "xterm" ]; then
        xterm -T "DFS - $node" -hold -e "./start_node.sh $node" &
    elif [ "$TERMINAL" = "konsole" ]; then
        konsole --title "DFS - $node" --hold -e bash -c "./start_node.sh $node" &
    elif [ "$TERMINAL" = "xfce4-terminal" ]; then
        xfce4-terminal --title="DFS - $node" --hold -e "./start_node.sh $node" &
    elif [ "$TERMINAL" = "mate-terminal" ]; then
        mate-terminal --title="DFS - $node" -e "bash -c './start_node.sh $node; echo; echo Press Enter to close...; read'" &
    fi
    
    # Stagger the starts
    sleep 2
done

echo ""
echo "╔════════════════════════════════════════════════════╗"
echo "║     ALL NODES LAUNCHED                             ║"
echo "╚════════════════════════════════════════════════════╝"
echo ""
echo "✓ Four terminal windows should have opened"
echo ""
echo "⏳ IMPORTANT: Wait 10-15 seconds for:"
echo "   1. All nodes to initialize"
echo "   2. RMI registries to start"
echo "   3. Raft leader election to complete"
echo ""
echo "📋 You'll see messages like:"
echo "   [RAFT] Node nodeX election timeout - starting election"
echo "   [RAFT] *** Node nodeX became LEADER for term 1 ***"
echo ""
echo "🧪 Test commands (run in ANY node terminal):"
echo "   leader                        - Check current leader"
echo "   list                          - List files in this node"
echo "   upload /path/to/file.txt      - Upload a file"
echo "   search *.txt                  - Search for files"
echo "   download test1.txt            - Download a file"
echo "   delete test1.txt              - Delete a file"
echo "   quit                          - Shutdown node"
echo ""
echo "💡 To test TO-Multicasting consistency:"
echo "   1. In node1: upload /path/to/test1.txt"
echo "   2. IMMEDIATELY in node2: delete test1.txt"
echo "   3. Check 'list' in ALL nodes - should be identical!"
echo ""