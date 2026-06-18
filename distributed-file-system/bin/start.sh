#!/bin/bash

# Start a single node for Distributed File System

if [ -z "$1" ]; then
    echo "╔════════════════════════════════════════════════════╗"
    echo "║     ERROR: Node ID Required                        ║"
    echo "╚════════════════════════════════════════════════════╝"
    echo ""
    echo "Usage: ./start_node.sh <nodeId>"
    echo ""
    echo "Available nodes:"
    echo "  - node1 (port 1099)"
    echo "  - node2 (port 1100)"
    echo "  - node3 (port 1101)"
    echo "  - node4 (port 1102)"
    echo ""
    echo "Example: ./start_node.sh node1"
    exit 1
fi

NODE_ID=$1

# Check if compiled
if [ ! -d "bin" ]; then
    echo "╔════════════════════════════════════════════════════╗"
    echo "║     ERROR: Project Not Compiled                    ║"
    echo "╚════════════════════════════════════════════════════╝"
    echo ""
    echo "Please compile first: ./compile.sh"
    exit 1
fi

# Check if security.policy exists
if [ ! -f "security.policy" ]; then
    echo "╔════════════════════════════════════════════════════╗"
    echo "║     ERROR: security.policy Missing                 ║"
    echo "╚════════════════════════════════════════════════════╝"
    echo ""
    echo "Creating default security.policy..."
    cat > security.policy << 'EOF'
// RMI Security Policy - Grant all permissions for local testing
grant {
    permission java.security.AllPermission;
};
EOF
    echo "✓ security.policy created"
    echo ""
fi

# Get the absolute path to security.policy
POLICY_FILE=$(pwd)/security.policy

# Set Java RMI properties
export JAVA_RMI_SERVER_HOSTNAME=localhost

echo "╔════════════════════════════════════════════════════╗"
echo "║     STARTING NODE: $NODE_ID"
echo "╚════════════════════════════════════════════════════╝"
echo ""
echo "Security Policy: $POLICY_FILE"
echo "Classpath: bin/"
echo ""

# Start the node with proper RMI configuration
java -cp bin \
    -Djava.rmi.server.hostname=localhost \
    -Djava.rmi.server.useCodebaseOnly=false \
    -Djava.security.policy=file:$POLICY_FILE \
    dfs.node.NodeLauncher $NODE_ID

# Capture exit code
EXIT_CODE=$?

if [ $EXIT_CODE -ne 0 ]; then
    echo ""
    echo "╔════════════════════════════════════════════════════╗"
    echo "║     NODE TERMINATED WITH ERROR                     ║"
    echo "╚════════════════════════════════════════════════════╝"
    echo ""
    echo "Exit code: $EXIT_CODE"
fi

exit $EXIT_CODE