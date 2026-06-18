package dfs.utils;

import java.io.Serializable;

/**
 * Contains information about a node in the distributed system
 * Stored on every node for peer-to-peer communication
 */
public class NodeInfo implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String nodeId;          // Unique node identifier
    private String hostname;        // Hostname or IP address
    private int port;              // RMI registry port
    private String rmiName;        // Name in RMI registry
    
    public NodeInfo(String nodeId, String hostname, int port) {
        this.nodeId = nodeId;
        this.hostname = hostname;
        this.port = port;
        this.rmiName = "DFSNode_" + nodeId;
    }
    
    public String getNodeId() {
        return nodeId;
    }
    
    public String getHostname() {
        return hostname;
    }
    
    public int getPort() {
        return port;
    }
    
    public String getRmiName() {
        return rmiName;
    }
    
    /**
     * Get RMI URL for connecting to this node
     * @return RMI URL string
     */
    public String getRmiUrl() {
        return String.format("rmi://%s:%d/%s", hostname, port, rmiName);
    }
    
    @Override
    public String toString() {
        return String.format("Node[id=%s, host=%s, port=%d]", nodeId, hostname, port);
    }
    
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        NodeInfo nodeInfo = (NodeInfo) obj;
        return nodeId.equals(nodeInfo.nodeId);
    }
    
    @Override
    public int hashCode() {
        return nodeId.hashCode();
    }
}