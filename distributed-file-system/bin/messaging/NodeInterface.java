package dfs.messaging;

import java.rmi.Remote;
import java.rmi.RemoteException;

/**
 * RMI Remote Interface for distributed file system nodes
 * All methods can be invoked remotely by other nodes
 */
public interface NodeInterface extends Remote {
    
    /**
     * Receive a multicast message from another node
     * @param message The message to receive
     * @throws RemoteException If RMI communication fails
     */
    void receiveMessage(Message message) throws RemoteException;
    
    /**
     * Receive an acknowledgment from another node
     * @param ack The acknowledgment message
     * @param originalMessageId The ID of the original message being acknowledged
     * @throws RemoteException If RMI communication fails
     */
    void receiveAcknowledgment(Message ack, String originalMessageId) throws RemoteException;
    
    /**
     * Get the node's ID
     * @return Node identifier
     * @throws RemoteException If RMI communication fails
     */
    String getNodeId() throws RemoteException;
    
    /**
     * Check if node is alive (heartbeat)
     * @return true if node is responsive
     * @throws RemoteException If RMI communication fails
     */
    boolean ping() throws RemoteException;
    
    /**
     * Get current leader ID (for Raft)
     * @return Leader node ID or null if no leader
     * @throws RemoteException If RMI communication fails
     */
    String getLeaderId() throws RemoteException;
    
    /**
     * Receive Raft vote request
     * @param request Vote request message
     * @return Vote response message
     * @throws RemoteException If RMI communication fails
     */
    Message requestVote(Message request) throws RemoteException;
    
    /**
     * Receive Raft heartbeat/append entries
     * @param heartbeat Heartbeat message
     * @throws RemoteException If RMI communication fails
     */
    void receiveHeartbeat(Message heartbeat) throws RemoteException;
}