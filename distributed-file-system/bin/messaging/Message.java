package dfs.messaging;

import java.io.Serializable;
import java.util.UUID;

/**
 * Base message class for all distributed system communications
 * Implements Serializable for RMI transmission
 */
public class Message implements Serializable, Comparable<Message> {
    private static final long serialVersionUID = 1L;
    
    // Message types
    public enum MessageType {
        UPLOAD, DOWNLOAD, DELETE, SEARCH,
        ACK, EXECUTE,
        RAFT_REQUEST_VOTE, RAFT_VOTE_RESPONSE,
        RAFT_HEARTBEAT, RAFT_APPEND_ENTRIES
    }
    
    private String messageId;           // Unique message identifier
    private MessageType type;            // Type of operation
    private String senderId;            // Node that sent this message
    private int timestamp;              // Logical clock timestamp
    private String fileName;            // File involved in operation
    private byte[] fileData;            // File content (for uploads)
    private String additionalInfo;      // Extra information
    
    // Raft-specific fields
    private int term;                   // Current term (for Raft)
    private String candidateId;         // Candidate requesting vote
    private int lastLogIndex;           // Index of candidate's last log entry
    private int lastLogTerm;            // Term of candidate's last log entry
    private boolean voteGranted;        // Vote response
    
    // Main constructor for operation messages
    public Message(MessageType type, String senderId, int timestamp, String fileName) {
        this.messageId = UUID.randomUUID().toString();
        this.type = type;
        this.senderId = senderId;
        this.timestamp = timestamp;
        this.fileName = fileName;
        this.term = 0;
    }
    
    // Constructor for Raft messages
    public Message(MessageType type, String senderId, int term) {
        this.messageId = UUID.randomUUID().toString();
        this.type = type;
        this.senderId = senderId;
        this.term = term;
        this.timestamp = 0;
    }
    
    /**
     * Compare messages for priority queue ordering
     * Orders by timestamp, then by messageId for tie-breaking
     */
    @Override
    public int compareTo(Message other) {
        if (this.timestamp != other.timestamp) {
            return Integer.compare(this.timestamp, other.timestamp);
        }
        // Tie breaker: use message ID for consistent ordering
        return this.messageId.compareTo(other.messageId);
    }
    
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        Message message = (Message) obj;
        return messageId.equals(message.messageId);
    }
    
    @Override
    public int hashCode() {
        return messageId.hashCode();
    }
    
    @Override
    public String toString() {
        return String.format("Message[id=%s, type=%s, sender=%s, ts=%d, file=%s]",
                messageId.substring(0, 8), type, senderId, timestamp, fileName);
    }
    
    // Getters and Setters
    public String getMessageId() { return messageId; }
    public MessageType getType() { return type; }
    public String getSenderId() { return senderId; }
    public int getTimestamp() { return timestamp; }
    public String getFileName() { return fileName; }
    public byte[] getFileData() { return fileData; }
    public void setFileData(byte[] fileData) { this.fileData = fileData; }
    public String getAdditionalInfo() { return additionalInfo; }
    public void setAdditionalInfo(String info) { this.additionalInfo = info; }
    
    // Raft getters/setters
    public int getTerm() { return term; }
    public void setTerm(int term) { this.term = term; }
    public String getCandidateId() { return candidateId; }
    public void setCandidateId(String candidateId) { this.candidateId = candidateId; }
    public int getLastLogIndex() { return lastLogIndex; }
    public void setLastLogIndex(int lastLogIndex) { this.lastLogIndex = lastLogIndex; }
    public int getLastLogTerm() { return lastLogTerm; }
    public void setLastLogTerm(int lastLogTerm) { this.lastLogTerm = lastLogTerm; }
    public boolean isVoteGranted() { return voteGranted; }
    public void setVoteGranted(boolean voteGranted) { this.voteGranted = voteGranted; }
}