package dfs.node;

import dfs.messaging.Message;
import dfs.messaging.Message.MessageType;
import dfs.messaging.NodeInterface;
import dfs.raft.RaftNode;
import dfs.utils.NodeInfo;

import java.io.*;
import java.nio.file.*;
import java.rmi.Naming;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.server.UnicastRemoteObject;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Main distributed file system node implementation
 * Implements TO-Multicasting and Raft consensus
 */
public class DistributedNode extends UnicastRemoteObject implements NodeInterface {
    
    private final String nodeId;
    private final NodeInfo thisNodeInfo;
    private final List<NodeInfo> allNodes;
    private final Path storageDir;
    
    // Logical clock for TO-Multicasting
    private AtomicInteger logicalClock;
    
    // Message queue ordered by timestamp (TO-Multicasting)
    private final PriorityQueue<Message> messageQueue;
    
    // Tracks acknowledgments received for each message
    // Map: messageId -> Set of nodes that have ACKed
    private final Map<String, Set<String>> acknowledgments;
    
    // Tracks messages we've sent
    private final Set<String> sentMessages;
    
    // Lock for queue operations
    private final Object queueLock = new Object();
    
    // Raft consensus for leader election
    private RaftNode raftNode;
    private volatile String currentLeader;
    
    // Executor for async operations
    private final ExecutorService executor;
    
    // Message processing thread
    private volatile boolean running = true;
    private Thread processingThread;
    
    public DistributedNode(String nodeId, String hostname, int port, 
                          String storagePath, List<NodeInfo> allNodes) throws RemoteException {
        super();
        this.nodeId = nodeId;
        this.thisNodeInfo = new NodeInfo(nodeId, hostname, port);
        this.allNodes = allNodes;
        this.storageDir = Paths.get(storagePath);
        this.logicalClock = new AtomicInteger(0);
        this.messageQueue = new PriorityQueue<>();
        this.acknowledgments = new ConcurrentHashMap<>();
        this.sentMessages = Collections.synchronizedSet(new HashSet<>());
        this.executor = Executors.newFixedThreadPool(10);
        this.currentLeader = null;
        
        // Create storage directory
        try {
            Files.createDirectories(storageDir);
            System.out.println("[NODE] Storage directory: " + storageDir.toAbsolutePath());
        } catch (IOException e) {
            System.err.println("[NODE] Failed to create storage directory: " + e.getMessage());
        }
        
        // Initialize Raft
        initializeRaft();
        
        System.out.println("[NODE] " + nodeId + " initialized on " + hostname + ":" + port);
    }
    
    /**
     * Initialize Raft consensus protocol
     */
    private void initializeRaft() {
        raftNode = new RaftNode(nodeId, allNodes);
        raftNode.setLeaderChangeListener(newLeaderId -> {
            currentLeader = newLeaderId;
            System.out.println("[NODE] Leader changed to: " + newLeaderId);
        });
        raftNode.start();
    }
    
    /**
     * Start the node and begin processing messages
     */
    public void start() {
        // Start message processing thread
        processingThread = new Thread(this::processMessageQueue);
        processingThread.setDaemon(false);
        processingThread.start();
        
        System.out.println("[NODE] " + nodeId + " started and ready");
    }
    
    /**
     * Continuously process messages from queue
     */
    private void processMessageQueue() {
        while (running) {
            try {
                Message message = null;
                
                synchronized (queueLock) {
                    if (!messageQueue.isEmpty()) {
                        Message candidate = messageQueue.peek();
                        
                        // Check if message has been ACKed by all nodes
                        if (isFullyAcknowledged(candidate)) {
                            message = messageQueue.poll();
                            System.out.println("[QUEUE] Dequeued for execution: " + message);
                        }
                    }
                }
                
                if (message != null) {
                    executeMessage(message);
                } else {
                    // No message ready, sleep briefly
                    Thread.sleep(100);
                }
                
            } catch (InterruptedException e) {
                if (!running) break;
            } catch (Exception e) {
                System.err.println("[QUEUE] Error processing message: " + e.getMessage());
                e.printStackTrace();
            }
        }
    }
    
    /**
     * Check if message has been acknowledged by all nodes
     */
    private boolean isFullyAcknowledged(Message message) {
        Set<String> acks = acknowledgments.get(message.getMessageId());
        if (acks == null) return false;
        
        // Need ACK from all nodes (including self)
        return acks.size() >= allNodes.size();
    }
    
    /**
     * Execute a message after it's fully acknowledged
     */
    private void executeMessage(Message message) {
        try {
            System.out.println("[EXECUTE] Processing: " + message);
            
            switch (message.getType()) {
                case UPLOAD:
                    handleUpload(message);
                    break;
                    
                case DELETE:
                    handleDelete(message);
                    break;
                    
                case DOWNLOAD:
                    handleDownload(message);
                    break;
                    
                case SEARCH:
                    handleSearch(message);
                    break;
                    
                default:
                    System.out.println("[EXECUTE] Unknown message type: " + message.getType());
            }
            
            // Clean up acknowledgments
            acknowledgments.remove(message.getMessageId());
            
        } catch (Exception e) {
            System.err.println("[EXECUTE] Error executing message: " + e.getMessage());
            e.printStackTrace();
        }
    }
    
    /**
     * Handle UPLOAD operation - all nodes execute
     */
    private void handleUpload(Message message) {
        try {
            String fileName = message.getFileName();
            byte[] fileData = message.getFileData();
            
            if (fileData == null || fileData.length == 0) {
                System.out.println("[UPLOAD] No file data received");
                return;
            }
            
            Path filePath = storageDir.resolve(fileName);
            Files.write(filePath, fileData);
            
            System.out.println("[UPLOAD] ✓ File '" + fileName + "' saved (" + fileData.length + " bytes)");
            
        } catch (IOException e) {
            System.err.println("[UPLOAD] Failed: " + e.getMessage());
        }
    }
    
    /**
     * Handle DELETE operation - all nodes execute
     */
    private void handleDelete(Message message) {
        try {
            String fileName = message.getFileName();
            Path filePath = storageDir.resolve(fileName);
            
            if (Files.exists(filePath)) {
                Files.delete(filePath);
                System.out.println("[DELETE] ✓ File '" + fileName + "' deleted");
            } else {
                System.out.println("[DELETE] File '" + fileName + "' not found");
            }
            
        } catch (IOException e) {
            System.err.println("[DELETE] Failed: " + e.getMessage());
        }
    }
    
    /**
     * Handle DOWNLOAD operation - only leader executes
     */
    private void handleDownload(Message message) {
        if (!nodeId.equals(currentLeader)) {
            return; // Only leader responds
        }
        
        try {
            String fileName = message.getFileName();
            Path filePath = storageDir.resolve(fileName);
            
            if (Files.exists(filePath)) {
                byte[] fileData = Files.readAllBytes(filePath);
                System.out.println("[DOWNLOAD] ✓ Leader " + nodeId + " serving '" + fileName + "' (" + fileData.length + " bytes)");
                System.out.println("[DOWNLOAD] Requester: " + message.getSenderId() + " can retrieve file from leader");
            } else {
                System.out.println("[DOWNLOAD] Leader " + nodeId + " - File '" + fileName + "' not found");
            }
            
        } catch (IOException e) {
            System.err.println("[DOWNLOAD] Failed: " + e.getMessage());
        }
    }
    
    /**
     * Handle SEARCH operation - only leader executes
     */
    private void handleSearch(Message message) {
        if (!nodeId.equals(currentLeader)) {
            return; // Only leader responds
        }
        
        try {
            String searchPattern = message.getFileName();
            System.out.println("[SEARCH] Leader " + nodeId + " searching for: " + searchPattern);
            
            List<String> results = new ArrayList<>();
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(storageDir, searchPattern)) {
                for (Path entry : stream) {
                    results.add(entry.getFileName().toString());
                }
            }
            
            if (results.isEmpty()) {
                System.out.println("[SEARCH] No files matching '" + searchPattern + "'");
            } else {
                System.out.println("[SEARCH] ✓ Found " + results.size() + " file(s): " + results);
            }
            
        } catch (IOException e) {
            System.err.println("[SEARCH] Failed: " + e.getMessage());
        }
    }
    
    /**
     * Initiate a file operation request (TO-Multicast)
     */
    public void initiateRequest(MessageType type, String fileName, byte[] fileData) {
        // Update logical clock
        int timestamp = logicalClock.incrementAndGet();
        
        // Create message
        Message message = new Message(type, nodeId, timestamp, fileName);
        if (fileData != null) {
            message.setFileData(fileData);
        }
        
        System.out.println("[REQUEST] Initiating " + type + " for '" + fileName + "' with timestamp " + timestamp);
        
        // Track this message
        sentMessages.add(message.getMessageId());
        
        // Initialize acknowledgment tracking
        acknowledgments.put(message.getMessageId(), Collections.synchronizedSet(new HashSet<>()));
        
        // Multicast to all nodes (including self)
        multicastMessage(message);
    }
    
    /**
     * Multicast message to all nodes
     */
    private void multicastMessage(Message message) {
        for (NodeInfo node : allNodes) {
            executor.submit(() -> {
                try {
                    if (node.getNodeId().equals(nodeId)) {
                        // Send to self
                        receiveMessage(message);
                    } else {
                        // Send to remote node
                        NodeInterface remoteNode = (NodeInterface) Naming.lookup(node.getRmiUrl());
                        remoteNode.receiveMessage(message);
                    }
                } catch (Exception e) {
                    System.err.println("[MULTICAST] Failed to send to " + node.getNodeId() + ": " + e.getMessage());
                }
            });
        }
    }
    
    @Override
    public void receiveMessage(Message message) throws RemoteException {
        try {
            // Update logical clock
            int receivedTimestamp = message.getTimestamp();
            logicalClock.set(Math.max(logicalClock.get(), receivedTimestamp) + 1);
            
            System.out.println("[RECEIVE] Message: " + message + " | Clock: " + logicalClock.get());
            
            // Add to priority queue
            synchronized (queueLock) {
                messageQueue.offer(message);
                System.out.println("[QUEUE] Added to queue (size: " + messageQueue.size() + ")");
            }
            
            // Send ACK to all nodes (ACKs are NOT queued)
            Message ack = new Message(MessageType.ACK, nodeId, logicalClock.get(), "ACK");
            ack.setAdditionalInfo(message.getMessageId());
            multicastAcknowledgment(ack, message.getMessageId());
            
        } catch (Exception e) {
            System.err.println("[RECEIVE] Error: " + e.getMessage());
            throw new RemoteException("Failed to receive message", e);
        }
    }
    
    /**
     * Multicast acknowledgment to all nodes
     */
    private void multicastAcknowledgment(Message ack, String originalMessageId) {
        for (NodeInfo node : allNodes) {
            executor.submit(() -> {
                try {
                    if (node.getNodeId().equals(nodeId)) {
                        receiveAcknowledgment(ack, originalMessageId);
                    } else {
                        NodeInterface remoteNode = (NodeInterface) Naming.lookup(node.getRmiUrl());
                        remoteNode.receiveAcknowledgment(ack, originalMessageId);
                    }
                } catch (Exception e) {
                    System.err.println("[ACK] Failed to send to " + node.getNodeId() + ": " + e.getMessage());
                }
            });
        }
    }
    
    @Override
    public void receiveAcknowledgment(Message ack, String originalMessageId) throws RemoteException {
        String ackSender = ack.getSenderId();
        
        System.out.println("[ACK] Received from " + ackSender + " for message " + originalMessageId.substring(0, 8));
        
        // Initialize set if ACK arrives before message (race condition handling)
        acknowledgments.computeIfAbsent(originalMessageId, k -> Collections.synchronizedSet(new HashSet<>()));
        
        Set<String> acks = acknowledgments.get(originalMessageId);
        if (acks != null) {
            acks.add(ackSender);
            System.out.println("[ACK] Progress: " + acks.size() + "/" + allNodes.size() + " for message " + originalMessageId.substring(0, 8));
        }
    }
    
    // RMI Interface implementations
    
    @Override
    public String getNodeId() throws RemoteException {
        return nodeId;
    }
    
    @Override
    public boolean ping() throws RemoteException {
        return true;
    }
    
    @Override
    public String getLeaderId() throws RemoteException {
        return currentLeader;
    }
    
    @Override
    public Message requestVote(Message request) throws RemoteException {
        return raftNode.handleVoteRequest(request);
    }
    
    @Override
    public void receiveHeartbeat(Message heartbeat) throws RemoteException {
        raftNode.handleHeartbeat(heartbeat);
    }
    
    /**
     * List files in storage
     */
    public void listFiles() {
        try {
            System.out.println("\n[FILES] Listing files in " + nodeId + ":");
            System.out.println("========================================");
            
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(storageDir)) {
                boolean hasFiles = false;
                for (Path entry : stream) {
                    if (Files.isRegularFile(entry)) {
                        long size = Files.size(entry);
                        System.out.println("  - " + entry.getFileName() + " (" + size + " bytes)");
                        hasFiles = true;
                    }
                }
                
                if (!hasFiles) {
                    System.out.println("  (no files)");
                }
            }
            System.out.println("========================================\n");
            
        } catch (IOException e) {
            System.err.println("[FILES] Error listing files: " + e.getMessage());
        }
    }
    
    /**
     * Shutdown the node
     */
    public void shutdown() {
        running = false;
        
        if (processingThread != null) {
            processingThread.interrupt();
        }
        
        executor.shutdown();
        raftNode.shutdown();
        
        System.out.println("[NODE] " + nodeId + " shut down");
    }
}