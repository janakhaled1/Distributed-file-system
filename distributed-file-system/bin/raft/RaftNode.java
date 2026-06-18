package dfs.raft;

import dfs.messaging.Message;
import dfs.messaging.NodeInterface;
import dfs.utils.NodeInfo;

import java.rmi.Naming;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Implements Raft consensus algorithm for leader election
 * States: FOLLOWER, CANDIDATE, LEADER
 */
public class RaftNode {
    
    public enum NodeState {
        FOLLOWER,
        CANDIDATE,
        LEADER
    }
    
    private final String nodeId;
    private final List<NodeInfo> allNodes;
    private NodeState state;
    private AtomicInteger currentTerm;
    private String votedFor;
    private String currentLeader;
    
    // Timeouts in milliseconds
    private static final int HEARTBEAT_INTERVAL = 1000;  // 1 second
    private static final int MIN_ELECTION_TIMEOUT = 3000; // 3 seconds
    private static final int MAX_ELECTION_TIMEOUT = 6000; // 6 seconds
    
    private long lastHeartbeatTime;
    private int electionTimeout;
    private ScheduledExecutorService scheduler;
    private ScheduledFuture<?> electionTask;
    private ScheduledFuture<?> heartbeatTask;
    
    private final Random random;
    private final Object stateLock = new Object();
    
    // Callback interface for node to handle leader changes
    public interface LeaderChangeListener {
        void onLeaderChanged(String newLeaderId);
    }
    
    private LeaderChangeListener listener;
    
    public RaftNode(String nodeId, List<NodeInfo> allNodes) {
        this.nodeId = nodeId;
        this.allNodes = allNodes;
        this.state = NodeState.FOLLOWER;
        this.currentTerm = new AtomicInteger(0);
        this.votedFor = null;
        this.currentLeader = null;
        this.random = new Random();
        this.scheduler = Executors.newScheduledThreadPool(2);
        this.lastHeartbeatTime = System.currentTimeMillis();
        this.electionTimeout = getRandomElectionTimeout();
        
        System.out.println("[RAFT] Node " + nodeId + " initialized as FOLLOWER");
    }
    
    /**
     * Start Raft consensus protocol
     */
    public void start() {
        resetElectionTimer();
        System.out.println("[RAFT] Node " + nodeId + " started Raft protocol");
    }
    
    /**
     * Set listener for leader changes
     */
    public void setLeaderChangeListener(LeaderChangeListener listener) {
        this.listener = listener;
    }
    
    /**
     * Get random election timeout to prevent split votes
     */
    private int getRandomElectionTimeout() {
        return MIN_ELECTION_TIMEOUT + random.nextInt(MAX_ELECTION_TIMEOUT - MIN_ELECTION_TIMEOUT);
    }
    
    /**
     * Reset election timer - called when receiving heartbeat
     */
    private void resetElectionTimer() {
        synchronized (stateLock) {
            if (electionTask != null) {
                electionTask.cancel(false);
            }
            
            electionTimeout = getRandomElectionTimeout();
            lastHeartbeatTime = System.currentTimeMillis();
            
            electionTask = scheduler.schedule(() -> {
                onElectionTimeout();
            }, electionTimeout, TimeUnit.MILLISECONDS);
        }
    }
    
    /**
     * Called when election timeout expires without hearing from leader
     */
    private void onElectionTimeout() {
        synchronized (stateLock) {
            if (state == NodeState.LEADER) {
                return; // Leaders don't start elections
            }
            
            System.out.println("[RAFT] Node " + nodeId + " election timeout - starting election");
            startElection();
        }
    }
    
    /**
     * Start a new election - transition to CANDIDATE state
     */
    private void startElection() {
        synchronized (stateLock) {
            state = NodeState.CANDIDATE;
            currentTerm.incrementAndGet();
            votedFor = nodeId; // Vote for self
            currentLeader = null;
            
            int term = currentTerm.get();
            System.out.println("[RAFT] Node " + nodeId + " starting election for term " + term);
            
            // Reset election timer
            resetElectionTimer();
            
            // Request votes from all other nodes
            Set<String> votesReceived = Collections.synchronizedSet(new HashSet<>());
            votesReceived.add(nodeId); // Vote for self
            
            int requiredVotes = (allNodes.size() / 2) + 1;
            
            // Send vote requests in parallel
            for (NodeInfo node : allNodes) {
                if (!node.getNodeId().equals(nodeId)) {
                    CompletableFuture.runAsync(() -> {
                        try {
                            NodeInterface remoteNode = (NodeInterface) Naming.lookup(node.getRmiUrl());
                            
                            Message voteRequest = new Message(Message.MessageType.RAFT_REQUEST_VOTE, nodeId, term);
                            voteRequest.setCandidateId(nodeId);
                            voteRequest.setLastLogIndex(0);
                            voteRequest.setLastLogTerm(0);
                            
                            Message response = remoteNode.requestVote(voteRequest);
                            
                            if (response.isVoteGranted() && response.getTerm() == term) {
                                votesReceived.add(node.getNodeId());
                                System.out.println("[RAFT] Node " + nodeId + " received vote from " + node.getNodeId());
                                
                                // Check if we have majority
                                if (votesReceived.size() >= requiredVotes) {
                                    becomeLeader();
                                }
                            }
                        } catch (Exception e) {
                            System.err.println("[RAFT] Failed to request vote from " + node.getNodeId() + ": " + e.getMessage());
                        }
                    });
                }
            }
        }
    }
    
    /**
     * Transition to LEADER state
     */
    private void becomeLeader() {
        synchronized (stateLock) {
            if (state != NodeState.CANDIDATE) {
                return; // Already changed state
            }
            
            state = NodeState.LEADER;
            currentLeader = nodeId;
            System.out.println("[RAFT] *** Node " + nodeId + " became LEADER for term " + currentTerm.get() + " ***");
            
            // Cancel election timer
            if (electionTask != null) {
                electionTask.cancel(false);
            }
            
            // Notify listener
            if (listener != null) {
                listener.onLeaderChanged(nodeId);
            }
            
            // Start sending heartbeats
            startHeartbeats();
        }
    }
    
    /**
     * Start sending periodic heartbeats as leader
     */
    private void startHeartbeats() {
        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
        }
        
        heartbeatTask = scheduler.scheduleAtFixedRate(() -> {
            sendHeartbeats();
        }, 0, HEARTBEAT_INTERVAL, TimeUnit.MILLISECONDS);
    }
    
    /**
     * Send heartbeat to all followers
     */
    private void sendHeartbeats() {
        synchronized (stateLock) {
            if (state != NodeState.LEADER) {
                if (heartbeatTask != null) {
                    heartbeatTask.cancel(false);
                }
                return;
            }
            
            int term = currentTerm.get();
            
            for (NodeInfo node : allNodes) {
                if (!node.getNodeId().equals(nodeId)) {
                    CompletableFuture.runAsync(() -> {
                        try {
                            NodeInterface remoteNode = (NodeInterface) Naming.lookup(node.getRmiUrl());
                            Message heartbeat = new Message(Message.MessageType.RAFT_HEARTBEAT, nodeId, term);
                            remoteNode.receiveHeartbeat(heartbeat);
                        } catch (Exception e) {
                            // Node may be down, continue
                        }
                    });
                }
            }
        }
    }
    
    /**
     * Handle incoming vote request
     */
    public Message handleVoteRequest(Message request) {
        synchronized (stateLock) {
            int requestTerm = request.getTerm();
            Message response = new Message(Message.MessageType.RAFT_VOTE_RESPONSE, nodeId, currentTerm.get());
            response.setVoteGranted(false);
            
            // If request term is greater, update our term and become follower
            if (requestTerm > currentTerm.get()) {
                currentTerm.set(requestTerm);
                state = NodeState.FOLLOWER;
                votedFor = null;
                currentLeader = null;
                
                if (heartbeatTask != null) {
                    heartbeatTask.cancel(false);
                }
            }
            
            // Grant vote if we haven't voted in this term
            if (requestTerm == currentTerm.get() && 
                (votedFor == null || votedFor.equals(request.getCandidateId()))) {
                votedFor = request.getCandidateId();
                response.setVoteGranted(true);
                response.setTerm(currentTerm.get());
                resetElectionTimer();
                System.out.println("[RAFT] Node " + nodeId + " granted vote to " + request.getCandidateId() + " for term " + requestTerm);
            }
            
            return response;
        }
    }
    
    /**
     * Handle incoming heartbeat
     */
    public void handleHeartbeat(Message heartbeat) {
        synchronized (stateLock) {
            int heartbeatTerm = heartbeat.getTerm();
            
            // If heartbeat term is greater or equal, recognize leader
            if (heartbeatTerm >= currentTerm.get()) {
                currentTerm.set(heartbeatTerm);
                
                if (state != NodeState.FOLLOWER) {
                    System.out.println("[RAFT] Node " + nodeId + " stepping down from " + state + " to FOLLOWER");
                    state = NodeState.FOLLOWER;
                    
                    if (heartbeatTask != null) {
                        heartbeatTask.cancel(false);
                    }
                }
                
                String newLeader = heartbeat.getSenderId();
                if (!newLeader.equals(currentLeader)) {
                    currentLeader = newLeader;
                    System.out.println("[RAFT] Node " + nodeId + " recognized " + newLeader + " as leader");
                    
                    if (listener != null) {
                        listener.onLeaderChanged(newLeader);
                    }
                }
                
                votedFor = null;
                resetElectionTimer();
            }
        }
    }
    
    /**
     * Get current leader ID
     */
    public String getCurrentLeader() {
        synchronized (stateLock) {
            return currentLeader;
        }
    }
    
    /**
     * Get current state
     */
    public NodeState getState() {
        synchronized (stateLock) {
            return state;
        }
    }
    
    /**
     * Shutdown Raft
     */
    public void shutdown() {
        if (electionTask != null) {
            electionTask.cancel(true);
        }
        if (heartbeatTask != null) {
            heartbeatTask.cancel(true);
        }
        scheduler.shutdown();
        System.out.println("[RAFT] Node " + nodeId + " shut down");
    }
}