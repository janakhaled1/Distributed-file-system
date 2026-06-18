package dfs.node;

import dfs.messaging.Message.MessageType;
import dfs.utils.NodeInfo;

import java.io.*;
import java.nio.file.*;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.Naming;
import java.util.*;

/**
 * Launcher for individual distributed file system nodes
 */
public class NodeLauncher {
    
    private static final String CONFIG_FILE = "config/nodes.config";
    
    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: java NodeLauncher <nodeId>");
            System.err.println("Example: java NodeLauncher node1");
            System.exit(1);
        }
        
        String nodeId = args[0];
        
        try {
            // Load all node configurations
            List<NodeInfo> allNodes = loadNodeConfigurations();
            
            // Find this node's configuration
            NodeInfo thisNode = allNodes.stream()
                .filter(n -> n.getNodeId().equals(nodeId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Node " + nodeId + " not found in configuration"));
            
            System.out.println("╔════════════════════════════════════════════════════╗");
            System.out.println("║   DISTRIBUTED FILE SYSTEM - NODE LAUNCHER         ║");
            System.out.println("╚════════════════════════════════════════════════════╝");
            System.out.println();
            System.out.println("Starting Node: " + nodeId);
            System.out.println("Hostname: " + thisNode.getHostname());
            System.out.println("Port: " + thisNode.getPort());
            System.out.println("All Nodes: " + allNodes.size());
            System.out.println();
            
            // Get storage path from config
            String storagePath = getStoragePath(nodeId);
            
            // Create RMI registry for this node
            System.out.println("[INIT] Creating RMI registry on port " + thisNode.getPort() + "...");
            Registry registry = LocateRegistry.createRegistry(thisNode.getPort());
            
            // Create and register the node
            System.out.println("[INIT] Creating node instance...");
            DistributedNode node = new DistributedNode(
                nodeId,
                thisNode.getHostname(),
                thisNode.getPort(),
                storagePath,
                allNodes
            );
            
            // Bind to RMI registry
            String rmiUrl = "//" + thisNode.getHostname() + ":" + thisNode.getPort() + "/" + thisNode.getRmiName();
            Naming.rebind(rmiUrl, node);
            System.out.println("[INIT] Node bound to: " + rmiUrl);
            
            // Start the node
            node.start();
            
            System.out.println();
            System.out.println("╔════════════════════════════════════════════════════╗");
            System.out.println("║          NODE " + nodeId.toUpperCase() + " READY AND RUNNING            ║");
            System.out.println("╚════════════════════════════════════════════════════╝");
            System.out.println();
            System.out.println("Available commands:");
            System.out.println("  upload <file>     - Upload a file");
            System.out.println("  download <file>   - Download a file");
            System.out.println("  delete <file>     - Delete a file");
            System.out.println("  search <pattern>  - Search for files");
            System.out.println("  list              - List local files");
            System.out.println("  leader            - Show current leader");
            System.out.println("  quit              - Shutdown node");
            System.out.println();
            
            // Interactive command loop
            runCommandLoop(node);
            
        } catch (Exception e) {
            System.err.println("[ERROR] Failed to start node: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
    
    /**
     * Load node configurations from config file
     */
    private static List<NodeInfo> loadNodeConfigurations() throws IOException {
        List<NodeInfo> nodes = new ArrayList<>();
        
        Path configPath = Paths.get(CONFIG_FILE);
        if (!Files.exists(configPath)) {
            throw new FileNotFoundException("Configuration file not found: " + CONFIG_FILE);
        }
        
        List<String> lines = Files.readAllLines(configPath);
        for (String line : lines) {
            line = line.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            
            String[] parts = line.split(",");
            if (parts.length >= 3) {
                String nodeId = parts[0].trim();
                String hostname = parts[1].trim();
                int port = Integer.parseInt(parts[2].trim());
                
                nodes.add(new NodeInfo(nodeId, hostname, port));
            }
        }
        
        return nodes;
    }
    
    /**
     * Get storage path for a node from config
     */
    private static String getStoragePath(String nodeId) throws IOException {
        Path configPath = Paths.get(CONFIG_FILE);
        List<String> lines = Files.readAllLines(configPath);
        
        for (String line : lines) {
            line = line.trim();
            if (line.startsWith(nodeId + ",")) {
                String[] parts = line.split(",");
                if (parts.length >= 4) {
                    return parts[3].trim();
                }
            }
        }
        
        // Default path
        return "storage/" + nodeId;
    }
    
    /**
     * Interactive command loop
     */
    private static void runCommandLoop(DistributedNode node) {
        Scanner scanner = new Scanner(System.in);
        
        while (true) {
            try {
                System.out.print("> ");
                String input = scanner.nextLine().trim();
                
                if (input.isEmpty()) {
                    continue;
                }
                
                String[] parts = input.split("\\s+", 2);
                String command = parts[0].toLowerCase();
                String argument = parts.length > 1 ? parts[1] : "";
                
                switch (command) {
                    case "upload":
                        handleUpload(node, argument);
                        break;
                        
                    case "download":
                        handleDownload(node, argument);
                        break;
                        
                    case "delete":
                        handleDelete(node, argument);
                        break;
                        
                    case "search":
                        handleSearch(node, argument);
                        break;
                        
                    case "list":
                        node.listFiles();
                        break;
                        
                    case "leader":
                        showLeader(node);
                        break;
                        
                    case "quit":
                    case "exit":
                        System.out.println("Shutting down node...");
                        node.shutdown();
                        System.exit(0);
                        break;
                        
                    default:
                        System.out.println("Unknown command: " + command);
                }
                
            } catch (Exception e) {
                System.err.println("Error: " + e.getMessage());
            }
        }
    }
    
    private static void handleUpload(DistributedNode node, String filePath) {
        if (filePath.isEmpty()) {
            System.out.println("Usage: upload <file-path>");
            return;
        }
        
        try {
            Path path = Paths.get(filePath);
            if (!Files.exists(path)) {
                System.out.println("File not found: " + filePath);
                return;
            }
            
            byte[] fileData = Files.readAllBytes(path);
            String fileName = path.getFileName().toString();
            
            System.out.println("Uploading '" + fileName + "' (" + fileData.length + " bytes)...");
            node.initiateRequest(MessageType.UPLOAD, fileName, fileData);
            
        } catch (IOException e) {
            System.err.println("Upload failed: " + e.getMessage());
        }
    }
    
    private static void handleDownload(DistributedNode node, String fileName) {
        if (fileName.isEmpty()) {
            System.out.println("Usage: download <filename>");
            return;
        }
        
        System.out.println("Requesting download of '" + fileName + "'...");
        node.initiateRequest(MessageType.DOWNLOAD, fileName, null);
    }
    
    private static void handleDelete(DistributedNode node, String fileName) {
        if (fileName.isEmpty()) {
            System.out.println("Usage: delete <filename>");
            return;
        }
        
        System.out.println("Requesting deletion of '" + fileName + "'...");
        node.initiateRequest(MessageType.DELETE, fileName, null);
    }
    
    private static void handleSearch(DistributedNode node, String pattern) {
        if (pattern.isEmpty()) {
            System.out.println("Usage: search <pattern>");
            System.out.println("Examples: search *.txt, search test*");
            return;
        }
        
        System.out.println("Searching for: " + pattern);
        node.initiateRequest(MessageType.SEARCH, pattern, null);
    }
    
    private static void showLeader(DistributedNode node) {
        try {
            String leader = node.getLeaderId();
            if (leader != null) {
                System.out.println("Current leader: " + leader);
            } else {
                System.out.println("No leader elected yet");
            }
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
        }
    }
}