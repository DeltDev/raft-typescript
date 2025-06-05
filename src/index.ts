import { RaftNode } from './classes/RaftNode.js';
import { exit } from 'process';


const args = process.argv.slice(2);

if (args.length < 4) {
    console.error("Usage: npm start <nodeId> <host> <port> <peer1@host:port> [peer2@host:port] ...");
    console.error("Example: npm start node1 raft_node1 12345 node2@raft_node2:12346 node3@raft_node3:12347");
    console.error("For local testing outside Docker, host can be 'localhost' or '0.0.0.0'");
    exit(1);
}

const nodeId = args[0];
const host = args[1];
const port = parseInt(args[2], 10);
const peerDetails = args.slice(3);

if (isNaN(port)) {
    console.error("Invalid port number provided.");
    exit(1);
}

console.log(`Attempting to start Raft Node: ${nodeId} on ${host}:${port}`);
console.log("Peers:", peerDetails);

const node = new RaftNode(nodeId, host, port, peerDetails);

process.on('SIGINT', () => {
    console.log(`\n[${nodeId}] SIGINT received, shutting down...`);
    node.stop();
    setTimeout(() => exit(0), 1000);
});
process.on('SIGTERM', () => {
    console.log(`\n[${nodeId}] SIGTERM received, shutting down...`);
    node.stop();
    setTimeout(() => exit(0), 1000);
});
