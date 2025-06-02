
import { RaftNode } from './classes/RaftNode.js';
import { exit } from 'process';

const args = process.argv.slice(2);

if (args.length < 3) {
    console.error("Usage: npm start <nodeId> <port> <peer1@host:port> [peer2@host:port] ...");
    console.error("Example: npm start node1 12345 node2@localhost:12346 node3@localhost:12347");
    exit(1);
}

const nodeId = args[0];
const port = parseInt(args[1], 10);
const peerAddresses = args.slice(2);

if (isNaN(port)) {
    console.error("Invalid port number provided.");
    exit(1);
}

console.log(`Attempting to start Raft Node: ${nodeId} on port ${port}`);
console.log("Peers:", peerAddresses);

const node = new RaftNode(nodeId, port, peerAddresses);

process.on('SIGINT', () => {
    console.log(`\n[${nodeId}] SIGINT received, shutting down...`);
    node.stop();
    setTimeout(() => exit(0), 500); // Give a little time for cleanup
});
process.on('SIGTERM', () => {
    console.log(`\n[${nodeId}] SIGTERM received, shutting down...`);
    node.stop();
    setTimeout(() => exit(0), 500);
});