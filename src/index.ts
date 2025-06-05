import { RaftNode } from './classes/RaftNode.js';
import { exit } from 'process';
import {NodeState} from "./enums/NodeState.js";
import readline from 'readline';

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

// setTimeout(async () => {
//     const currentId = node.getId(); // Use the getter
//     if (node.getNodeState() === NodeState.Leader) {
//         console.log(`\n[${currentId}] This node is LEADER. Attempting to send a client command...`);
//         try {
//             const command = { action: "set", key: `messageFrom_${currentId}`, value: `Hello Raft at ${new Date().toLocaleTimeString()}` };
//             const response = await node.handleClientCommand(command);
//             console.log(`[${currentId}] Client command response:`, response);
//             console.log(`[${currentId}] State machine after command:`, node.getStateMachineState());
//         } catch (error) {
//             console.error(`[${currentId}] Error sending client command:`, error);
//         }
//     } else {
//         console.log(`\n[${currentId}] This node is ${NodeState[node.getNodeState()]}, not sending client command.`);
//     }
// }, 15000);
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
    prompt: '> '
});

function printResponse(res: any) {
    if (typeof res === 'object') console.log(JSON.stringify(res, null, 2));
    else console.log(res);
}

async function handleCliCommand(line: string) {
    const [cmd, ...args] = line.trim().split(/\s+/);
    try {
        switch (cmd) {
            case 'ping':
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                console.log('PONG');
                break;
            case 'get':
                if (args.length < 1) return console.log('Usage: get <key>');
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                console.log(node.getStateMachineState()[args[0]] ?? "");
                break;
            case 'set':
                if (args.length < 2) return console.log('Usage: set <key> <value>');
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                await node.handleClientCommand({ action: "set", key: args[0], value: args.slice(1).join(' ') });
                console.log('OK');
                break;
            case 'append':
                if (args.length < 2) return console.log('Usage: append <key> <value>');
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                await node.handleClientCommand({ action: "append", key: args[0], value: args.slice(1).join(' ') });
                console.log('OK');
                break;
            case 'del':
                if (args.length < 1) return console.log('Usage: del <key>');
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                const oldVal = node.getStateMachineState()[args[0]] ?? "";
                await node.handleClientCommand({ action: "del", key: args[0] });
                console.log(oldVal);
                break;
            case 'strln':
                if (args.length < 1) return console.log('Usage: strln <key>');
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                const val = node.getStateMachineState()[args[0]] ?? "";
                console.log(val.length);
                break;
            case 'request_log':
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                printResponse(node.getLog());
                break;
            case 'change_membership':
                if (node.getNodeState() !== NodeState.Leader) {
                    console.log(`NOT_LEADER. Leader unknown.`);
                    break;
                }
                // Usage: change_membership id1@host:port id2@host:port ...
                if (args.length < 1) {
                    console.log('Usage: change_membership id1@host:port ...');
                    break;
                }
                const newPeers = args.map(addrStr => {
                    const [peerId, netAddr] = addrStr.split('@');
                    const [peerHost, peerPortStr] = netAddr.split(':');
                    return { id: peerId, host: peerHost, port: parseInt(peerPortStr, 10) };
                });
                try {
                    await node.changeMembership(newPeers);
                    console.log('Membership change committed.');
                } catch (e: any) {
                    console.error('Error:', e.message);
                }
                break;
            case 'exit':
            case 'quit':
                rl.close();
                process.exit(0);
                break;
            default:
                console.log('Unknown command');
        }
    } catch (e: any) {
        console.error('Error:', e.message);
    }
}

rl.prompt();
rl.on('line', async (line) => {
    await handleCliCommand(line);
    rl.prompt();
});