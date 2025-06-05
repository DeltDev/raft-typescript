import net from 'net';
import { NodeState } from '../enums/NodeState.js';
import {
    AppendEntriesArgs,
    AppendEntriesReply,
    NetworkMessage,
    RequestVoteArgs,
    RequestVoteReply,
    RPCMessageType
} from '../interfaces/RPCTypes.js';
import { LogEntry, PeerInfo } from '../interfaces/LogEntry.js';
import { ClientCommandRequestPayload, ClientReply, ClientRequest, KvStoreCommand, ClientReadRequestPayload } from "../interfaces/ClientTypes.js";

function getRandomElectionTimeout(min: number, max: number): number {
    return Math.floor(Math.random() * (max - min + 1)) + min;
}

interface InternalRaftCommand {
    type: "NO_OP_LEADER_INIT";
    clientId?: string;
    requestId?: string;
}

const LENGTH_HEADER_SIZE: number = 4;
export class RaftNode {
    private id: string;
    private port: number;
    private host: string;
    private peers: PeerInfo[];

    private tcpServer: net.Server;
    private peerSockets: Map<string, net.Socket>;
    private clientSockets: Map<net.Socket, string>;
    private peerDataBuffers: Map<net.Socket, Buffer>;
    private peerMessageQueues: Map<string, NetworkMessage[]>;

    private currentTerm: number;
    private votedFor: string | null;
    private log: LogEntry[];

    private nodeState: NodeState;
    private commitIndex: number;
    private lastApplied: number;

    private nextIndex: Map<string, number>;
    private matchIndex: Map<string, number>;


    private electionTimeoutId: NodeJS.Timeout | null = null;
    private heartbeatIntervalId: NodeJS.Timeout | null = null;
    private votesReceivedThisTerm: Set<string>;


    private keyValueStore: Map<string, string>;

    private clientLastRequest: Map<string, { lastRequestId: string, response: ClientReply }>;
    private pendingClientCommands: Map<string, { resolve: (value: ClientReply) => void, reject: (reason?: any) => void, term: number, originalClientId: string }>;
    private lastKnownLeaderId: string | null;

    private MIN_ELECTION_TIMEOUT_MS: number = 1500;
    private MAX_ELECTION_TIMEOUT_MS: number = 3000;
    private HEARTBEAT_INTERVAL_MS: number = 500;
    private RECONNECT_INTERVAL_MS: number = 1000;


    private activeConfiguration: PeerInfo[]; 
    private committedConfiguration: PeerInfo[]; 
    private isJointConsensusActive: boolean = false;
    private oldConfigurationForJointConsensus: PeerInfo[] | null = null; 


    constructor(id: string, host:string, port: number, peerDetails: string[]) {
        this.id = id;
        this.host = host;
        this.port = port;

        const allNodesFromDetails = peerDetails.map(addrStr => {
            const [peerId, netAddr] = addrStr.split('@');
            if (!peerId || !netAddr) {
                throw new Error(`Invalid peer address format: ${addrStr}`);
            }
            const [peerHost, peerPortStr] = netAddr.split(':');
            const peerPort: number = parseInt(peerPortStr, 10);
            if (!peerHost || isNaN(peerPort)) {
                throw new Error(`Invalid peer host/port: ${netAddr}`);
            }
            return { id: peerId, host: peerHost, port: peerPort };
        });

        this.peers = allNodesFromDetails.filter(p => p.id !== this.id);

        const selfInfo: PeerInfo = { id: this.id, host: this.host, port: this.port };

        this.committedConfiguration = [...this.peers, selfInfo];

        this.activeConfiguration = [...this.committedConfiguration];


        this.currentTerm = 0;
        this.votedFor = null;
        this.log = [];

        this.nodeState = NodeState.Follower;
        this.commitIndex = 0;
        this.lastApplied = 0;
        this.keyValueStore = new Map();

        this.votesReceivedThisTerm = new Set();
        this.peerSockets = new Map();
        this.clientSockets = new Map();
        this.peerDataBuffers = new Map();
        this.nextIndex = new Map();
        this.matchIndex = new Map();
        this.peerMessageQueues = new Map();

        this.clientLastRequest = new Map();
        this.pendingClientCommands = new Map();
        this.lastKnownLeaderId = null;

        this.peers.forEach(peer=> {
            this.nextIndex.set(peer.id, 1);
            this.matchIndex.set(peer.id, 0);
            this.peerMessageQueues.set(peer.id, []);
        });

        this.tcpServer = net.createServer((socket) => this.handleIncomingConnection(socket));
        this.startServer();
        this.connectToPeers();

        console.log(`[${this.id}] [${this.nodeState}] Initialized. State: ${NodeState[this.nodeState]}, Term: ${this.currentTerm}. Listening on ${this.host}:${this.port}`);
        this.resetElectionTimer();
    }

    private startServer(): void {
        this.tcpServer.on('error', (err) => {
            console.error(`[${this.id}] [${this.nodeState}] TCP Server error:\n${err.stack}`);
        });
        this.tcpServer.listen(this.port, this.host, () => {
            console.log(`[${this.id}] [${this.nodeState}] TCP Server listening on ${this.host}:${this.port}`);
        });
    }
    
    public isLeader(){
        return this.nodeState == NodeState.Leader;
    }

    public async requestAddPeer(peerInfo: PeerInfo): Promise<boolean> {
        if (!this.isLeader()) {
            console.warn(`[${this.id}] Not leader, cannot process addPeer request.`);
            return false;
        }
        if (this.isJointConsensusActive) { 
            console.warn(`[${this.id}] Another configuration change is already in progress.`);
            return false;
        }
        if (this.committedConfiguration.find(p => p.id === peerInfo.id)) {
            console.warn(`[${this.id}] Peer ${peerInfo.id} already in configuration.`);
            return true; 
        }

        console.log(`[${this.id}] Leader received request to add peer: ${peerInfo.id}`);

        const newConfigIncludingNewPeer = [...this.committedConfiguration, peerInfo];
        this.oldConfigurationForJointConsensus = [...this.committedConfiguration]; 

        const jointConfigEntry: LogEntry = {
            term: this.currentTerm,
            command: null, 
            type: 'config_change',
            configuration: newConfigIncludingNewPeer 
        };
        this.isJointConsensusActive = true; 

        this.log.push(jointConfigEntry);
        this.persistState();
        console.log(`[${this.id}] Leader proposed C_old,new (target: ${newConfigIncludingNewPeer.map(p=>p.id).join(',')}). Log index: ${this.log.length}`);

        this.matchIndex.set(this.id, this.log.length);
        this.nextIndex.set(this.id, this.log.length + 1);


        if (!this.peers.find(p => p.id === peerInfo.id)) {
            this.peers.push(peerInfo); 
            this.nextIndex.set(peerInfo.id, this.log.length); 
            this.matchIndex.set(peerInfo.id, 0);
            this.establishConnection(peerInfo);
        }

        this.peers.forEach(peer => {
            this.sendAppendEntriesToPeer(peer.id);
        });

        return true;
    }

    public async requestRemovePeer(peerIdToRemove: string): Promise<boolean> {
        if (!this.isLeader()) {
            console.warn(`[${this.id}] Not leader, cannot process removePeer request.`);
            return false;
        }
        if (this.isJointConsensusActive) {
            console.warn(`[${this.id}] Another configuration change is already in progress.`);
            return false;
        }
        if (!this.committedConfiguration.find(p => p.id === peerIdToRemove)) {
            console.warn(`[${this.id}] Peer ${peerIdToRemove} not in configuration.`);
            return true; 
        }
        if (peerIdToRemove === this.id) {
            console.warn(`[${this.id}] Leader cannot remove itself directly using this method. It should step down after new leader is elected from C_new.`);
            return false;
        }

        console.log(`[${this.id}] Leader received request to remove peer: ${peerIdToRemove}`);

        const newConfigWithoutPeer = this.committedConfiguration.filter(p => p.id !== peerIdToRemove);
        this.oldConfigurationForJointConsensus = [...this.committedConfiguration];

        const jointConfigEntry: LogEntry = {
            term: this.currentTerm,
            command: null,
            type: 'config_change',
            configuration: newConfigWithoutPeer 
        };
        this.isJointConsensusActive = true;

        this.log.push(jointConfigEntry);
        this.persistState();
        console.log(`[${this.id}] Leader proposed C_old,new (target: ${newConfigWithoutPeer.map(p=>p.id).join(',')}). Log index: ${this.log.length}`);

        this.matchIndex.set(this.id, this.log.length);
        this.nextIndex.set(this.id, this.log.length + 1);

        this.peers.forEach(peer => {
            this.sendAppendEntriesToPeer(peer.id);
        });
        return true;
    }

    private connectToPeers(): void {
        this.peers.forEach(peer => this.establishConnection(peer));
    }

    private establishConnection(peer: PeerInfo): void {
        if (this.peerSockets.has(peer.id) && !this.peerSockets.get(peer.id)?.destroyed) {
            return;
        }
        console.log(`[${this.id}] [${this.nodeState}] Attempting to connect to peer ${peer.id} at ${peer.host}:${peer.port}`);
        const socket = new net.Socket();
        this.peerSockets.set(peer.id, socket);
        this.peerDataBuffers.set(socket, Buffer.alloc(0));

        socket.connect(peer.port, peer.host, () => {
            console.log(`[${this.id}] [${this.nodeState}] Connected to peer ${peer.id} (${peer.host}:${peer.port})`);
            this.processMessageQueueForPeer(peer.id);
            if (this.nodeState === NodeState.Leader) {
                this.sendAppendEntriesToPeer(peer.id);
            }
        });
        socket.on('data', (data) => this.handleData(socket, data, peer.id));
        socket.on('error', (err) => {
            if (err.message.includes('ECONNREFUSED')) {
                console.warn(`[${this.id}] [${this.nodeState}] Connection refused by peer ${peer.id} (${peer.host}:${peer.port}). Will retry.`);
            } else {
                console.error(`[${this.id}] [${this.nodeState}] Connection error with peer ${peer.id} (${peer.host}:${peer.port}): ${err.message}`);
            }
            this.handlePeerDisconnect(peer, socket);
        });
        socket.on('close', () => {
            console.log(`[${this.id}] [${this.nodeState}] Connection closed with peer ${peer.id} (${peer.host}:${peer.port})`);
            this.handlePeerDisconnect(peer, socket);
        });
        socket.on('end', () => {
            console.log(`[${this.id}] [${this.nodeState}] Peer ${peer.id} disconnected (END event).`);
            this.handlePeerDisconnect(peer, socket);
        });
    }

    private handlePeerDisconnect(peer: PeerInfo, socket: net.Socket) {
        if (this.peerSockets.get(peer.id) === socket) {
            this.peerSockets.delete(peer.id);
        }
        this.peerDataBuffers.delete(socket);
        if (!socket.destroyed) socket.destroy();
        if (this.tcpServer === null) return;

        console.log(`[${this.id}] [${this.nodeState}] Attempting to reconnect to ${peer.id} in ${this.RECONNECT_INTERVAL_MS / 1000}s`);
        setTimeout(() => {
            if (this.tcpServer === null) return;
            this.establishConnection(peer);
        }, this.RECONNECT_INTERVAL_MS);
    }

    private handleIncomingConnection(socket: net.Socket): void {
        const remoteAddress = `${socket.remoteAddress}:${socket.remotePort}`;
        console.log(`[${this.id}] [${this.nodeState}] Incoming connection from ${remoteAddress}`);
        this.peerDataBuffers.set(socket, Buffer.alloc(0));
        socket.on('data', (data) => this.handleData(socket, data, "unknown_incoming"));
        socket.on('error', (err) => {
            console.error(`[${this.id}] [${this.nodeState}] Error on incoming connection from ${remoteAddress}: ${err.message}`);
            this.peerDataBuffers.delete(socket);
            const clientId = this.clientSockets.get(socket); if (clientId) this.clientSockets.delete(socket);
            if (!socket.destroyed) socket.destroy();
        });
        socket.on('close', () => {
            console.log(`[${this.id}] [${this.nodeState}] Incoming connection closed from ${remoteAddress}`);
            this.peerDataBuffers.delete(socket);
            const clientId = this.clientSockets.get(socket); if (clientId) this.clientSockets.delete(socket);
        });
        socket.on('end', () => {
            console.log(`[${this.id}] [${this.nodeState}] Incoming connection ended from ${remoteAddress}`);
            this.peerDataBuffers.delete(socket);
            const clientId = this.clientSockets.get(socket); if (clientId) this.clientSockets.delete(socket);
        });
    }

    private handleData(socket: net.Socket, data: Buffer, peerIdHint: string): void {
        let buffer = this.peerDataBuffers.get(socket) || Buffer.alloc(0);
        buffer = Buffer.concat([buffer, data]);

        while (buffer.length >= LENGTH_HEADER_SIZE) {
            const messageLength = buffer.readUInt32BE(0);
            if (buffer.length >= LENGTH_HEADER_SIZE + messageLength) {
                const messageJson = buffer.subarray(LENGTH_HEADER_SIZE, LENGTH_HEADER_SIZE + messageLength).toString('utf-8');
                buffer = buffer.subarray(LENGTH_HEADER_SIZE + messageLength);
                this.peerDataBuffers.set(socket, buffer);

                try {
                    const message: NetworkMessage = JSON.parse(messageJson);
                    if (message.type === 'clientRequest') {
                        // console.log(`[${this.id}] [${this.nodeState}]DEBUG: Associating socket from ${peerIdHint} (remote: ${socket.remoteAddress}:${socket.remotePort}) with clientId ${message.senderId} for clientRequest.`);
                        this.clientSockets.set(socket, message.senderId);
                    }
                    this.dispatchRpc(message, socket);
                } catch (error) {
                    console.error(`[${this.id}] [${this.nodeState}] Failed to parse JSON message from ${peerIdHint}: ${messageJson}`, error);
                    // socket.destroy();
                }
            } else {
                this.peerDataBuffers.set(socket, buffer);
                break;
            }
        }
    }

    private processMessageQueueForPeer(peerId: string): void {
        const queue = this.peerMessageQueues.get(peerId);
        const socket = this.peerSockets.get(peerId);
        if (queue && queue.length > 0 && socket && !socket.destroyed && socket.writable) {
            console.log(`[${this.id}] [${this.nodeState}] Processing ${queue.length} queued messages for ${peerId}`);
            while(queue.length > 0) {
                const message = queue.shift();
                if (message) {
                    const messageJson = JSON.stringify(message);
                    const messageBuffer = Buffer.from(messageJson, 'utf-8');
                    const lengthBuffer = Buffer.alloc(LENGTH_HEADER_SIZE);
                    lengthBuffer.writeUInt32BE(messageBuffer.length, 0);
                    const finalBuffer = Buffer.concat([lengthBuffer, messageBuffer]);
                    socket.write(finalBuffer, (err) => {
                        if (err) {
                            console.error(`[${this.id}] [${this.nodeState}] Error sending queued TCP message to ${peerId}: ${err.message}`);
                            queue.unshift(message);
                        }
                    });
                }
            }
        }
    }

    private sendMessageToPeer(peerId: string, message: NetworkMessage): void {
        const socket = this.peerSockets.get(peerId);
        if (socket && !socket.destroyed && socket.writable) {
            const messageJson = JSON.stringify(message);
            const messageBuffer = Buffer.from(messageJson, 'utf-8');
            const lengthBuffer = Buffer.alloc(LENGTH_HEADER_SIZE);
            lengthBuffer.writeUInt32BE(messageBuffer.length, 0);
            const finalBuffer = Buffer.concat([lengthBuffer, messageBuffer]);
            socket.write(finalBuffer, (err) => {
                if (err) console.error(`[${this.id}] [${this.nodeState}] Error sending TCP message to ${peerId}: ${err.message}`);
                // else console.log(`[${this.id}] [${this.nodeState}] Sent ${message.type} to ${peerId}`);
            });
        } else {
            console.warn(`[${this.id}] [${this.nodeState}] No active/writable connection to send message to peer ${peerId}. Type: ${message.type}. Queuing message.`);
            const queue = this.peerMessageQueues.get(peerId) || [];
            queue.push(message);
            this.peerMessageQueues.set(peerId, queue);
            const peerInfo = this.peers.find(p => p.id === peerId);
            if (peerInfo && (!this.peerSockets.has(peerId) || this.peerSockets.get(peerId)?.destroyed)) {
                this.establishConnection(peerInfo);
            }
        }
    }

    private sendReplyToClient(clientId: string, reply: ClientReply): void {
        let clientSocket: net.Socket | undefined;
        // console.log(`[${this.id}] [${this.nodeState}]DEBUG: Attempting to find socket for clientId: ${clientId}. Known client sockets (clientId -> socket details):`);
        // this.clientSockets.forEach((cId, sock) => {
        //     console.log(`   Known client: ${cId}, Socket remote: ${sock.remoteAddress}:${sock.remotePort}, writable: ${sock.writable}, destroyed: ${sock.destroyed}`);
        // });

        for (const [socket, cId] of this.clientSockets.entries()) {
            if (cId === clientId) {
                clientSocket = socket;
                // console.log(`[${this.id}] [${this.nodeState}] DEBUG: Found socket for clientId ${clientId}. Socket writable: ${clientSocket?.writable}, destroyed: ${clientSocket?.destroyed}`);
                break;
            }
        }

        if (clientSocket && !clientSocket.destroyed && clientSocket.writable) {
            const networkMessage: NetworkMessage = {
                type: 'clientReply',
                senderId: this.id,
                targetClientId: clientId,
                payload: reply,
            };
            const messageJson = JSON.stringify(networkMessage);
            const messageBuffer = Buffer.from(messageJson, 'utf-8');
            const lengthBuffer = Buffer.alloc(LENGTH_HEADER_SIZE);
            lengthBuffer.writeUInt32BE(messageBuffer.length, 0);
            const finalBuffer = Buffer.concat([lengthBuffer, messageBuffer]);

            // console.log(`[${this.id}] [${this.nodeState}] DEBUG: Attempting to write clientReply to ${clientId} (ReqID: ${reply.originalRequestId}) via socket ${clientSocket.remoteAddress}:${clientSocket.remotePort}`);
            clientSocket.write(finalBuffer, (err) => {
                if (err) {
                    console.error(`[${this.id}] [${this.nodeState}] Error during clientSocket.write for ${clientId} (ReqID: ${reply.originalRequestId}): ${err.message}`);
                } else {
                    console.log(`[${this.id}] [${this.nodeState}] Successfully WROTE clientReply to ${clientId} (ReqID: ${reply.originalRequestId})`);
                }
            });
        } else {
            console.warn(`[${this.id}] [${this.nodeState}] No active/writable connection found in sendReplyToClient for clientId ${clientId} (ReqID: ${reply.originalRequestId}). Client might have disconnected.`);
        }
    }

    private dispatchRpc(message: NetworkMessage, receivedOnSocket: net.Socket): void {
        const { type, payload, senderId } = message;

        if (type !== 'clientRequest' && type !== 'clientReply') {
            const rpcPayload = payload as RequestVoteArgs | AppendEntriesArgs;
            if (rpcPayload.term > this.currentTerm) {
                console.log(`[${this.id}] [${this.nodeState}] Raft RPC term (${rpcPayload.term}) from ${senderId} > current term (${this.currentTerm}). Updating term & becoming Follower.`);
                this.becomeFollower(rpcPayload.term, true);
                if (type === 'appendEntries') {
                    this.lastKnownLeaderId = (payload as AppendEntriesArgs).leaderId;
                }
            }
        }

        switch (type) {
            case 'requestVote':
                this.sendMessageToPeer(senderId, {type: 'requestVoteReply', senderId: this.id, payload: this.handleRequestVote(payload as RequestVoteArgs) });
                break;
            case 'requestVoteReply':
                this.processRequestVoteReply(payload as RequestVoteReply, senderId);
                break;
            case 'appendEntries':
                if ((payload as AppendEntriesArgs).term >= this.currentTerm) {
                    this.lastKnownLeaderId = (payload as AppendEntriesArgs).leaderId;
                }
                this.sendMessageToPeer(senderId, {type: 'appendEntriesReply', senderId: this.id, payload: this.handleAppendEntries(payload as AppendEntriesArgs)});
                break;
            case 'appendEntriesReply':
                this.processAppendEntriesReply(payload as AppendEntriesReply, senderId);
                break;
            case 'clientRequest':
                const clientRequestPayload = payload as ClientRequest;
                if (clientRequestPayload.type === 'command') {
                    this.handleClientCommand(clientRequestPayload.payload as ClientCommandRequestPayload);
                } else if (clientRequestPayload.type === 'read') {
                    const readQueryPayload = clientRequestPayload.payload as ClientReadRequestPayload;
                    if (this.nodeState !== NodeState.Leader) {
                        const readErrorReply: ClientReply = {
                            originalRequestId: readQueryPayload.requestId, success: false,
                            error: `Node ${this.id} is not leader. Try ${this.getLeaderHint() || 'unknown'}.`,
                            leaderHint: this.getLeaderHint(), processedBy: this.id,
                        };
                        this.sendReplyToClient(senderId, readErrorReply);
                    } else {

                        console.log(`[${this.id}] [${this.nodeState}] Leader received client read request from ${senderId} (ReqID: ${readQueryPayload.requestId}). Processing as command.`);
                        this.handleClientCommand({
                            clientId: readQueryPayload.clientId,
                            requestId: readQueryPayload.requestId,
                            command: readQueryPayload.query
                        });
                    }
                }
                break;
            default:
                console.warn(`[${this.id}] [${this.nodeState}] Received unknown RPC type: ${(message as any).type}`);
        }
    }

    private getLeaderHint(): string | undefined {
        if (this.nodeState === NodeState.Leader) return this.id;
        return this.lastKnownLeaderId || undefined;
    }

    private persistState(): void {
        console.log(`[${this.id}] [${this.nodeState}] Simulating persistence: term=${this.currentTerm}, votedFor=${this.votedFor}, logLength=${this.log.length}`);
    }

    private becomeFollower(newTerm: number, persist: boolean): void {
        const oldState = this.nodeState;
        const termChanged = newTerm > this.currentTerm;
        if (this.nodeState === NodeState.Leader && (termChanged || oldState !== NodeState.Follower)) {
            this.rejectPendingClientCommands("Lost leadership or new term.");
        }
        this.nodeState = NodeState.Follower;
        if (termChanged) {
            this.currentTerm = newTerm; this.votedFor = null; this.lastKnownLeaderId = null;
        }
        this.votesReceivedThisTerm.clear();
        if (persist && termChanged) this.persistState();
        this.clearHeartbeatTimer(); this.resetElectionTimer();
        if (oldState !== NodeState.Follower || termChanged) {
            console.log(`[${this.id}] [${this.nodeState}] Became Follower. Term: ${this.currentTerm}. Was ${NodeState[oldState]}`);
        }
    }

    private becomeCandidate(): void {
        this.clearElectionTimer();
        this.nodeState = NodeState.Candidate;
        this.currentTerm++;
        this.votedFor = this.id;
        this.votesReceivedThisTerm.clear();
        this.votesReceivedThisTerm.add(this.id);
        this.lastKnownLeaderId = null;
        this.persistState();
        console.log(`[${this.id}] [${this.nodeState}] Became Candidate, starting election for term ${this.currentTerm}.`);
        this.resetElectionTimer();
        const lastLogIdx = this.getLastLogIndex();
        const lastLogTermVal = this.getLogEntryTerm(lastLogIdx);
        const requestVoteArgs: RequestVoteArgs = {
            term: this.currentTerm, candidateId: this.id,
            lastLogIndex: lastLogIdx, lastLogTerm: lastLogTermVal,
        };
        const message: NetworkMessage = { type: 'requestVote', senderId: this.id, payload: requestVoteArgs };
        this.peers.forEach(peer => {
            this.sendMessageToPeer(peer.id, message);
        });
        this.checkForElectionWin();
    }

    private becomeLeader(): void {
        if (this.nodeState !== NodeState.Candidate) {
            console.warn(`[${this.id}] [${this.nodeState}] Tried to become leader from state ${NodeState[this.nodeState]}. Aborting.`);
            return;
        }
        this.clearElectionTimer();
        this.nodeState = NodeState.Leader;
        this.lastKnownLeaderId = this.id;
        console.log(`[${this.id}] ****** Became LEADER for term ${this.currentTerm}! ******`);
        this.peers.forEach(peer => {
            this.nextIndex.set(peer.id, this.getLastLogIndex() + 1);
            this.matchIndex.set(peer.id, 0);
        });

        const noOpInternalCommand: InternalRaftCommand = {
            type: "NO_OP_LEADER_INIT",
            clientId: `_internal_leader_${this.id}`,
            requestId: `no_op_term_${this.currentTerm}_${Date.now()}`
        };
        const noOpLogCommand: ClientCommandRequestPayload = {
            clientId: noOpInternalCommand.clientId!,
            requestId: noOpInternalCommand.requestId!,
            command: { operation: 'ping', type: 'NO_OP_LEADER_INIT'} as any
        };
        const noOpEntry: LogEntry = { term: this.currentTerm, command: noOpLogCommand };

        this.log.push(noOpEntry);
        this.persistState();
        const noOpIndex = this.getLastLogIndex();
        this.matchIndex.set(this.id, noOpIndex);
        console.log(`[${this.id}] [${this.nodeState}] Leader appended NO_OP_LEADER_INIT (as ping command) entry at index ${noOpIndex} for term ${this.currentTerm}.`);

        new Promise<ClientReply>((resolve, reject) => {
            this.pendingClientCommands.set(noOpLogCommand.requestId, { resolve, reject, term: this.currentTerm, originalClientId: noOpLogCommand.clientId });
        });


        this.sendHeartbeats();
        this.startHeartbeatTimer();
    }

    private resetElectionTimer(): void {
        this.clearElectionTimer();
        const timeout:number = getRandomElectionTimeout(this.MIN_ELECTION_TIMEOUT_MS, this.MAX_ELECTION_TIMEOUT_MS);
        this.electionTimeoutId = setTimeout(() => {
            if (this.nodeState === NodeState.Follower || this.nodeState === NodeState.Candidate) {
                console.log(`[${this.id}] [${this.nodeState}] Election timeout reached (${timeout}ms). Current state: ${NodeState[this.nodeState]}. Starting new election.`);
                this.becomeCandidate();
            }
        }, timeout);
    }
    private clearElectionTimer(): void { if (this.electionTimeoutId) clearTimeout(this.electionTimeoutId); this.electionTimeoutId = null; }

    private startHeartbeatTimer(): void {
        this.clearHeartbeatTimer();
        this.heartbeatIntervalId = setInterval(() => {
            if (this.nodeState === NodeState.Leader) this.sendHeartbeats();
            else this.clearHeartbeatTimer();
        }, this.HEARTBEAT_INTERVAL_MS);
    }
    private clearHeartbeatTimer(): void { if (this.heartbeatIntervalId) clearInterval(this.heartbeatIntervalId); this.heartbeatIntervalId = null; }

    public handleRequestVote(args: RequestVoteArgs): RequestVoteReply {
        if (args.term < this.currentTerm) {
            return { term: this.currentTerm, voteGranted: false };
        }
        let grantVote:boolean = false;
        const candidateLogIsUpToDate = this.isCandidateLogUpToDate(args.lastLogIndex, args.lastLogTerm);
        if ((this.votedFor === null || this.votedFor === args.candidateId) && candidateLogIsUpToDate) {
            this.votedFor = args.candidateId;
            this.persistState();
            grantVote = true;
            this.resetElectionTimer();
            console.log(`[${this.id}] [${this.nodeState}] Granted vote to ${args.candidateId} for term ${this.currentTerm}.`);
        } else {
            console.log(`[${this.id}] [${this.nodeState}] Denied vote to ${args.candidateId} (term ${args.term}). My term: ${this.currentTerm}, VotedFor: ${this.votedFor}, Candidate Log Up-to-date: ${candidateLogIsUpToDate}`);
        }
        return { term: this.currentTerm, voteGranted: grantVote };
    }

    public handleAppendEntries(args: AppendEntriesArgs): AppendEntriesReply {
        if (args.term < this.currentTerm) {
            console.log(`[${this.id}] [${this.nodeState}] AE Rejected: term ${args.term} < currentTerm ${this.currentTerm} from ${args.leaderId}`);
            return { term: this.currentTerm, success: false };
        }
        this.lastKnownLeaderId = args.leaderId;
        if (this.nodeState === NodeState.Candidate && args.term === this.currentTerm) {
            console.log(`[${this.id}] [${this.nodeState}] Candidate received AE from valid leader ${args.leaderId} in term ${this.currentTerm}. Converting to Follower.`);
            this.becomeFollower(args.term, true);
        }
        if (this.nodeState === NodeState.Follower && args.term >= this.currentTerm) {
            this.resetElectionTimer();
        }

        if (args.prevLogIndex > 0) {
            const localPrevEntry = this.getLogEntry(args.prevLogIndex);
            if (!localPrevEntry || localPrevEntry.term !== args.prevLogTerm) {
                console.log(`[${this.id}] [${this.nodeState}] AE Rejected: Log inconsistency. prevLogIndex: ${args.prevLogIndex}, prevLogTerm: ${args.prevLogTerm}. My log at [${args.prevLogIndex}]: ${JSON.stringify(localPrevEntry)}. From ${args.leaderId}`);
                let conflictT = -1; let conflictIdx = args.prevLogIndex;
                if (localPrevEntry) {
                    conflictT = localPrevEntry.term;
                    for (let i = args.prevLogIndex -1; i >=0; i--) {
                        if (this.log[i].term !== conflictT) { conflictIdx = i + 2; break; }
                        if (i === 0) conflictIdx = 1;
                    }
                } else { conflictIdx = this.getLastLogIndex() + 1; }
                return { term: this.currentTerm, success: false, conflictTerm: conflictT !== -1 ? conflictT : undefined, conflictIndex: conflictIdx };
            }
        }

        let newEntriesAppended = false;
        for (let i = 0; i < args.entries.length; i++) {
            const newEntry = args.entries[i];
            const logIndexToConsider = args.prevLogIndex + 1 + i;
            if (logIndexToConsider <= this.log.length) {
                if (this.log[logIndexToConsider - 1].term !== newEntry.term) {
                    console.log(`[${this.id}] [${this.nodeState}] Log conflict at index ${logIndexToConsider}. Existing term: ${this.log[logIndexToConsider - 1].term}, New term: ${newEntry.term}. Truncating log.`);
                    this.log.splice(logIndexToConsider - 1);
                    this.log.push(newEntry);
                    newEntriesAppended = true;
                }
            } else {
                this.log.push(newEntry);
                newEntriesAppended = true;
            }
        }
        if (newEntriesAppended) {
            this.persistState();
            console.log(`[${this.id}] [${this.nodeState}] Log updated based on entries from ${args.leaderId}. New log length: ${this.log.length}`);
        }

        if (args.leaderCommit > this.commitIndex) {
            const indexOfLastNewEntryInRPC = args.prevLogIndex + args.entries.length;
            this.commitIndex = Math.min(args.leaderCommit, indexOfLastNewEntryInRPC);
            // console.log(`[${this.id}] [${this.nodeState}] Follower updated commitIndex to ${this.commitIndex} based on leaderCommit ${args.leaderCommit}`);
            this.applyCommittedEntries();
        }
        return { term: this.currentTerm, success: true };
    }

    public processAppendEntriesReply(reply: AppendEntriesReply, followerId: string): void {
        if (this.nodeState !== NodeState.Leader) return;
        if (reply.term < this.currentTerm) {
            console.log(`[${this.id}] [${this.nodeState}] Ignoring stale AppendEntriesReply from ${followerId} for term ${reply.term}`);
            return;
        }
        if (reply.term > this.currentTerm) {
            this.becomeFollower(reply.term, true);
            return;
        }

        if (reply.term === this.currentTerm) {
            const prevNextIndexForFollower = this.nextIndex.get(followerId);
            if (reply.success) {
                const newMatchIndex = this.getLastLogIndex();
                this.matchIndex.set(followerId, newMatchIndex);
                this.nextIndex.set(followerId, newMatchIndex + 1);
                // console.log(`[${this.id}] [${this.nodeState}] AppendEntries successful for follower ${followerId}. Updated matchIndex: ${newMatchIndex}, nextIndex: ${newMatchIndex + 1}`);
                this.checkIfLogEntriesCanBeCommitted();
            } else {
                let newNextIdx;
                if (reply.conflictTerm !== undefined && reply.conflictIndex !== undefined) {
                    console.log(`[${this.id}] [${this.nodeState}] AE failed for ${followerId} due to conflict. Follower conflictTerm: ${reply.conflictTerm}, conflictIndex: ${reply.conflictIndex}`);
                    let leaderIndexForConflictTerm = -1;
                    if (reply.conflictTerm !== -1) {
                        for (let i = this.log.length - 1; i >= 0; i--) {
                            if (this.log[i].term === reply.conflictTerm) {
                                leaderIndexForConflictTerm = i + 1; break;
                            }
                        }
                    }
                    if (leaderIndexForConflictTerm > 0) {
                        newNextIdx = leaderIndexForConflictTerm + 1;
                    } else {
                        newNextIdx = reply.conflictIndex;
                    }
                } else {
                    newNextIdx = (this.nextIndex.get(followerId) || 1) - 1;
                }
                newNextIdx = Math.max(1, newNextIdx);
                this.nextIndex.set(followerId, newNextIdx);
                console.warn(`[${this.id}] [${this.nodeState}] AppendEntries failed for follower ${followerId}. New nextIndex for ${followerId}: ${newNextIdx}. Retrying.`);
                this.sendAppendEntriesToPeer(followerId);
            }
        }
    }


    private checkIfLogEntriesCanBeCommitted(): void {
        if (this.nodeState !== NodeState.Leader) return;
        for (let N:number = this.getLastLogIndex(); N > this.commitIndex; N--) {
            const entryN = this.getLogEntry(N);
            if (entryN && entryN.term === this.currentTerm) {
                let replicationCount: number = 1;
                this.peers.forEach(peer => {
                    if ((this.matchIndex.get(peer.id) || 0) >= N) {
                        replicationCount++;
                    }
                });
                const numServers: number = this.peers.length + 1;
                const majority: number = Math.floor(numServers / 2) + 1;
                if (replicationCount >= majority) {
                    this.commitIndex = N;
                    console.log(`[${this.id}] [${this.nodeState}] Leader committed new entries up to index ${this.commitIndex} for term ${this.currentTerm}.`);
                    this.applyCommittedEntries();
                    break;
                }
            }
        }
    }

    private updatePeersFromConfig(newConfig: PeerInfo[]): void {
        this.peers = newConfig.filter(p => p.id !== this.id);
        this.peers.forEach(peer => this.establishConnection(peer));
        for (const peerId of Array.from(this.peerSockets.keys())) {
            if (!this.peers.find(p => p.id === peerId)) {
                const socket = this.peerSockets.get(peerId);
                if (socket) socket.destroy();
                this.peerSockets.delete(peerId);
            }
        }
    }

    private isConfigChangeCommitted(): boolean {
        const configChangeIndex = this.getLastLogIndex();
        const configChangeEntry = this.getLogEntry(configChangeIndex);

        if (!configChangeEntry || !configChangeEntry.configuration || !this.oldConfigurationForJointConsensus) {
            return false;
        }

        const countReplicated = (config: PeerInfo[]): number => {
            let count = 0;
            for (const peer of config) {
                const matchIdx = (peer.id === this.id) ? configChangeIndex : (this.matchIndex.get(peer.id) || 0);
                if (matchIdx >= configChangeIndex) count++;
            }
            return count;
        };

        const majority = (config: PeerInfo[]) => Math.floor(config.length / 2) + 1;

        const oldConfig = this.oldConfigurationForJointConsensus;
        const newConfig = configChangeEntry.configuration;

        const oldMajority = majority(oldConfig);
        const newMajority = majority(newConfig);

        const oldCount = countReplicated(oldConfig);
        const newCount = countReplicated(newConfig);

        return oldCount >= oldMajority && newCount >= newMajority;
    }

    private applyCommittedEntries(): void {
        while (this.lastApplied < this.commitIndex) {
            this.lastApplied++;
            const entryToApply = this.getLogEntry(this.lastApplied);
            if (entryToApply && entryToApply.type === 'config_change' && entryToApply.configuration) {
                if (this.isJointConsensusActive) {
                    this.activeConfiguration = entryToApply.configuration;
                    if (this.isConfigChangeCommitted()) {
                        this.committedConfiguration = [...entryToApply.configuration];
                        this.activeConfiguration = [...entryToApply.configuration];
                        this.isJointConsensusActive = false;
                        this.oldConfigurationForJointConsensus = null;
                        this.updatePeersFromConfig(this.committedConfiguration);
                    }
                }
            }
            if (entryToApply) {
                const commandInLog = entryToApply.command;
                let commandResultData: any = "OPERATION_NO_RESULT";
                let clientCommandPayload: ClientCommandRequestPayload | undefined = undefined;
                if (commandInLog &&
                    (commandInLog as ClientCommandRequestPayload).command &&
                    ((commandInLog as ClientCommandRequestPayload).command as any).type === "NO_OP_LEADER_INIT") {

                    console.log(`[${this.id}] [${this.nodeState}] Applied log[${this.lastApplied}] (Leader NO_OP_LEADER_INIT).`);
                    commandResultData = "NO_OP_APPLIED";
                    clientCommandPayload = commandInLog as ClientCommandRequestPayload;

                } else if (commandInLog && (commandInLog as ClientCommandRequestPayload).command && (commandInLog as ClientCommandRequestPayload).clientId) {
                    clientCommandPayload = commandInLog as ClientCommandRequestPayload;
                    const kvCommand = clientCommandPayload.command as KvStoreCommand;
                    switch (kvCommand.operation) {
                        case 'set':
                            if (kvCommand.key !== undefined && kvCommand.value !== undefined) {
                                this.keyValueStore.set(kvCommand.key, kvCommand.value);
                                commandResultData = "OK";
                            } else {
                                commandResultData = "ERROR: Missing key or value for set operation.";
                                console.error(`[${this.id}] [${this.nodeState}] Invalid 'set' command at log[${this.lastApplied}]: Missing key or value.`);
                            }
                            break;
                        case 'get':
                            if (kvCommand.key !== undefined) {
                                commandResultData = this.keyValueStore.get(kvCommand.key) || "";
                            } else {
                                commandResultData = "ERROR: Missing key for get operation.";
                                console.error(`[${this.id}] [${this.nodeState}] Invalid 'get' command at log[${this.lastApplied}]: Missing key.`);
                            }
                            break;
                        case 'del':
                            if (kvCommand.key !== undefined) {
                                const valueBeforeDelete = this.keyValueStore.get(kvCommand.key!) || "";
                                this.keyValueStore.delete(kvCommand.key!);
                                commandResultData = valueBeforeDelete;
                            } else {
                                commandResultData = "ERROR: Missing key for del operation.";
                                console.error(`[${this.id}] [${this.nodeState}] Invalid 'del' command at log[${this.lastApplied}]: Missing key.`);
                            }
                            break;
                        case 'strln':
                            if (kvCommand.key !== undefined) {
                                const strValue = this.keyValueStore.get(kvCommand.key!) || "";
                                commandResultData = strValue.length;
                            } else {
                                commandResultData = "ERROR: Missing key for strln operation.";
                                console.error(`[${this.id}] [${this.nodeState}]Invalid 'strln' command at log[${this.lastApplied}]: Missing key.`);
                            }
                            break;
                        case 'append':
                            if (kvCommand.key !== undefined && kvCommand.value !== undefined) {
                                const existingVal = this.keyValueStore.get(kvCommand.key!) || "";
                                this.keyValueStore.set(kvCommand.key!, existingVal + kvCommand.value);
                                commandResultData = "OK";
                            } else {
                                commandResultData = "ERROR: Missing key or value for append operation.";
                                console.error(`[${this.id}] [${this.nodeState}]Invalid 'append' command at log[${this.lastApplied}]: Missing key or value.`);
                            }
                            break;
                        case 'addnode':
                            if (kvCommand.value) {
                                const [peerId, addr] = kvCommand.value.split('@');
                                if (peerId && addr) {
                                    const [host, portStr] = addr.split(':');
                                    const port = parseInt(portStr, 10);
                                    if (host && !isNaN(port)) {
                                        const newPeer: PeerInfo = { id: peerId, host, port };
                                        this.requestAddPeer(newPeer)
                                            .then(success => {
                                                commandResultData = success ? "OK" : "ERROR: Failed to add node.";
                                            })
                                            .catch(err => {
                                                commandResultData = "ERROR: " + err.message;
                                            });
                                    } else {
                                        commandResultData = "ERROR: Invalid host or port for addNode.";
                                    }
                                } else {
                                    commandResultData = "ERROR: Invalid value format for addNode. Use nodeId@host:port";
                                }
                            } else {
                                commandResultData = "ERROR: Missing value for addNode.";
                            }
                            break;
                        case 'removenode':
                            if (kvCommand.key) {
                                this.requestRemovePeer(kvCommand.key)
                                    .then(success => {
                                        commandResultData = success ? "OK" : "ERROR: Failed to remove node.";
                                    })
                                    .catch(err => {
                                        commandResultData = "ERROR: " + err.message;
                                    });
                            } else {
                                commandResultData = "ERROR: Missing key (nodeId) for removeNode.";
                            }
                            break;
                        case 'ping':
                            commandResultData = "PONG";
                            break;
                        default:
                            console.warn(`[${this.id}] [${this.nodeState}] Unknown KvStoreCommand operation type at log[${this.lastApplied}]: ${(kvCommand as any).operation}`);
                            commandResultData = "ERROR: Unknown operation";
                    }
                    if ((kvCommand as any).type !== "NO_OP_LEADER_INIT") {
                        console.log(`[${this.id}] [${this.nodeState}] Applied log[${this.lastApplied}] (${kvCommand.operation}) to state machine. Key: ${kvCommand.key || 'N/A'}, Result: ${commandResultData}, KV Store size: ${this.keyValueStore.size}`);
                    }

                } else {
                    console.error(`[${this.id}] [${this.nodeState}] Unrecognized command structure in log at index ${this.lastApplied}:`, commandInLog);
                }
                if (clientCommandPayload && clientCommandPayload.clientId && clientCommandPayload.requestId) {
                    const replyToCache: ClientReply = {
                        originalRequestId: clientCommandPayload.requestId,
                        success: !commandResultData.toString().startsWith("ERROR"),
                        data: commandResultData,
                        processedBy: this.id
                    };
                    if (!clientCommandPayload.clientId.startsWith("_internal_leader_")) {
                        this.clientLastRequest.set(clientCommandPayload.clientId, {
                            lastRequestId: clientCommandPayload.requestId, response: replyToCache
                        });
                    }

                    const pending = this.pendingClientCommands.get(clientCommandPayload.requestId);
                    if (pending && pending.term === entryToApply.term) {
                        console.log(`[${this.id}] [${this.nodeState}] Resolving pending command for ReqID ${clientCommandPayload.requestId} (Client: ${clientCommandPayload.clientId}) with data: ${JSON.stringify(replyToCache.data)}`);
                        pending.resolve(replyToCache);
                        this.pendingClientCommands.delete(clientCommandPayload.requestId);
                    }
                }
            } else {
                console.error(`[${this.id}] [${this.nodeState}] Error: Trying to apply non-existent log entry at index ${this.lastApplied}`);
                break;
            }
        }
    }

    public handleClientCommand(payload: ClientCommandRequestPayload): Promise<ClientReply> {
        if (this.nodeState !== NodeState.Leader) {
            const leaderId = this.getLeaderHint();
            console.warn(`[${this.id}] [${this.nodeState}] Non-leader received client command from ${payload.clientId} (ReqID: ${payload.requestId}). Replying with redirect hint to ${leaderId || 'unknown'}.`);
            const reply: ClientReply = {
                originalRequestId: payload.requestId,
                success: false,
                error: `Node ${this.id} is not leader. Current state: ${NodeState[this.nodeState]}. Try ${leaderId || 'another node'}.`,
                leaderHint: leaderId,
                processedBy: this.id,
            };
            this.sendReplyToClient(payload.clientId, reply);
            return Promise.resolve(reply);
        }

        const lastReqInfo = this.clientLastRequest.get(payload.clientId);
        if (lastReqInfo && lastReqInfo.lastRequestId === payload.requestId) {
            console.log(`[${this.id}] [${this.nodeState}] Client command from ${payload.clientId} (ReqID: ${payload.requestId}) already processed. Sending cached response.`);
            this.sendReplyToClient(payload.clientId, lastReqInfo.response);
            return Promise.resolve(lastReqInfo.response);
        }

        const newEntry: LogEntry = {
            term: this.currentTerm,
            command: payload
        };
        this.log.push(newEntry);
        this.persistState();
        const newEntryIndex = this.getLastLogIndex();
        console.log(`[${this.id}] [${this.nodeState}] Leader received command from ${payload.clientId} (ReqID: ${payload.requestId}), appended to log at index ${newEntryIndex}: ${JSON.stringify(payload.command)}`);
        this.matchIndex.set(this.id, newEntryIndex);
        const promise = new Promise<ClientReply>((resolve, reject) => {
            this.pendingClientCommands.set(payload.requestId, {
                resolve,
                reject,
                term: this.currentTerm,
                originalClientId: payload.clientId
            });
        });

        const commandTimeoutDuration = 7000;
        const timeoutId = setTimeout(() => {
            if (this.pendingClientCommands.has(payload.requestId)) {
                const pending = this.pendingClientCommands.get(payload.requestId)!;
                const timeoutReply: ClientReply = {
                    originalRequestId: payload.requestId,
                    success: false,
                    error: `Timeout waiting for command (ReqID: ${payload.requestId}) commitment after ${commandTimeoutDuration}ms.`,
                    leaderHint: this.getLeaderHint(),
                    processedBy: this.id,
                };
                pending.reject(timeoutReply);
                console.warn(`[${this.id}] [${this.nodeState}] Timed out client command from ${payload.clientId} (ReqID: ${payload.requestId})`);
            }
        }, commandTimeoutDuration);
        promise.then(
            (resolvedReply) => {
                clearTimeout(timeoutId);
                console.log(`[${this.id}] [${this.nodeState}] Promise for ReqID ${payload.requestId} RESOLVED. Preparing to send reply to ${payload.clientId}. Reply Data:`, JSON.stringify(resolvedReply.data).substring(0,100));
                this.sendReplyToClient(payload.clientId, resolvedReply);
            }
        ).catch(
            (rejectionErrorOrReply: ClientReply | Error) => {
                clearTimeout(timeoutId);
                console.log(`[${this.id}] [${this.nodeState}] Promise for ReqID ${payload.requestId} REJECTED. Client: ${payload.clientId}. Error/Reply:`, rejectionErrorOrReply);
                if (this.pendingClientCommands.has(payload.requestId)) {
                    this.pendingClientCommands.delete(payload.requestId);
                }

                if ((rejectionErrorOrReply as ClientReply).originalRequestId) {
                    this.sendReplyToClient(payload.clientId, rejectionErrorOrReply as ClientReply);
                } else {
                    const errorReply: ClientReply = {
                        originalRequestId: payload.requestId,
                        success: false,
                        error: (rejectionErrorOrReply as Error).message || "Command processing failed or was rejected by leader.",
                        leaderHint: this.getLeaderHint(),
                        processedBy: this.id,
                    };
                    this.sendReplyToClient(payload.clientId, errorReply);
                }
            }
        );

        this.peers.forEach(peer => this.sendAppendEntriesToPeer(peer.id));

        if (this.peers.length === 0) {
            this.checkIfLogEntriesCanBeCommitted();
        }

        return promise;
    }

    private rejectPendingClientCommands(reason: string): void {
        this.pendingClientCommands.forEach((pending, requestId) => {
            console.warn(`[${this.id}] [${this.nodeState}] Rejecting pending client command (ReqID: ${requestId}, Client: ${pending.originalClientId}) due to: ${reason}`);
            const rejectionReply: ClientReply = {
                originalRequestId: requestId,
                success: false,
                error: reason,
                leaderHint: this.getLeaderHint(),
                processedBy: this.id
            };
            pending.reject(rejectionReply);
        });
        this.pendingClientCommands.clear();
    }

    private sendHeartbeats(): void { this.peers.forEach(peer => this.sendAppendEntriesToPeer(peer.id)); }

    private sendAppendEntriesToPeer(peerId: string): void {
        if (this.nodeState !== NodeState.Leader) return;
        const nextIdx = this.nextIndex.get(peerId) || 1;
        const prevLogIdx = nextIdx - 1;
        const prevLogTerm = this.getLogEntryTerm(prevLogIdx);
        const entriesToSend: LogEntry[] = [];
        if (this.getLastLogIndex() >= nextIdx) {
            for (let i = nextIdx; i <= this.getLastLogIndex(); i++) {
                const entry = this.getLogEntry(i);
                if (entry) entriesToSend.push(entry);
                else { console.error(`[${this.id}] [${this.nodeState}] Log entry missing at index ${i} for ${peerId}`); break; }
            }
        }
        const appendEntriesArgs: AppendEntriesArgs = {
            term: this.currentTerm, leaderId: this.id,
            prevLogIndex: prevLogIdx, prevLogTerm: prevLogTerm,
            entries: entriesToSend, leaderCommit: this.commitIndex,
        };
        const message: NetworkMessage = { type: 'appendEntries', senderId: this.id, payload: appendEntriesArgs };
        this.sendMessageToPeer(peerId, message);
    }

    private getLogEntry(index: number): LogEntry | null {
        if (index > 0 && index <= this.log.length) return this.log[index - 1];
        return null;
    }
    private getLogEntryTerm(index: number): number {
        if (index === 0) return 0;
        const entry = this.getLogEntry(index);
        return entry ? entry.term : 0;
    }
    private getLastLogIndex(): number { return this.log.length; }
    private getLastLogTerm(index?: number): number {
        const logIndex = index === undefined ? this.getLastLogIndex() : index;
        if (logIndex === 0 || this.log.length === 0) return 0;
        if (logIndex > this.log.length || logIndex < 1) return 0;
        return this.log[logIndex - 1].term;
    }
    private isCandidateLogUpToDate(candidateLastLogIndex: number, candidateLastLogTerm: number): boolean {
        const myLastLogIndex = this.getLastLogIndex();
        const myLastLogTerm = this.getLastLogTerm(myLastLogIndex);
        if (candidateLastLogTerm > myLastLogTerm) return true;
        if (candidateLastLogTerm < myLastLogTerm) return false;
        return candidateLastLogIndex >= myLastLogIndex;
    }
    private checkForElectionWin(): void {
        const numServers = this.peers.length + 1;
        const majority = Math.floor(numServers / 2) + 1;
        if (this.votesReceivedThisTerm.size >= majority) {
            if (this.nodeState === NodeState.Candidate) {
                this.becomeLeader();
            }
        }
    }
    public processRequestVoteReply(reply: RequestVoteReply, voterId: string): void {
        if (this.nodeState !== NodeState.Candidate || reply.term < this.currentTerm) return;
        if (reply.term > this.currentTerm) {
            this.becomeFollower(reply.term, true);
            return;
        }
        if (reply.term === this.currentTerm && reply.voteGranted) {
            this.votesReceivedThisTerm.add(voterId);
            console.log(`[${this.id}] [${this.nodeState}] Vote GRANTED by ${voterId} for term ${this.currentTerm}. Votes: ${this.votesReceivedThisTerm.size}/${this.peers.length + 1}`);
            this.checkForElectionWin();
        } else if (reply.term === this.currentTerm && !reply.voteGranted) {
            console.log(`[${this.id}] [${this.nodeState}] Vote DENIED by ${voterId} for term ${this.currentTerm}.`);
        }
    }
    public stop(): void {
        console.log(`[${this.id}] [${this.nodeState}] Stopping node...`);
        this.tcpServer = null as any;
        this.clearElectionTimer();
        this.clearHeartbeatTimer();
        this.rejectPendingClientCommands("Node stopping.");
        this.peerSockets.forEach(socket => socket.destroy());
        this.peerSockets.clear();
        this.clientSockets.forEach((_clientId, socket) => socket.destroy());
        this.clientSockets.clear();
        const server = this.tcpServer;
        if (server) {
            server.close(() => {
                console.log(`[${this.id}] [${this.nodeState}] TCP server closed.`);
            });
        }
    }
    public getId(): string { return this.id; }
    public getStateMachineState(): [string, string][] { return Array.from(this.keyValueStore.entries()); }
    public getCommitIndex(): number { return this.commitIndex; }
    public getLog(): LogEntry[] { return [...this.log]; }
    public getNodeState(): NodeState { return this.nodeState; }
    public getCurrentTerm(): number { return this.currentTerm; }
}
