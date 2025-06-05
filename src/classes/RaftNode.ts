import net from 'net'
import { NodeState } from '../enums/NodeState.js';
import {
    AppendEntriesArgs,
    AppendEntriesReply,
    NetworkMessage,
    RequestVoteArgs,
    RequestVoteReply,
    RPCMessageType
} from '../interfaces/RPCTypes.js';
import { LogEntry } from '../interfaces/LogEntry.js';

function getRandomElectionTimeout(min: number, max: number): number {
    return Math.floor(Math.random() * (max - min + 1)) + min;
}

interface PeerInfo {
    id: string;
    host: string;
    port: number;
}

const LENGTH_HEADER_SIZE: number = 4;
export class RaftNode {
    private id: string;
    private port: number;
    private host: string;
    private peers: PeerInfo[];

    private tcpServer: net.Server;
    private peerSockets: Map<string, net.Socket>;
    private peerDataBuffers: Map<net.Socket, Buffer>;

    private currentTerm: number;
    private votedFor: string | null;
    private log: LogEntry[];


    private nodeState: NodeState;
    private commitIndex: number;
    private lastApplied: number;


    private electionTimeoutId: NodeJS.Timeout | null = null;
    private votesReceivedThisTerm: Set<string>;


    private heartbeatIntervalId: NodeJS.Timeout | null = null;
    private nextIndex: Map<string, number>;
    private matchIndex: Map<string, number>;

    private MIN_ELECTION_TIMEOUT_MS: number = 1500;
    private MAX_ELECTION_TIMEOUT_MS: number = 3000;
    private HEARTBEAT_INTERVAL_MS: number = 500;
    private RECONNECT_INTERVAL_MS: number = 3000;

    private stateMachine: Record<string, string>;

    constructor(id: string, host:string, port: number, peerDetails: string[]) {
        this.id = id;
        this.host = host;
        this.port = port;

        this.peers = peerDetails.map(addrStr => {
            const [peerId, netAddr] = addrStr.split('@');
            if (!peerId || !netAddr){
                throw new Error(`Invalid peer address format: ${addrStr}`);
            }
            const [peerHost, peerPortStr] = netAddr.split(':');
            const peerPort: number = parseInt(peerPortStr, 10);
            if (!peerHost || isNaN(peerPort)){
                throw new Error(`Invalid peer host/port: ${netAddr}`);
            }
            return { id: peerId, host: peerHost, port: peerPort };
        }).filter(p => p.id !== this.id);


        this.currentTerm = 0;
        this.votedFor = null;
        this.log = [];

        this.nodeState = NodeState.Follower;
        this.commitIndex = 0;
        this.lastApplied = 0;
        this.stateMachine = {};

        this.votesReceivedThisTerm = new Set();
        this.peerSockets = new Map();
        this.peerDataBuffers = new Map();
        this.nextIndex = new Map();
        this.matchIndex = new Map();

        this.peers.forEach(peer=> {
            this.nextIndex.set(peer.id, 1);
            this.matchIndex.set(peer.id, 0);
        });

        this.tcpServer = net.createServer((socket) => this.handleIncomingConnection(socket));
        this.startServer();
        this.connectToPeers();

        console.log(`[${this.id}] Initialized. State: ${NodeState[this.nodeState]}, Term: ${this.currentTerm}. Listening on ${this.host}:${this.port}`);
        this.resetElectionTimer();
    }

    private startServer(): void {
        this.tcpServer.on('error', (err) => {
            console.error(`[${this.id}] TCP Server error:\n${err.stack}`);
        });

        this.tcpServer.listen(this.port, this.host, () => {
            console.log(`[${this.id}] TCP Server listening on ${this.host}:${this.port}`);
        });
    }

    private connectToPeers(): void {
        this.peers.forEach(peer => {
            this.establishConnection(peer);
        });
    }

    private establishConnection(peer: PeerInfo): void {
        if (this.peerSockets.has(peer.id) && !this.peerSockets.get(peer.id)?.destroyed) {
            console.log(`[${this.id}] Already connected or connecting to ${peer.id}`);
            return;
        }

        console.log(`[${this.id}] Attempting to connect to peer ${peer.id} at ${peer.host}:${peer.port}`);
        const socket = new net.Socket();
        this.peerSockets.set(peer.id, socket);
        this.peerDataBuffers.set(socket, Buffer.alloc(0));

        socket.connect(peer.port, peer.host, () => {
            console.log(`[${this.id}] Connected to peer ${peer.id} (${peer.host}:${peer.port})`);

            if (this.nodeState === NodeState.Leader) {
                this.sendAppendEntriesToPeer(peer.id);
            }
        });

        socket.on('data', (data) => {
            this.handleData(socket, data, peer.id);
        });

        socket.on('error', (err) => {
            console.error(`[${this.id}] Connection error with peer ${peer.id} (${peer.host}:${peer.port}): ${err.message}`);
            this.handlePeerDisconnect(peer, socket);
        });

        socket.on('close', () => {
            console.log(`[${this.id}] Connection closed with peer ${peer.id} (${peer.host}:${peer.port})`);
            this.handlePeerDisconnect(peer, socket);
        });

        socket.on('end', () => {
            console.log(`[${this.id}] Peer ${peer.id} disconnected (END event).`);
            this.handlePeerDisconnect(peer, socket);
        });
    }

    private handlePeerDisconnect(peer: PeerInfo, socket: net.Socket) {
        if (this.peerSockets.get(peer.id) === socket) {
            this.peerSockets.delete(peer.id);
        }
        this.peerDataBuffers.delete(socket);
        socket.destroy();


        console.log(`[${this.id}] Attempting to reconnect to ${peer.id} in ${this.RECONNECT_INTERVAL_MS / 1000}s`);
        setTimeout(() => this.establishConnection(peer), this.RECONNECT_INTERVAL_MS);
    }


    private handleIncomingConnection(socket: net.Socket): void {
        const remoteAddress = `${socket.remoteAddress}:${socket.remotePort}`;
        console.log(`[${this.id}] Incoming connection from ${remoteAddress}`);
        this.peerDataBuffers.set(socket, Buffer.alloc(0));

        socket.on('data', (data) => {
            this.handleData(socket, data, "unknown_incoming");
        });

        socket.on('error', (err) => {
            console.error(`[${this.id}] Error on incoming connection from ${remoteAddress}: ${err.message}`);
            this.peerDataBuffers.delete(socket);
            socket.destroy();
        });

        socket.on('close', () => {
            console.log(`[${this.id}] Incoming connection closed from ${remoteAddress}`);
            this.peerDataBuffers.delete(socket);
        });
        socket.on('end', () => {
            console.log(`[${this.id}] Incoming connection ended from ${remoteAddress}`);
            this.peerDataBuffers.delete(socket);
        });
    }

    private handleData(socket: net.Socket, data: Buffer, peerIdHint: string): void {
        let buffer = this.peerDataBuffers.get(socket);
        if (!buffer) {
            console.error(`[${this.id}] No buffer found for socket from ${peerIdHint}. This shouldn't happen.`);
            buffer = Buffer.alloc(0);
        }
        buffer = Buffer.concat([buffer, data]);

        while (buffer.length >= LENGTH_HEADER_SIZE) {
            const messageLength = buffer.readUInt32BE(0);
            if (buffer.length >= LENGTH_HEADER_SIZE + messageLength) {
                const messageJson = buffer.subarray(LENGTH_HEADER_SIZE, LENGTH_HEADER_SIZE + messageLength).toString('utf-8');
                buffer = buffer.subarray(LENGTH_HEADER_SIZE + messageLength);
                this.peerDataBuffers.set(socket, buffer);

                try {
                    const message: NetworkMessage = JSON.parse(messageJson);
                    this.dispatchRpc(message, socket);
                } catch (error) {
                    console.error(`[${this.id}] Failed to parse JSON message from ${peerIdHint}: ${messageJson}`, error);
                }
            } else {
                this.peerDataBuffers.set(socket, buffer);
                break;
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
                if (err) {
                    console.error(`[${this.id}] Error sending TCP message to ${peerId}: `, err.message);
                } else {
                    console.log(`[${this.id}] Sent ${message.type} to ${peerId}`);
                }
            });
        } else {
            console.warn(`[${this.id}] No active connection to send message to peer ${peerId}. Message type: ${message.type}. Attempting to reconnect.`);
            const peerInfo = this.peers.find(p => p.id === peerId);
            if (peerInfo) {
                this.establishConnection(peerInfo);
            } else {
                console.error(`[${this.id}] Peer info not found for ${peerId} to attempt reconnection.`);
            }
        }
    }

    private dispatchRpc(message: NetworkMessage, socket: net.Socket): void {
        const { type, payload, senderId } = message;
        if (payload.term > this.currentTerm) {
            console.log(`[${this.id}] RPC term (${payload.term}) from ${senderId} > current term (${this.currentTerm}). Updating term & becoming Follower.`);
            this.becomeFollower(payload.term, true);
        }

        let replyPayload;
        let replyType: RPCMessageType | null = null;

        switch (type) {
            case 'requestVote':
                replyPayload = this.handleRequestVote(payload as RequestVoteArgs);
                replyType = 'requestVoteReply';
                break;
            case 'requestVoteReply':
                this.processRequestVoteReply(payload as RequestVoteReply, senderId);
                break;
            case 'appendEntries':
                replyPayload = this.handleAppendEntries(payload as AppendEntriesArgs);
                replyType = 'appendEntriesReply';
                break;
            case 'appendEntriesReply':
                this.processAppendEntriesReply(payload as AppendEntriesReply, senderId);
                break;
            default:
                console.warn(`[${this.id}] Received unknown RPC type: ${type}`);
        }
        if (replyPayload && replyType) {
            const replyMessage: NetworkMessage = { type: replyType, senderId: this.id, payload: replyPayload };
            this.sendMessageToPeer(senderId, replyMessage);
        }
    }

    private persistState(): void {
        console.log(`[${this.id}] Simulating persistence: term=${this.currentTerm}, votedFor=${this.votedFor}, logLength=${this.log.length}`);
    }

    private becomeFollower(newTerm: number, persist: boolean): void {
        const oldState: NodeState = this.nodeState;
        this.nodeState = NodeState.Follower;
        if (newTerm > this.currentTerm) {
            this.currentTerm = newTerm;
            this.votedFor = null;
        } else if (newTerm < this.currentTerm) {
            console.warn(`[${this.id}] Attempted to become follower with an older term ${newTerm} than current ${this.currentTerm}.`);
        }
        this.votesReceivedThisTerm.clear();
        if (persist) this.persistState();
        this.clearHeartbeatTimer();
        this.resetElectionTimer();
        if (oldState !== NodeState.Follower || (newTerm > this.currentTerm && this.currentTerm !== newTerm)) {
            console.log(`[${this.id}] Became Follower. Term: ${this.currentTerm}. Was ${NodeState[oldState]}`);
        }
    }

    private becomeCandidate(): void {
        this.clearElectionTimer();
        this.nodeState = NodeState.Candidate;
        this.currentTerm++;
        this.votedFor = this.id;
        this.votesReceivedThisTerm.clear();
        this.votesReceivedThisTerm.add(this.id);
        this.persistState();
        console.log(`[${this.id}] Became Candidate, starting election for term ${this.currentTerm}.`);
        this.resetElectionTimer();
        const lastLogIdx = this.getLastLogIndex();
        const lastLogTermVal = this.getLastLogTerm(lastLogIdx);
        const requestVoteArgs: RequestVoteArgs = {
            term: this.currentTerm,
            candidateId: this.id,
            lastLogIndex: lastLogIdx,
            lastLogTerm: lastLogTermVal,
        };
        const message: NetworkMessage = { type: 'requestVote', senderId: this.id, payload: requestVoteArgs };
        this.peers.forEach(peer => {
            console.log(`[${this.id}] Sending RequestVote to ${peer.id} for term ${this.currentTerm}`);
            this.sendMessageToPeer(peer.id, message);
        });
        this.checkForElectionWin();
    }

    private becomeLeader(): void {
        if (this.nodeState !== NodeState.Candidate) {
            console.warn(`[${this.id}] Tried to become leader from state ${NodeState[this.nodeState]}. Aborting.`);
            return;
        }
        this.clearElectionTimer();
        this.nodeState = NodeState.Leader;
        console.log(`[${this.id}] ****** Became LEADER for term ${this.currentTerm}! ******`);

        this.peers.forEach(peer => {
            this.nextIndex.set(peer.id, this.getLastLogIndex() + 1);
            this.matchIndex.set(peer.id, 0);
        });

        // TODO: (8) Commit a no-op entry at the start of its term
        this.sendHeartbeats();
        this.startHeartbeatTimer();
    }

    private resetElectionTimer(): void {
        this.clearElectionTimer();
        const timeout:number = getRandomElectionTimeout(this.MIN_ELECTION_TIMEOUT_MS, this.MAX_ELECTION_TIMEOUT_MS);
        this.electionTimeoutId = setTimeout(() => {
            if (this.nodeState === NodeState.Follower || this.nodeState === NodeState.Candidate) {
                console.log(`[${this.id}] Election timeout reached (${timeout}ms). Current state: ${NodeState[this.nodeState]}. Starting new election.`);
                this.becomeCandidate();
            }
        }, timeout);
    }

    private clearElectionTimer(): void {
        if (this.electionTimeoutId) {
            clearTimeout(this.electionTimeoutId);
            this.electionTimeoutId = null;
        }
    }

    private startHeartbeatTimer(): void {
        this.clearHeartbeatTimer();
        this.heartbeatIntervalId = setInterval(() => {
            if (this.nodeState === NodeState.Leader) {
                this.sendHeartbeats();
            } else {
                this.clearHeartbeatTimer();
            }
        }, this.HEARTBEAT_INTERVAL_MS);
    }

    private clearHeartbeatTimer(): void {
        if (this.heartbeatIntervalId) {
            clearInterval(this.heartbeatIntervalId);
            this.heartbeatIntervalId = null;
        }
    }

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
            console.log(`[${this.id}] Granted vote to ${args.candidateId} for term ${this.currentTerm}.`);
        } else {
            console.log(`[${this.id}] Denied vote to ${args.candidateId} (term ${args.term}). My term: ${this.currentTerm}, VotedFor: ${this.votedFor}, Candidate Log Up-to-date: ${candidateLogIsUpToDate}`);
        }
        return { term: this.currentTerm, voteGranted: grantVote };
    }

    public handleAppendEntries(args: AppendEntriesArgs): AppendEntriesReply {
        if (args.term < this.currentTerm) {
            console.log(`[${this.id}] AE Rejected: term ${args.term} < currentTerm ${this.currentTerm} from ${args.leaderId}`);
            return { term: this.currentTerm, success: false };
        }

        if (this.nodeState === NodeState.Candidate && args.term === this.currentTerm) {
            console.log(`[${this.id}] Candidate received AppendEntries from valid leader ${args.leaderId} in term ${this.currentTerm}. Converting to Follower.`);
            this.becomeFollower(args.term, true);
        }

        if (this.nodeState === NodeState.Follower) {
            if (args.term >= this.currentTerm) {
                console.log(`[${this.id}] Follower received AppendEntries/Heartbeat from Leader ${args.leaderId} in term ${args.term}. Resetting election timer.`);
                this.resetElectionTimer();
            }
        }

        if (args.prevLogIndex > 0) {
            const localPrevEntry = this.getLogEntry(args.prevLogIndex);
            if (!localPrevEntry || localPrevEntry.term !== args.prevLogTerm) {
                console.log(`[${this.id}] AE Rejected: Log inconsistency. prevLogIndex: ${args.prevLogIndex}, prevLogTerm: ${args.prevLogTerm}. My log at [${args.prevLogIndex}]: ${JSON.stringify(localPrevEntry)}. From ${args.leaderId}`);
                let conflictT = -1;
                let conflictIdx = args.prevLogIndex;

                if (localPrevEntry) {
                    conflictT = localPrevEntry.term;
                    for (let i = args.prevLogIndex -1; i >=0; i--) {
                        if (this.log[i].term !== conflictT) {
                            conflictIdx = i + 2;
                            break;
                        }
                        if (i === 0) conflictIdx = 1;
                    }
                } else {
                    conflictIdx = this.getLastLogIndex() + 1;
                }
                return { term: this.currentTerm, success: false, conflictTerm: conflictT !== -1 ? conflictT : undefined, conflictIndex: conflictIdx };
            }
        }
        let newEntriesAppended = false;
        let currentLogIndex = args.prevLogIndex;

        for (let i = 0; i < args.entries.length; i++) {
            const newEntry = args.entries[i];
            currentLogIndex++;

            if (currentLogIndex <= this.log.length) {
                if (this.log[currentLogIndex - 1].term !== newEntry.term) {
                    console.log(`[${this.id}] Log conflict at index ${currentLogIndex}. Existing term: ${this.log[currentLogIndex - 1].term}, New term: ${newEntry.term}. Truncating log.`);
                    this.log.splice(currentLogIndex - 1);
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
            console.log(`[${this.id}] Log updated based on entries from ${args.leaderId}. New log length: ${this.log.length}`);
        }

        if (args.leaderCommit > this.commitIndex) {
            const highestPossibleCommit = args.prevLogIndex + args.entries.length;
            this.commitIndex = Math.min(args.leaderCommit, highestPossibleCommit);
            console.log(`[${this.id}] Follower updated commitIndex to ${this.commitIndex} based on leaderCommit ${args.leaderCommit}`);
            this.applyCommittedEntries();
        }
        return { term: this.currentTerm, success: true };
    }
    public processAppendEntriesReply(reply: AppendEntriesReply, followerId: string): void {
        if (this.nodeState !== NodeState.Leader) return;
        if (reply.term < this.currentTerm) {
            console.log(`[${this.id}] Ignoring stale AppendEntriesReply from ${followerId} for term ${reply.term}`);
            return;
        }
        if (reply.term > this.currentTerm) {
            this.becomeFollower(reply.term, true);
            return;
        }

        if (reply.term === this.currentTerm) {
            if (reply.success) {
                this.matchIndex.set(followerId, this.getLastLogIndex());
                this.nextIndex.set(followerId, this.getLastLogIndex() + 1);
                console.log(`[${this.id}] AppendEntries successful for follower ${followerId}. Updated matchIndex: ${this.matchIndex.get(followerId)}, nextIndex: ${this.nextIndex.get(followerId)}`);
                this.checkIfLogEntriesCanBeCommitted();
            } else {
                let newNextIndex;
                if (reply.conflictTerm !== undefined && reply.conflictIndex !== undefined) {
                    console.log(`[${this.id}] AE failed for ${followerId} due to conflict. Follower conflictTerm: ${reply.conflictTerm}, conflictIndex: ${reply.conflictIndex}`);
                    let leaderIndexForConflictTerm:number = -1;
                    if (reply.conflictTerm !== -1) {
                        for (let i = this.log.length - 1; i >= 0; i--) {
                            if (this.log[i].term === reply.conflictTerm) {
                                leaderIndexForConflictTerm = i + 1;
                                break;
                            }
                        }
                    }

                    if (leaderIndexForConflictTerm > 0) {
                        newNextIndex = leaderIndexForConflictTerm + 1;
                    } else {
                        newNextIndex = reply.conflictIndex;
                    }
                } else {

                    newNextIndex = (this.nextIndex.get(followerId) || 1) - 1;
                }
                newNextIndex = Math.max(1, newNextIndex);
                this.nextIndex.set(followerId, newNextIndex);
                console.warn(`[${this.id}] AppendEntries failed for follower ${followerId}. New nextIndex: ${newNextIndex}. Retrying.`);
                this.sendAppendEntriesToPeer(followerId);
            }
        }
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
            console.log(`[${this.id}] Vote GRANTED by ${voterId} for term ${this.currentTerm}. Votes: ${this.votesReceivedThisTerm.size}/${this.peers.length + 1}`);
            this.checkForElectionWin();
        } else if (reply.term === this.currentTerm && !reply.voteGranted) {
            console.log(`[${this.id}] Vote DENIED by ${voterId} for term ${this.currentTerm}.`);
        }
    }


    private checkIfLogEntriesCanBeCommitted(): void {
        if (this.nodeState !== NodeState.Leader) return;

        const maxIndexToCheck = this.getLastLogIndex();

        for (let N:number = maxIndexToCheck; N > this.commitIndex; N--) {
            if (this.log[N - 1] && this.log[N - 1].term === this.currentTerm) {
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
                    console.log(`[${this.id}] Leader committed new entries up to index ${this.commitIndex} for term ${this.currentTerm}.`);
                    this.applyCommittedEntries();
                    break;
                }
            }
        }
    }

    private applyCommittedEntries(): void {
        while (this.lastApplied < this.commitIndex) {
            this.lastApplied++;
            const entryToApply = this.getLogEntry(this.lastApplied);
            if (entryToApply) {
                this.applyToStateMachine(entryToApply.command)
                console.log(`[${this.id}] Applied log[${this.lastApplied}] to state machine: ${JSON.stringify(entryToApply.command)}. State: ${JSON.stringify(this.stateMachine)}`);
            } else {
                console.error(`[${this.id}] Error: Trying to apply non-existent log entry at index ${this.lastApplied}`);
                break;
            }
        }
    }
    // private applyToStateMachine(command: any): void {
    //     const { action, key, value } = command;
    //     switch (action) {
    //         case "set":
    //             this.stateMachine[key] = value;
    //             break;
    //         case "append":
    //             if (!this.stateMachine[key]) this.stateMachine[key] = "";
    //             this.stateMachine[key] += value;
    //             break;
    //         case "del":
    //             delete this.stateMachine[key];
    //             break;
            
    //     }
    // }
    public async changeMembership(newPeers: PeerInfo[]): Promise<void> {
        if (this.nodeState !== NodeState.Leader) {
            throw new Error("Only the leader can change membership");
        }
        // Phase 1: Joint consensus (old + new)
        const jointConfig = Array.from(new Set([...this.peers, ...newPeers, { id: this.id, host: this.host, port: this.port }]));
        await this.handleClientCommand({ action: "config_change", peers: jointConfig });
        // Phase 2: New config only
        await this.handleClientCommand({ action: "config_change", peers: newPeers });
    }
    private applyToStateMachine(command: any): void {
        const { action, key, value, peers } = command;
        switch (action) {
            case "set":
                this.stateMachine[key] = value;
                break;
            case "append":
                if (!this.stateMachine[key]) this.stateMachine[key] = "";
                this.stateMachine[key] += value;
                break;
            case "del":
                delete this.stateMachine[key];
                break;
            case "config_change":
                // Update peers (excluding self)
                this.peers = peers.filter((p: PeerInfo) => p.id !== this.id);
                // Reconnect to new peers
                this.connectToPeers();
                break;
        }
    }
    public handleClientCommand(command: any): Promise<any> {
        if (this.nodeState !== NodeState.Leader) {
            console.warn(`[${this.id}] Non-leader received client command. Ignoring. Current state: ${NodeState[this.nodeState]}`);
            return Promise.reject(new Error(`Node ${this.getId()} is not a leader. Current leader unknown or election in progress.`));
        }
        const newEntry: LogEntry = { term: this.currentTerm, command: command };
        this.log.push(newEntry);
        this.persistState();
        const newEntryIndex = this.getLastLogIndex();
        console.log(`[${this.id}] Leader received command, appended to log at index ${newEntryIndex}: ${JSON.stringify(command)}`);
        this.matchIndex.set(this.id, newEntryIndex);
        this.peers.forEach(peer => {
            this.sendAppendEntriesToPeer(peer.id);
        });


        return new Promise((resolve, reject) => {
            const startTime = Date.now();
            const timeoutDuration = 5000;
            const checkCommit = () => {
                if (this.commitIndex >= newEntryIndex) {
                    if (this.lastApplied >= newEntryIndex) {
                        resolve({ success: true, message: "Command committed and applied", entryIndex: newEntryIndex, leaderId: this.id });
                    } else {
                        if (Date.now() - startTime > timeoutDuration) reject(new Error(`Timeout waiting for command application at index ${newEntryIndex}`));
                        else setTimeout(checkCommit, 30);
                    }
                } else if (this.nodeState !== NodeState.Leader || this.currentTerm !== newEntry.term) {
                    reject(new Error(`Leadership changed or new term (current: T${this.currentTerm}, entry: T${newEntry.term}), command (idx ${newEntryIndex}) may not have been committed by this leader.`));
                } else if (Date.now() - startTime > timeoutDuration) {
                    reject(new Error(`Timeout waiting for command commitment at index ${newEntryIndex}`));
                } else {
                    setTimeout(checkCommit, 30);
                }
            };
            checkCommit();
        });
    }

    private sendHeartbeats(): void {
        // console.log(`[${this.id}] Leader sending heartbeats for term ${this.currentTerm}.`);
        // const heartbeatArgs: AppendEntriesArgs = {
        //     term: this.currentTerm,
        //     leaderId: this.id,
        // };
        // const message: NetworkMessage = { type: 'appendEntries', senderId: this.id, payload: heartbeatArgs };
        // this.peers.forEach(peer => {
        //     this.sendMessageToPeer(peer.id, message);
        // });
        this.peers.forEach(peer => {
            this.sendAppendEntriesToPeer(peer.id);
        });
    }

    private sendAppendEntriesToPeer(peerId: string): void {
        const nextIdx = this.nextIndex.get(peerId) || (this.getLastLogIndex() + 1);
        const prevLogIdx = nextIdx - 1;
        const prevLogTerm = this.getLastLogTerm(prevLogIdx);
        const entriesToSend = this.log.slice(nextIdx - 1); 

        const appendEntriesArgs: AppendEntriesArgs = {
            term: this.currentTerm,
            leaderId: this.id,
            prevLogIndex: prevLogIdx,
            prevLogTerm: prevLogTerm,
            entries: entriesToSend,
            leaderCommit: this.commitIndex,
        };

        const message: NetworkMessage = { type: 'appendEntries', senderId: this.id, payload: appendEntriesArgs };
        this.sendMessageToPeer(peerId, message);
    }

    private appendLogEntry(entry: LogEntry): void {
        this.log.push(entry);
    }

    // private sendHeartbeatToPeer(peerId: string): void {
    //     const heartbeatArgs: AppendEntriesArgs = {
    //         term: this.currentTerm,
    //         leaderId: this.id,
    //     };
    //     const message: NetworkMessage = { type: 'appendEntries', senderId: this.id, payload: heartbeatArgs };
    //     this.sendMessageToPeer(peerId, message);
    // }

    private getLogEntry(index: number): LogEntry | null {
        if (index > 0 && index <= this.log.length) {
            return this.log[index - 1];
        }
        return null;
    }

    private getLogEntryTerm(index: number): number {
        if (index === 0) return 0;
        const entry = this.getLogEntry(index);
        return entry ? entry.term : 0;
    }

    private getLastLogIndex(): number {
        return this.log.length;
    }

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

    public stop(): void {
        console.log(`[${this.id}] Stopping node...`);
        this.clearElectionTimer();
        this.clearHeartbeatTimer();
        this.peerSockets.forEach(socket => socket.destroy());
        this.peerSockets.clear();
        this.tcpServer.close(() => {
            console.log(`[${this.id}] TCP server closed.`);
        });
    }
    public getId(): string {
        return this.id;
    }
    public getStateMachineState(): Record<string, string> {
        return {...this.stateMachine};
    }
    public getCommitIndex(): number {
        return this.commitIndex;
    }
    public getLog(): LogEntry[] {
        return [...this.log];
    }
    public getNodeState(): NodeState { return this.nodeState; }
    public getCurrentTerm(): number { return this.currentTerm; }
}