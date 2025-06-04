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
            const peerPort = parseInt(peerPortStr, 10);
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
                    const actualPeerId = message.senderId;
                    if (!this.peerSockets.has(actualPeerId) && socket.remoteAddress) {

                    }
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
            console.log(`[${this.id}] RPC term (${payload.term}) from ${senderId} is greater than current term (${this.currentTerm}). Updating term and becoming Follower.`);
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
            const replyMessage: NetworkMessage = {
                type: replyType,
                senderId: this.id,
                payload: replyPayload,
            };
            this.sendMessageToPeer(senderId, replyMessage);
        }
    }

    private persistState(): void {
        console.log(`[${this.id}] Simulating persistence: term=${this.currentTerm}, votedFor=${this.votedFor}, logLength=${this.log.length}`);
    }

    private becomeFollower(newTerm: number, persist: boolean): void {
        const oldState = this.nodeState;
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

        // Init nextIndex matchIndex (5.3)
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
        const timeout = getRandomElectionTimeout(this.MIN_ELECTION_TIMEOUT_MS, this.MAX_ELECTION_TIMEOUT_MS);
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
        let grantVote = false;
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
        
        if (args.prevLogIndex > 0 && (this.log.length < args.prevLogIndex || this.log[args.prevLogIndex -1].term !== args.prevLogTerm)){
            console.log(`[${this.id}] Log inconsistency: prevLogIndex ${args.prevLogIndex} (my length ${this.log.length}) or prevLogTerm mismatch.`);
            let conflictIndex = this.log.length +1;
            let conflictTerm = -1;
            if (this.log.length >= args.prevLogIndex) {
                // If the entry exists, find the first index whose term is prevLogTerm
                conflictTerm = this.log[args.prevLogIndex - 1].term;
                for (let i = 0; i < this.log.length; i++) {
                    if (this.log[i].term === conflictTerm) {
                        conflictIndex = i + 1; // 1-indexed
                        break;
                    }
                }
            }
            return { term: this.currentTerm, success: false, conflictTerm: conflictTerm, conflictIndex: conflictIndex };
        }

        // TODO: log replication
        // TODO: log consistency check
        for (let i = 0; i < args.entries.length; i++) {
            const newEntry = args.entries[i];
            const logIndex = args.prevLogIndex + 1 + i; //1-indexed

            if (logIndex <= this.log.length) {
                if (this.log[logIndex - 1].term !== newEntry.term) {
                    console.log(`[${this.id}] Log conflict at index ${logIndex}. Truncating log from this point.`);
                    this.log = this.log.slice(0, logIndex - 1);
                    break;
                }
            } else {
                break;
            }
        }

        // Append new entries to the log
        const startIndex = args.prevLogIndex + (this.log.length - args.prevLogIndex);
        if (startIndex < args.entries.length) {
            for (let i = startIndex; i < args.entries.length; i++) {
                this.log.push(args.entries[i]);
            }
            console.log(`[${this.id}] Appended ${args.entries.length - startIndex} new entries. Log length: ${this.log.length}`);
            this.persistState();
        }


        // Update commitIndex
        if (args.leaderCommit > this.commitIndex) {
            const lastNewEntryIndex = args.prevLogIndex + args.entries.length;
            this.commitIndex = Math.min(args.leaderCommit, lastNewEntryIndex);
            console.log(`[${this.id}] Updated commitIndex to ${this.commitIndex}.`);
            this.applyCommittedEntries();
        }
        return { term: this.currentTerm, success: true };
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
        if (this.nodeState !== NodeState.Candidate || reply.term < this.currentTerm) {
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

    private processAppendEntriesReply(reply: AppendEntriesReply, followerId: string): void {
        if (this.nodeState !== NodeState.Leader) {
            return;
        }

        if (reply.term === this.currentTerm) {
            if (reply.success) {
                const prevNextIndex = this.nextIndex.get(followerId) || 1;
                const newMatchIndex = prevNextIndex - 1 + ((this.log.length - (prevNextIndex - 1)) || 0); // If no entries sent, it's prevNextIndex-1.
                this.matchIndex.set(followerId, newMatchIndex);
                this.nextIndex.set(followerId, newMatchIndex + 1); // Next entry to send is one after matched.
                console.log(`[${this.id}] AppendEntries successful for follower ${followerId}. matchIndex: ${this.matchIndex.get(followerId)}, nextIndex: ${this.nextIndex.get(followerId)}`);
                this.checkIfLogEntriesCanBeCommitted();
                // TODO: 5.3 update nextIndex matchIndex
                // console.log(`[${this.id}] AppendEntries successful for follower ${followerId}`);
            } else {
                // TODO: 5.3 Log inconsistency
                console.warn(`[${this.id}] AppendEntries failed for follower ${followerId}. Log inconsistency or old term.`);
                // this.nextIndex.set(followerId, Math.max(1, (this.nextIndex.get(followerId) || 1) - 1));
                // this.sendAppendEntriesToPeer(followerId);
                 // If AppendEntries fails because of log inconsistency, decrement nextIndex and retry
                let newNextIndex = (this.nextIndex.get(followerId) || 1) - 1;

                if (reply.conflictTerm !== undefined && reply.conflictIndex !== undefined) {
                    // If follower log contains conflictTerm, set nextIndex to the first index for conflictTerm.
                    // Otherwise, set nextIndex to conflictIndex.
                    let leaderLastIndexWithConflictTerm = -1;
                    for (let i = this.log.length - 1; i >= 0; i--) {
                        if (this.log[i].term === reply.conflictTerm) {
                            leaderLastIndexWithConflictTerm = i + 1;
                            break;
                        }
                    }

                    if (leaderLastIndexWithConflictTerm > 0) {
                        newNextIndex = leaderLastIndexWithConflictTerm + 1; // Try sending entries *after* this term's last entry
                    } else {
                        newNextIndex = reply.conflictIndex; // Fallback to conflictIndex if term not found
                    }
                }

                // Ensure nextIndex is at least 1
                newNextIndex = Math.max(1, newNextIndex);
                this.nextIndex.set(followerId, newNextIndex);
                console.log(`[${this.id}] AppendEntries successful for follower ${followerId}`);
                this.sendAppendEntriesToPeer(followerId); // Retry immediately
            }
        }
    }

    private checkIfLogEntriesCanBeCommitted(): void {
        if (this.nodeState !== NodeState.Leader) return;

        const maxIndexToCheck = this.getLastLogIndex();

        for (let N = maxIndexToCheck; N > this.commitIndex; N--) {
            if (this.log[N - 1] && this.log[N - 1].term === this.currentTerm) {
                let replicationCount = 1; // Count leader itself
                this.peers.forEach(peer => {
                    if ((this.matchIndex.get(peer.id) || 0) >= N) {
                        replicationCount++;
                    }
                });

                const numServers = this.peers.length + 1;
                const majority = Math.floor(numServers / 2) + 1;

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
        // Apply log entries from lastApplied to commitIndex to the state machine
        while (this.lastApplied < this.commitIndex) {
            this.lastApplied++;
            const entryToApply = this.log[this.lastApplied - 1]; // log is 0-indexed
            console.log(`[${this.id}] Applying log entry at index ${this.lastApplied}:`, entryToApply);
        }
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
}