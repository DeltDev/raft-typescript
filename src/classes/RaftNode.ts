import dgram from 'dgram';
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
    address: string;
}

export class RaftNode {
    private id: string;
    private port: number;
    private address: string;
    private peers: PeerInfo[];

    private udpServer: dgram.Socket;


    private currentTerm: number;
    private votedFor: string | null;
    private log: LogEntry[];


    private nodeState: NodeState;
    private commitIndex: number;
    private lastApplied: number;


    private electionTimeoutId: NodeJS.Timeout | null = null;
    private votesReceivedThisTerm: Set<string>;


    private heartbeatIntervalId: NodeJS.Timeout | null = null;
    // private nextIndex: Map<string, number>;
    // private matchIndex: Map<string, number>;

    private MIN_ELECTION_TIMEOUT_MS = 1500;
    private MAX_ELECTION_TIMEOUT_MS = 3000;
    private HEARTBEAT_INTERVAL_MS = 500;

    constructor(id: string, port: number, peerAddresses: string[]) {
        this.id = id;
        this.port = port;
        this.address = `0.0.0.0:${port}`;

        this.peers = peerAddresses.map(addrStr => {
            const [peerId, netAddr] = addrStr.split('@');
            if (!peerId || !netAddr) throw new Error(`Invalid peer address format: ${addrStr}`);
            return { id: peerId, address: netAddr };
        }).filter(p => p.id !== this.id);

        this.currentTerm = 0;
        this.votedFor = null;
        this.log = [];

        this.nodeState = NodeState.Follower;
        this.commitIndex = 0;
        this.lastApplied = 0;
        this.votesReceivedThisTerm = new Set();

        this.udpServer = dgram.createSocket('udp4');
        this.setupNetwork();

        console.log(`[${this.id}] Initialized. State: ${NodeState[this.nodeState]}, Term: ${this.currentTerm}. Listening on port ${this.port}`);
        this.resetElectionTimer();
    }

    private setupNetwork(): void {
        this.udpServer.on('error', (err) => {
            console.error(`[${this.id}] UDP Server error:\n${err.stack}`);
            this.udpServer.close();
        });

        this.udpServer.on('message', (msg, rinfo) => {
            // console.log(`[${this.id}] Received UDP message from ${rinfo.address}:${rinfo.port}`);
            try {
                const message: NetworkMessage = JSON.parse(msg.toString());
                this.dispatchRpc(message, rinfo);
            } catch (error) {
                console.error(`[${this.id}] Failed to parse incoming message: ${msg.toString()}`, error);
            }
        });

        this.udpServer.on('listening', () => {
            const address = this.udpServer.address();
            console.log(`[${this.id}] UDP Server listening ${address.address}:${address.port}`);
        });

        this.udpServer.bind(this.port);
    }

    private sendMessage(targetPeerInfo: PeerInfo | { address: string }, message: NetworkMessage): void {
        const [host, portStr] = targetPeerInfo.address.split(':');
        const port = parseInt(portStr, 10);
        if (!host || isNaN(port)) {
            console.error(`[${this.id}] Invalid target address: ${targetPeerInfo.address}`);
            return;
        }

        const buffer = Buffer.from(JSON.stringify(message));
        this.udpServer.send(buffer, port, host, (err) => {
            if (err) {
                console.error(`[${this.id}] Error sending UDP message to ${host}:${port}: `, err);
            } else {
                // console.log(`[${this.id}] Sent ${message.type} to ${targetPeerInfo.id || host+":"+port}`);
            }
        });
    }

    private dispatchRpc(message: NetworkMessage, rinfo: dgram.RemoteInfo): void {
        const { type, payload, senderId } = message;
        // console.log(`[${this.id}] Dispatching RPC: ${type} from ${senderId}`);

        if (payload.term > this.currentTerm) {
            console.log(`[${this.id}] RPC term (${payload.term}) from ${senderId} is greater than current term (${this.currentTerm}). Updating term and becoming Follower.`);
            this.becomeFollower(payload.term, true); // Persist state change
        }

        switch (type) {
            case 'requestVote':
                const rvReplyPayload = this.handleRequestVote(payload as RequestVoteArgs);
                const rvReplyMsg: NetworkMessage = {
                    type: 'requestVoteReply',
                    senderId: this.id,
                    payload: rvReplyPayload
                };
                const senderPeerInfo = this.peers.find(p => p.id === senderId) || { address: `${rinfo.address}:${rinfo.port}` };
                this.sendMessage(senderPeerInfo, rvReplyMsg);
                break;
            case 'requestVoteReply':
                this.processRequestVoteReply(payload as RequestVoteReply, senderId);
                break;
            case 'appendEntries':
                const aeReplyPayload = this.handleAppendEntries(payload as AppendEntriesArgs);
                const aeReplyMsg: NetworkMessage = {
                    type: 'appendEntriesReply',
                    senderId: this.id,
                    payload: aeReplyPayload
                };
                const leaderPeerInfo = this.peers.find(p => p.id === senderId) || { address: `${rinfo.address}:${rinfo.port}` };
                this.sendMessage(leaderPeerInfo, aeReplyMsg);
                break;
            case 'appendEntriesReply':
                // console.log(`[${this.id}] Received AppendEntriesReply from ${senderId}`, payload);
                if (payload.term > this.currentTerm) { // From Figure 2, All Servers rule
                    console.log(`[${this.id}] AppendEntriesReply term (${payload.term}) from ${senderId} is greater than current term (${this.currentTerm}). Updating term and becoming Follower.`);
                    this.becomeFollower(payload.term, true);
                }
                break;
            default:
                console.warn(`[${this.id}] Received unknown RPC type: ${type}`);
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
            console.warn(`[${this.id}] Attempted to become follower with an older term ${newTerm} than current ${this.currentTerm}. This shouldn't happen based on Figure 2 rules for term updates.`);

        }

        this.votesReceivedThisTerm.clear();
        if(persist) this.persistState();

        this.clearHeartbeatTimer();
        this.resetElectionTimer();

        if (oldState !== NodeState.Follower || this.currentTerm !== newTerm && newTerm > this.currentTerm) {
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

        this.peers.forEach(peer => { // Send RequestVote RPCs to all other servers [cite: 177]
            console.log(`[${this.id}] Sending RequestVote to ${peer.id} (${peer.address}) for term ${this.currentTerm}`);
            this.sendMessage(peer, message);
        });
        this.checkForElectionWin();
    }

    private becomeLeader(): void {
        if (this.nodeState !== NodeState.Candidate) {
            // This should only be called when a candidate wins an election
            console.warn(`[${this.id}] Tried to become leader from state ${NodeState[this.nodeState]}. Aborting.`);
            return;
        }
        this.clearElectionTimer();
        this.nodeState = NodeState.Leader;
        console.log(`[${this.id}] ****** Became LEADER for term ${this.currentTerm}! ******`);
        // TODO: (5.3) Initialize nextIndex and matchIndex for all followers
        // TODO: (8) Commit a no-op entry at the start of its term

        this.sendHeartbeats();
        this.startHeartbeatTimer();
    }

    private resetElectionTimer(): void {
        this.clearElectionTimer();
        const timeout = getRandomElectionTimeout(this.MIN_ELECTION_TIMEOUT_MS, this.MAX_ELECTION_TIMEOUT_MS); // [cite: 190]
        this.electionTimeoutId = setTimeout(() => {
            if (this.nodeState === NodeState.Follower || this.nodeState === NodeState.Candidate) { // Candidates also restart election if timeout [cite: 188]
                console.log(`[${this.id}] Election timeout reached (${timeout}ms). Current state: ${NodeState[this.nodeState]}. Starting new election.`);
                this.becomeCandidate();
            }
        }, timeout);
        // console.log(`[${this.id}] Election timer reset to ${timeout}ms.`);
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
        // console.log(`[${this.id}] Handling RequestVote from ${args.candidateId} for term ${args.term}`, args);

        if (args.term < this.currentTerm) {
            return { term: this.currentTerm, voteGranted: false };
        }

        let grantVote = false;

        const candidateLogIsUpToDate = this.isCandidateLogUpToDate(args.lastLogIndex, args.lastLogTerm);

        if ((this.votedFor === null || this.votedFor === args.candidateId) && candidateLogIsUpToDate) {
            this.votedFor = args.candidateId; // Grant vote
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
        // console.log(`[${this.id}] Handling AppendEntries from ${args.leaderId} for term ${args.term}`, args);

        if (args.term < this.currentTerm) {
            return { term: this.currentTerm, success: false };
        }

        if (this.nodeState === NodeState.Candidate && args.term === this.currentTerm) {
            console.log(`[${this.id}] Candidate received AppendEntries from valid leader ${args.leaderId} in term ${this.currentTerm}. Converting to Follower.`);
            this.becomeFollower(args.term, true)
        }

        if (this.nodeState === NodeState.Follower) {
            console.log(`[${this.id}] Follower received AppendEntries/Heartbeat from Leader ${args.leaderId} in term ${args.term}. Resetting election timer.`);
            this.resetElectionTimer();
        }

        // TODO: log consistency check:
        // 2. Reply false if log doesn’t contain an entry at prevLogIndex whose term matches prevLogTerm
        // For heartbeats (empty entries), this check might be skipped or prevLogIndex/Term could be special.
        // For now, heartbeats are always successful if term is okay.

        return { term: this.currentTerm, success: true };
    }


    private checkForElectionWin(): void {
        const numServers = this.peers.length + 1;
        const majority = Math.floor(numServers / 2) + 1;
        // console.log(`[${this.id}] Checking for election win. Votes: ${this.votesReceivedThisTerm.size}, Majority needed: ${majority}`);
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

    private sendHeartbeats(): void {
        const heartbeatArgs: AppendEntriesArgs = {
            term: this.currentTerm,
            leaderId: this.id,
        };
        const message: NetworkMessage = { type: 'appendEntries', senderId: this.id, payload: heartbeatArgs };
        this.peers.forEach(peer => {
            this.sendMessage(peer, message);
        });
    }

    private getLastLogIndex(): number {
        return this.log.length;
    }

    private getLastLogTerm(index?: number): number {
        const logIndex = index === undefined ? this.getLastLogIndex() : index;
        if (logIndex === 0 || this.log.length === 0) {
            return 0;
        }
        if (logIndex > this.log.length || logIndex < 1) return 0;
        return this.log[logIndex - 1].term;
    }

    private isCandidateLogUpToDate(candidateLastLogIndex: number, candidateLastLogTerm: number): boolean {
        const myLastLogIndex = this.getLastLogIndex();
        const myLastLogTerm = this.getLastLogTerm(myLastLogIndex);

        if (candidateLastLogTerm > myLastLogTerm) {
            return true;
        }
        if (candidateLastLogTerm < myLastLogTerm) {
            return false;
        }
        return candidateLastLogIndex >= myLastLogIndex;
    }

    public stop(): void {
        this.clearElectionTimer();
        this.clearHeartbeatTimer();
        this.udpServer.close(() => {
            console.log(`[${this.id}] UDP server closed.`);
        });
    }
}