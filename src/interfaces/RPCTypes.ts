import { LogEntry } from "./LogEntry.js";
import { ClientRequest, ClientReply } from "./ClientTypes.js";

export interface RequestVoteArgs {
    term: number;
    candidateId: string;
    lastLogIndex: number;
    lastLogTerm: number;
}

export interface RequestVoteReply {
    term: number;
    voteGranted: boolean;
}

export interface AppendEntriesArgs {
    term: number;
    leaderId: string;
    prevLogIndex: number;
    prevLogTerm: number;
    entries: LogEntry[];
    leaderCommit: number;
}

export interface AppendEntriesReply {
    term: number;
    success: boolean;
    conflictTerm?: number;
    conflictIndex?: number;
}

export type RPCMessageType =
    | 'requestVote'
    | 'requestVoteReply'
    | 'appendEntries'
    | 'appendEntriesReply'
    | 'clientRequest'
    | 'clientReply';


export interface NetworkMessage {
    type: RPCMessageType;
    senderId: string;
    targetClientId?: string;
    payload:
        | RequestVoteArgs
        | RequestVoteReply
        | AppendEntriesArgs
        | AppendEntriesReply
        | ClientRequest
        | ClientReply;
}
