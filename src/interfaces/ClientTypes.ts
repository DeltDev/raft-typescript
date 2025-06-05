export type KvStoreCommandType = 'set' | 'get' | 'del' | 'strln' | 'append' | 'ping' | 'quit' | 'addNode' | 'removeNode';

export interface KvStoreCommand {
    operation: KvStoreCommandType;
    key?: string;
    value?: string;
}

export interface ClientCommandRequestPayload {
    clientId: string;
    requestId: string;
    command: KvStoreCommand;
}

export interface ClientReadRequestPayload {
    clientId: string;
    requestId: string;
    query: KvStoreCommand;
}

export interface ClientRequest {
    type: 'command' | 'read';
    payload: ClientCommandRequestPayload | ClientReadRequestPayload;
}

export interface ClientReply {
    originalRequestId?: string;
    success: boolean;
    data?: any;
    error?: string;
    leaderHint?: string;
    processedBy?: string;
}