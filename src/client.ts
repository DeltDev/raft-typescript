import net from 'net';
import readline from 'readline';
import { ClientCommandRequestPayload, ClientReply, ClientRequest, KvStoreCommand, KvStoreCommandType } from './interfaces/ClientTypes.js';
import { NetworkMessage } from './interfaces/RPCTypes.js';

const LENGTH_HEADER_SIZE = 4;

interface RaftNodeTarget {
    id?: string;
    host: string;
    port: number;
}

class RaftApiClient {
    private clientId: string;
    private currentRequestIdNum: number;
    private targetNode: RaftNodeTarget;
    private socket: net.Socket | null = null;
    private dataBuffer: Buffer = Buffer.alloc(0);
    private pendingReplies: Map<string, { resolve: (reply: ClientReply) => void, reject: (err: Error) => void }> = new Map();
    private connectionPromise: Promise<net.Socket> | null = null;


    constructor(clientId: string, targetHost: string, targetPort: number, targetNodeId?: string) {
        this.clientId = clientId;
        this.currentRequestIdNum = 0;
        this.targetNode = { id: targetNodeId, host: targetHost, port: targetPort };
    }

    private async connectIfNotConnected(): Promise<net.Socket> {
        if (this.socket && !this.socket.destroyed && this.socket.writable) {
            return this.socket;
        }
        if (this.connectionPromise) {
            return this.connectionPromise;
        }

        this.connectionPromise = new Promise((resolve, reject) => {
            console.log(`[Client-${this.clientId}] Connecting to ${this.targetNode.host}:${this.targetNode.port}...`);
            const newSocket = new net.Socket();

            const onError = (err: Error) => {
                console.error(`[Client-${this.clientId}] Connection error:`, err.message);
                newSocket.destroy();
                this.socket = null;
                this.connectionPromise = null;
                this.pendingReplies.forEach(p => p.reject(new Error(`Connection error: ${err.message}`)));
                this.pendingReplies.clear();
                reject(err);
            };

            newSocket.connect(this.targetNode.port, this.targetNode.host, () => {
                console.log(`[Client-${this.clientId}] Connected to ${this.targetNode.host}:${this.targetNode.port}.`);
                this.socket = newSocket;
                this.connectionPromise = null;
                resolve(newSocket);
            });

            newSocket.on('data', (data) => this.handleData(data));
            newSocket.on('error', onError);
            newSocket.on('close', () => {
                console.log(`[Client-${this.clientId}] Connection closed.`);
                if (this.socket === newSocket) this.socket = null;
                this.connectionPromise = null;
                this.pendingReplies.forEach(p => p.reject(new Error('Connection closed.')));
                this.pendingReplies.clear();
            });
            newSocket.on('end', () => {
                console.log(`[Client-${this.clientId}] Connection ended by server.`);
                if (this.socket === newSocket) this.socket = null;
                this.connectionPromise = null;
                this.pendingReplies.forEach(p => p.reject(new Error('Connection ended by server.')));
                this.pendingReplies.clear();
            });
        });
        return this.connectionPromise;
    }

    private handleData(data: Buffer): void {
        this.dataBuffer = Buffer.concat([this.dataBuffer, data]);
        while (this.dataBuffer.length >= LENGTH_HEADER_SIZE) {
            const messageLength = this.dataBuffer.readUInt32BE(0);
            if (this.dataBuffer.length >= LENGTH_HEADER_SIZE + messageLength) {
                const messageJson = this.dataBuffer.subarray(LENGTH_HEADER_SIZE, LENGTH_HEADER_SIZE + messageLength).toString('utf-8');
                this.dataBuffer = this.dataBuffer.subarray(LENGTH_HEADER_SIZE + messageLength);
                try {
                    const networkMessage: NetworkMessage = JSON.parse(messageJson);
                    if (networkMessage.type === 'clientReply' && networkMessage.targetClientId === this.clientId) {
                        const reply = networkMessage.payload as ClientReply;
                        // console.log(`[Client-${this.clientId}] Received reply for ReqID ${reply.originalRequestId}:`, reply);
                        const pending = this.pendingReplies.get(reply.originalRequestId || "");
                        if (pending) {
                            if (reply.success) {
                                pending.resolve(reply);
                            } else {
                                pending.reject(new Error(reply.error || `Command failed on server (processed by ${reply.processedBy}). Leader hint: ${reply.leaderHint}`));
                            }
                            this.pendingReplies.delete(reply.originalRequestId || "");
                        }
                    }
                } catch (error) {
                    console.error(`[Client-${this.clientId}] Failed to parse server message: ${messageJson}`, error);
                }
            } else {
                break;
            }
        }
    }

    private generateRequestId(): string {
        this.currentRequestIdNum++;
        return `req-${this.clientId}-${this.currentRequestIdNum}-${Date.now()}`;
    }

    public async sendCommand(command: KvStoreCommand): Promise<ClientReply> {
        const socket = await this.connectIfNotConnected();
        const requestId = this.generateRequestId();

        const clientCommandPayload: ClientCommandRequestPayload = {
            clientId: this.clientId,
            requestId: requestId,
            command: command
        };
        const request: ClientRequest = { type: 'command', payload: clientCommandPayload };
        const networkMessage: NetworkMessage = { type: 'clientRequest', senderId: this.clientId, payload: request };

        const messageJson = JSON.stringify(networkMessage);
        const messageBuffer = Buffer.from(messageJson, 'utf-8');
        const lengthBuffer = Buffer.alloc(LENGTH_HEADER_SIZE);
        lengthBuffer.writeUInt32BE(messageBuffer.length, 0);
        const finalBuffer = Buffer.concat([lengthBuffer, messageBuffer]);

        console.log(`[Client-${this.clientId}] Sending command (ReqID: ${requestId}): ${command.operation} ${command.key || ''} ${command.value || ''}`);
        socket.write(finalBuffer);

        return new Promise((resolve, reject) => {
            this.pendingReplies.set(requestId, { resolve, reject });
            setTimeout(() => {
                if (this.pendingReplies.has(requestId)) {
                    this.pendingReplies.get(requestId)?.reject(new Error(`Timeout waiting for reply to ReqID ${requestId}`));
                    this.pendingReplies.delete(requestId);
                }
            }, 10000);
        });
    }

    public close(): void {
        if (this.socket && !this.socket.destroyed) {
            this.socket.end(() => { /* console.log(`[Client-${this.clientId}] Connection gracefully closed by client.`); */ });
            this.socket.destroy();
        }
        this.socket = null;
    }

    public getClientId(): string {
        return this.clientId;
    }
}

async function runCli() {
    const targetHostArg = process.argv[2];
    const targetPortArg = process.argv[3];

    if (!targetHostArg || !targetPortArg) {
        console.error("Usage: npm run client <targetHost> <targetPort>");
        console.error("Example: npm run client localhost 12345");
        process.exit(1);
    }
    const targetPort = parseInt(targetPortArg, 10);
    if (isNaN(targetPort)) {
        console.error("Invalid target port provided.");
        process.exit(1);
    }

    const clientId = `cli-${Math.random().toString(36).substring(2, 9)}`;
    const apiClient = new RaftApiClient(clientId, targetHostArg, targetPort);

    const rl = readline.createInterface({
        input: process.stdin,
        output: process.stdout,
        prompt: `${targetHostArg}:${targetPort}> `
    });

    rl.prompt();

    rl.on('line', async (line) => {
        const parts = line.trim().split(/\s+/);
        const op = parts[0]?.toLowerCase() as KvStoreCommandType;
        const key = parts[1];
        const value = parts.slice(2).join(' ');

        let command: KvStoreCommand | null = null;

        try {
            switch (op) {
                case 'ping':
                    command = { operation: 'ping' };
                    break;
                case 'set':
                    if (!key || value === undefined) { console.log("Usage: set <key> <value>"); break; }
                    command = { operation: 'set', key, value };
                    break;
                case 'get':
                    if (!key) { console.log("Usage: get <key>"); break; }
                    command = { operation: 'get', key };
                    break;
                case 'del':
                    if (!key) { console.log("Usage: del <key>"); break; }
                    command = { operation: 'del', key };
                    break;
                case 'strln':
                    if (!key) { console.log("Usage: strln <key>"); break; }
                    command = { operation: 'strln', key };
                    break;
                case 'append':
                    if (!key || value === undefined) { console.log("Usage: append <key> <value>"); break; }
                    command = { operation: 'append', key, value };
                    break;
                case 'addnode':
                    if (!key || value === undefined) { console.log("Usage: append <key> <value>"); break; }
                    command = { operation: 'addnode', key, value };
                    break;
                case 'removenode':
                    if (!key || value === undefined) { console.log("Usage: append <key> <value>"); break; }
                    command = { operation: 'removenode', key, value };
                    break;
                case 'quit':
                    rl.close();
                    return;
                default:
                    console.log(`Unknown command: ${op}. Available: ping, get, set, strln, del, append, addnode, removenode, quit`);
            }

            if (command) {
                const reply = await apiClient.sendCommand(command);
                if (reply.success) {
                    console.log(reply.data !== undefined ? reply.data : "OK");
                } else {
                    console.error(`Error: ${reply.error || 'Unknown error'}`);
                    if (reply.leaderHint) console.log(`Leader hint: ${reply.leaderHint}`);
                }
            }
        } catch (e: any) {
            console.error('CLI Error:', e.message);
        }
        rl.prompt();
    });

    rl.on('close', () => {
        console.log('Exiting Raft CLI client.');
        apiClient.close();
        process.exit(0);
    });
}

runCli();
