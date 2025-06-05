export interface PeerInfo {
    id: string;
    host: string;
    port: number;
}


export interface LogEntry {
    term: number;
    command: any;
    type?:  'command' | 'config_change';
    configuration?: PeerInfo[];
}