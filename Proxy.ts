import fs from 'fs';
import path from 'path';
import os from 'os';
import readline from 'readline';
import { spawn, ChildProcess } from 'child_process';
import { pipeline } from 'stream';
import { promisify } from 'util';

const pipelineAsync = promisify(pipeline);

interface PortConfig {
    protocols: ('tcp' | 'udp')[];
    listen_port: number;
    forward_to_port: number;
}

interface ProxySettings {
    ipv4_host: string;
    tinymapper_path: string;
    tinymapper_log_level: number;
    debug: boolean;
}

interface ProxyConfig {
    ports: { [key: string]: PortConfig };
    settings: ProxySettings;
}

interface TinyMapperProcess {
    process: ChildProcess;
    protocols: string[];
    listen_port: number;
    forward_to_port: number;
}

class ProxyManager {
    private configPath: string;
    private config: ProxyConfig;
    private activeProcesses: Map<string, TinyMapperProcess[]>;
    private tinymapperPath: string;

    constructor() {
        if (process.getuid && process.getuid() !== 0) {
            this.logError('This script must be run as root to bind to privileged ports.');
            this.logError('Please run: sudo bun proxy.ts');
            process.exit(1);
        }

        this.configPath = path.join(os.homedir(), '.ipv6-proxy-config.json');
        this.activeProcesses = new Map();
        this.tinymapperPath = '';
        this.config = this.loadConfig();

        this.initializeTinyMapper().then(() => {
            this.setupCLI();
            this.startAllPorts();
        }).catch(err => {
            this.logError(`Failed to initialize tinymapper: ${err.message}`);
            process.exit(1);
        });
    }

    private logInfo(message: string, prefix?: string): void {
        const timestamp = new Date().toISOString().substring(11, 19);
        const prefixStr = prefix ? `[${prefix}] ` : '';
        console.log(`${timestamp} INFO ${prefixStr}${message}`);
    }

    private logDebug(message: string, prefix?: string): void {
        if (!this.config.settings.debug) return;
        const timestamp = new Date().toISOString().substring(11, 19);
        const prefixStr = prefix ? `[${prefix}] ` : '';
        console.log(`${timestamp} DEBUG ${prefixStr}${message}`);
    }

    private logError(message: string, prefix?: string): void {
        const timestamp = new Date().toISOString().substring(11, 19);
        const prefixStr = prefix ? `[${prefix}] ` : '';
        console.error(`${timestamp} ERROR ${prefixStr}${message}`);
    }

    private async initializeTinyMapper(): Promise<void> {
        if (this.config.settings.tinymapper_path && fs.existsSync(this.config.settings.tinymapper_path)) {
            this.tinymapperPath = this.config.settings.tinymapper_path;
            this.logDebug(`Using existing tinymapper at: ${this.tinymapperPath}`);
            return;
        }

        const commonPaths = [
            '/usr/local/bin/tinymapper_arm',
            '/usr/bin/tinymapper_arm',
            './tinymapper_arm',
            path.join(os.homedir(), 'tinymapper_arm'),
            '/opt/tinymapper_arm'
        ];

        for (const tryPath of commonPaths) {
            if (fs.existsSync(tryPath)) {
                this.tinymapperPath = tryPath;
                this.config.settings.tinymapper_path = tryPath;
                this.saveConfig();
                this.logDebug(`Found tinymapper at: ${this.tinymapperPath}`);
                return;
            }
        }

            console.log(`Tinymapper not found:
Manual installation steps:
1. Download: wget https://github.com/wangyu-/tinyPortMapper/releases/latest/download/tinymapper_binaries.tar.gz
2. Extract: tar -xzf tinymapper_binaries.tar.gz
3. Find ARM binary: ls -la | grep -E "(arm|aarch64)"
4. Copy to system: sudo cp <arm_binary> /usr/local/bin/tinymapper_arm
5. Set permissions: sudo chmod +x /usr/local/bin/tinymapper_arm
6. Run this script again
`);
        throw new Error("Tinymapper not found. Cannot continue.")
    }

    private loadConfig(): ProxyConfig {
        let config: ProxyConfig = {
            ports: {},
            settings: {
                ipv4_host: '127.0.0.1',
                tinymapper_path: '',
                tinymapper_log_level: 4,
                debug: false
            }
        };
        
        try {
            if (fs.existsSync(this.configPath)) {
                const data = fs.readFileSync(this.configPath, 'utf8');
                const loadedConfig = JSON.parse(data);
                
                config = {
                    ports: loadedConfig.ports || {},
                    settings: {
                        ipv4_host: loadedConfig.settings?.ipv4_host || '127.0.0.1',
                        tinymapper_path: loadedConfig.settings?.tinymapper_path || '',
                        tinymapper_log_level: loadedConfig.settings?.tinymapper_log_level || loadedConfig.settings?.log_level || 4,
                        debug: loadedConfig.settings?.debug || false
                    }
                };
            }
        } catch (err: any) {
            console.warn(`Error loading config: ${err.message}`);
        }

        return config;
    }

    private saveConfig(): boolean {
        try {
            fs.writeFileSync(this.configPath, JSON.stringify(this.config, null, 2));
            return true;
        } catch (err: any) {
            this.logError(`Error saving config: ${err.message}`);
            return false;
        }
    }

    public async addPort(listenPort: number, forwardToPort: number, protocols: ('tcp' | 'udp')[] = ['tcp', 'udp']): Promise<boolean> {
        if (listenPort < 1 || listenPort > 65535 || forwardToPort < 1 || forwardToPort > 65535) {
            this.logError('Port numbers must be between 1 and 65535');
            return false;
        }

        const validProtocols = protocols.filter(p => ['tcp', 'udp'].includes(p));
        if (validProtocols.length === 0) {
            this.logError('No valid protocols specified (must be: tcp, udp)');
            return false;
        }

        const portKey = `${listenPort}:${forwardToPort}`;

        if (this.config.ports[portKey]) {
            console.log(`Port mapping ${listenPort} -> ${forwardToPort} already exists, updating...`);
            this.stopPortForward(portKey);
        }

        this.config.ports[portKey] = {
            listen_port: listenPort,
            forward_to_port: forwardToPort,
            protocols: validProtocols
        };

        if (this.saveConfig()) {
            this.logInfo(`Added port mapping ${listenPort} -> ${forwardToPort} (${validProtocols.join(', ')})`);
            
            const success = await this.startPortForward(portKey);
            if (success) {
                this.logInfo(`Port ${listenPort} is now forwarding to ${forwardToPort}`);
                return true;
            } else {
                this.logError(`Failed to start port ${listenPort}`);
                delete this.config.ports[portKey];
                this.saveConfig();
                return false;
            }
        }
        return false;
    }

    public removePortForward(portKey: string): boolean {
        if (!this.config.ports[portKey]) {
            this.logError(`Port mapping ${portKey} not found`);
            return false;
        }

        this.stopPortForward(portKey);
        delete this.config.ports[portKey];

        if (this.saveConfig()) {
            const [listen, forward] = portKey.split(':');
            this.logInfo(`Removed port mapping ${listen} -> ${forward}`);
            return true;
        }
        return false;
    }

    public listPorts(): void {
        const portKeys = Object.keys(this.config.ports);
        if (portKeys.length === 0) {
            console.log('No ports configured');
            return;
        }

        console.log();
        console.log(`${'Listen'.padEnd(8)} ${'Forward'.padEnd(8)} ${'Protocols'.padEnd(12)} ${'Status'}`);
        console.log('━'.repeat(38));

        portKeys.forEach(portKey => {
            const config = this.config.ports[portKey];
            const active = this.activeProcesses.has(portKey);
            const [listen, forward] = portKey.split(':');
            
            const statusText = active ? 'Active' : 'Inactive';

            console.log(
                `${listen.padEnd(8)} ` +
                `${forward.padEnd(8)} ` +
                `${config.protocols.join(',').padEnd(12)} ` +
                `${statusText}`
            );
        });
        console.log();
    }

    private findPortKey(listenPort: string, forwardToPort?: string): string | null {
        if (forwardToPort) {
            return `${listenPort}:${forwardToPort}`;
        }

        const matchingKeys = Object.keys(this.config.ports).filter(key => {
            const [listen] = key.split(':');
            return listen === listenPort;
        });

        if (matchingKeys.length === 0) {
            this.logError(`No port mapping found for listen port ${listenPort}`);
            return null;
        }

        if (matchingKeys.length > 1) {
            this.logError(`Multiple mappings found for listen port ${listenPort}. Specify forward-to port:`);
            matchingKeys.forEach(key => {
                const [listen, forward] = key.split(':');
                console.log(`  ${listen} -> ${forward}`);
            });
            return null;
        }

        return matchingKeys[0];
    }

    private async startPortForward(portKey: string): Promise<boolean> {
        const portConfig = this.config.ports[portKey];
        if (!portConfig) {
            return false;
        }

        this.stopPortForward(portKey);

        const processes: TinyMapperProcess[] = [];
        let success = false;

        for (const protocol of portConfig.protocols) {
            try {
                const process = await this.createTinyMapperProcess(
                    portConfig.listen_port,
                    portConfig.forward_to_port,
                    protocol
                );

                if (process) {
                    processes.push({
                        process,
                        protocols: [protocol],
                        listen_port: portConfig.listen_port,
                        forward_to_port: portConfig.forward_to_port
                    });
                    success = true;
                    this.logDebug(`${protocol.toUpperCase()} forwarding started: [::]:${portConfig.listen_port} -> ${this.config.settings.ipv4_host}:${portConfig.forward_to_port}`);
                } else {
                    this.logError(`Failed to start ${protocol.toUpperCase()} forwarding for port ${portConfig.listen_port}`);
                }
            } catch (err: any) {
                this.logError(`Failed to start ${protocol.toUpperCase()} forwarding: ${err.message}`);
            }
        }

        if (success) {
            this.activeProcesses.set(portKey, processes);
        } else {
            processes.forEach(proc => proc.process.kill('SIGTERM'));
        }

        return success;
    }

    private async createTinyMapperProcess(listenPort: number, targetPort: number, protocol: 'tcp' | 'udp'): Promise<ChildProcess | null> {
        return new Promise((resolve) => {
            const args = [
                '-l', `[::]:${listenPort}`,
                '-r', `${this.config.settings.ipv4_host}:${targetPort}`,
                protocol === 'tcp' ? '-t' : '-u',
                '--log-level', this.config.settings.tinymapper_log_level.toString()
            ];

            this.logDebug(`Starting: ${this.tinymapperPath} ${args.join(' ')}`);

            const process = spawn(this.tinymapperPath, args, {
                stdio: ['ignore', 'pipe', 'pipe']
            });

            let resolved = false;
            const timeout = setTimeout(() => {
                if (!resolved) {
                    resolved = true;
                    resolve(process);
                }
            }, 2000);

            process.on('spawn', () => {
                if (!resolved) {
                    resolved = true;
                    clearTimeout(timeout);
                    resolve(process);
                }
            });

            process.on('error', (err) => {
                this.logError(`tinymapper process error: ${err.message}`);
                if (!resolved) {
                    resolved = true;
                    clearTimeout(timeout);
                    resolve(null);
                }
            });

            process.on('exit', (code, signal) => {
                this.logDebug(`tinymapper process exited (${protocol}:${listenPort}) - code: ${code}, signal: ${signal}`);
            });

            process.stdout?.on('data', (data) => {
                const output = data.toString().trim();
                if (output && output.includes('connection')) {
                    this.logInfo(output, `tinymapper-${protocol}:${listenPort}`);
                } else if (output && this.config.settings.debug) {
                    this.logDebug(output, `tinymapper-${protocol}:${listenPort}`);
                }
            });

            process.stderr?.on('data', (data) => {
                const output = data.toString().trim();
                if (output && this.config.settings.debug) {
                    this.logDebug(output, `tinymapper-${protocol}:${listenPort}`);
                }
            });
        });
    }

    private stopPortForward(portKey: string): void {
        const processes = this.activeProcesses.get(portKey);
        if (!processes) return;

        processes.forEach(proc => {
            try {
                proc.process.kill('SIGTERM');
                setTimeout(() => {
                    if (!proc.process.killed) {
                        proc.process.kill('SIGKILL');
                    }
                }, 1000);
            } catch (err: any) {
                this.logDebug(`Error stopping process: ${err.message}`);
            }
        });

        this.activeProcesses.delete(portKey);
    }

    private async startAllPorts(): Promise<void> {
        const portKeys = Object.keys(this.config.ports);
        if (portKeys.length === 0) {
            this.logInfo('No ports to start');
            return;
        }

        this.logInfo(`Starting ${portKeys.length} port mapping(s)...`);
        for (const portKey of portKeys) {
            await this.startPortForward(portKey);
        }
    }

    private stopAllPorts(): void {
        const activePortKeys = Array.from(this.activeProcesses.keys());
        if (activePortKeys.length === 0) return;

        this.logInfo(`Stopping ${activePortKeys.length} active port mapping(s)...`);
        activePortKeys.forEach(portKey => {
            this.stopPortForward(portKey);
        });
    }

    private setupCLI(): void {
        const rl = readline.createInterface({
            input: process.stdin,
            output: process.stdout,
            prompt: `proxy> `
        });

        console.log(`IPv6 to IPv4 Proxy Manager (tinymapper-powered)`);
        console.log(`Type "help" for available commands`);
        rl.prompt();

        rl.on('line', async (line: string) => {
            const args = line.trim().split(/\s+/);
            const command = args[0].toLowerCase();

            try {
                switch (command) {
                    case 'help': case 'h':
                        this.showHelp();
                        break;
                    case 'add': case 'a':
                        await this.handleAdd(args.slice(1));
                        break;
                    case 'remove': case 'rm': case 'r': case 'd':
                        this.handleRemove(args.slice(1));
                        break;
                    case 'list': case 'ls': case 'l':
                        this.listPorts();
                        break;
                    case 'status': case 's':
                        this.showStatus();
                        break;
                    case 'config':
                        this.handleConfig(args.slice(1));
                        break;
                    case 'path':
                        console.log(`Config path: ${this.configPath}`);
                        break;
                    case 'reload':
                        await this.reloadConfig();
                        break;
                    case 'quit': case 'exit': case 'q':
                        this.shutdown();
                        rl.close();
                        return;
                    case '':
                        break;
                    default:
                        this.logError(`Unknown command: ${command}. Type "help" for available commands.`);
                }
            } catch (err: any) {
                this.logError(`Command failed: ${err.message}`);
            }
            rl.prompt();
        });

        rl.on('close', () => this.shutdown());
    }

    private async handleAdd(args: string[]): Promise<void> {
        if (args.length < 2) {
            console.log('Usage: add <listen_port> <forward_to_port> [tcp] [udp]');
            return;
        }

        const listenPort = parseInt(args[0]);
        const forwardToPort = parseInt(args[1]);
        const protocols = args.slice(2).length > 0 ? args.slice(2) as ('tcp' | 'udp')[] : ['tcp', 'udp'];

        await this.addPort(listenPort, forwardToPort, protocols);
    }

    private handleRemove(args: string[]): void {
        if (args.length < 1) {
            console.log('Usage: remove <listen_port> [forward_to_port]');
            return;
        }

        const portKey = this.findPortKey(args[0], args[1]);
        if (portKey) {
            this.removePortForward(portKey);
        }
    }

    private handleConfig(args: string[]): void {
        if (args[0] === 'show') {
            console.log(JSON.stringify(this.config, null, 2));
        } else if (args[0] === 'set' && args[1] && args[2]) {
            const key = args[1] as keyof ProxySettings;
            let value: any = args[2];
            
            if (key === 'debug') {
                value = value.toLowerCase() === 'true' || value === '1';
            } else if (!isNaN(Number(value))) {
                value = parseInt(value);
            }
            
            if (key in this.config.settings) {
                (this.config.settings as any)[key] = value;
                this.saveConfig();
                this.logInfo(`Set ${key} = ${value}`);
            } else {
                this.logError(`Unknown configuration key: ${key}`);
            }
        } else {
            console.log('Usage: config <show|set> [key] [value]');
            console.log('Available keys: ipv4_host, tinymapper_log_level, debug');
        }
    }

    private showStatus(): void {
        const totalPorts = Object.keys(this.config.ports).length;
        const activePorts = this.activeProcesses.size;

        console.log(`Proxy Manager Status:`);
        console.log(`  Total: ${totalPorts}, Active: ${activePorts}`);
        console.log(`  Target: ${this.config.settings.ipv4_host}, Debug: ${this.config.settings.debug ? 'ON' : 'OFF'}`);

        if (activePorts > 0) {
            console.log(`Active mappings:`);
            for (const [portKey, processes] of this.activeProcesses.entries()) {
                const [listen, forward] = portKey.split(':');
                const protocols = processes.map(p => p.protocols[0]).join(',');
                console.log(`  ${listen} -> ${forward} (${protocols})`);
            }
        }
    }

    private async reloadConfig(): Promise<void> {
        this.logInfo('Reloading configuration...');
        this.stopAllPorts();
        this.config = this.loadConfig();
        await this.startAllPorts();
        this.logInfo('Configuration reloaded');
    }

    private showHelp(): void {
        console.log(`
Available commands:
  add <listen> <forward> [protocols]  - Add port mapping
  remove <listen> [forward]           - Remove port mapping
  list                                - List port mappings (table)
  status                              - Show manager status
  config show/set                     - Configuration management
  reload                              - Reload configuration
  quit                                - Exit program

Examples:
  add 1080 80 tcp        - Forward IPv6:1080 to IPv4:80 (TCP only)
  remove 1080            - Remove port 1080 mapping
  config set debug true  - Enable debug logging
        `);
    }

    public shutdown(): void {
        this.logInfo('Shutting down...');
        this.stopAllPorts();
        setTimeout(() => process.exit(0), 2000);
    }
}

process.on('SIGINT', () => {
    if (global.proxyManager) {
        global.proxyManager.shutdown();
    } else {
        process.exit(0);
    }
});

process.on('SIGTERM', () => {
    if (global.proxyManager) {
        global.proxyManager.shutdown();
    } else {
        process.exit(0);
    }
});

declare global {
    namespace NodeJS {
        interface Global {
            proxyManager: ProxyManager;
        }
    }
}

global.proxyManager = new ProxyManager();