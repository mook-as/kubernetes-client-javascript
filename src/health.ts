import fetch from 'node-fetch';
import { KubeConfig } from './config.js';

export class Health {
    public config: KubeConfig;

    public constructor(config: KubeConfig) {
        this.config = config;
    }

    public async readyz(opts: RequestInit): Promise<boolean> {
        return this.check('/readyz', opts);
    }

    public async livez(opts: RequestInit): Promise<boolean> {
        return this.check('/livez', opts);
    }

    private async healthz(opts: RequestInit): Promise<boolean> {
        return this.check('/healthz', opts);
    }

    private async check(path: string, opts: RequestInit): Promise<boolean> {
        const cluster = this.config.getCurrentCluster();
        if (!cluster) {
            throw new Error('No currently active cluster');
        }

        const requestURL = new URL(cluster.server + path);
        const requestInit = await this.config.applyToFetchOptions(opts);
        if (opts.signal) {
            requestInit.signal = opts.signal;
        }
        requestInit.method = 'GET';

        try {
            const response = await fetch(requestURL.toString(), requestInit);
            const status = response.status;
            if (status === 200) {
                return true;
            }
            if (status === 404) {
                if (path === '/healthz') {
                    // /livez/readyz return 404 and healthz also returns 404, let's consider it is live
                    return true;
                }
                return this.healthz(opts);
            }
            return false;
        } catch (err: any) {
            if (err.name === 'AbortError') {
                throw err;
            }
            throw new Error('Error occurred in health request');
        }
    }
}
