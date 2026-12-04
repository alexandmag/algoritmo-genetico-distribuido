// Mostra o estado de cada nó do cluster: node scripts/status.js [--config cluster.json]
import { parseArgs } from 'node:util';
import { clusterStatus, loadConfig, printStatus } from './lib.js';

const { values } = parseArgs({ options: { config: { type: 'string', default: 'cluster.json' } } });
printStatus(await clusterStatus(loadConfig(values.config).nodes));
