import {
  deleteConnection,
  getConnections,
  setDefaultConnection,
  upsertConnection,
} from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { ask, confirm, waitForEnter } from '../ui/prompt.js';
import { printTable } from '../ui/table.js';
import { c, error, info, printSection, success } from '../ui/terminal.js';
import { promptProfileDetails } from './connect.js';

function maskProfile(conn, defaultId) {
  return {
    default: conn.id === defaultId ? '★' : '',
    name: conn.name,
    brokers: conn.brokers.join(', '),
    clientId: conn.clientId,
    security: [conn.ssl ? 'SSL' : null, conn.sasl ? `SASL(${conn.sasl.mechanism})` : null].filter(Boolean).join('+') || 'PLAINTEXT',
  };
}

export async function connectionsMenu() {
  while (true) {
    printSection('2. Manage Connections');
    const { connections, defaultConnectionId } = await getConnections();

    if (connections.length === 0) {
      console.log(c.dim('No saved connection profiles yet.\n'));
    } else {
      const rows = connections.map((conn, i) => ({
        idx: i + 1,
        ...maskProfile(conn, defaultConnectionId),
      }));
      printTable(
        [
          { key: 'idx', label: '#', align: 'right' },
          { key: 'default', label: 'Def' },
          { key: 'name', label: 'Name' },
          { key: 'brokers', label: 'Brokers', maxWidth: 36 },
          { key: 'clientId', label: 'Client ID' },
          { key: 'security', label: 'Security' },
        ],
        rows
      );
      console.log('');
    }

    console.log('1. Add connection');
    console.log('2. Edit connection');
    console.log('3. Test connection');
    console.log('4. Set default connection');
    console.log('5. Delete connection');
    console.log('0. Back\n');

    const choice = await ask('Select option', '0');
    if (choice === '0') return;

    if (choice === '1') {
      const profile = await promptProfileDetails();
      await upsertConnection(profile);
      success(`Saved "${profile.name}".`);
      await waitForEnter();
      continue;
    }

    if (connections.length === 0) {
      error('No connections available.');
      await waitForEnter();
      continue;
    }

    const idxStr = await ask('Enter connection #');
    const target = connections[Number(idxStr) - 1];
    if (!target) {
      error('Invalid connection number.');
      await waitForEnter();
      continue;
    }

    if (choice === '2') {
      const updated = await promptProfileDetails(target);
      await upsertConnection(updated);
      success(`Updated "${updated.name}".`);
    } else if (choice === '3') {
      try {
        info(`Testing ${target.name} (${target.brokers.join(', ')})...`);
        const cluster = await kafkaManager.testConnection(target);
        success(`Reachable! Cluster ID: ${cluster.clusterId || 'n/a'} | Brokers: ${cluster.brokers.length}`);
      } catch (err) {
        error(`Test failed: ${err.message}`);
      }
    } else if (choice === '4') {
      await setDefaultConnection(target.id);
      success(`"${target.name}" is now the default connection.`);
    } else if (choice === '5') {
      if (await confirm(`Delete connection "${target.name}"?`, false)) {
        await deleteConnection(target.id);
        success(`Deleted "${target.name}".`);
      }
    }

    await waitForEnter();
  }
}

