import { getConnections, upsertConnection } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { ask, askRequired, confirm, waitForEnter } from '../ui/prompt.js';
import { c, error, info, printSection, success } from '../ui/terminal.js';

export async function promptProfileDetails(existing = {}) {
  const name = await askRequired('Profile name', existing.name || 'local');
  const brokersRaw = await askRequired(
    'Bootstrap brokers (comma-separated)',
    existing.brokers ? existing.brokers.join(',') : 'localhost:9092'
  );
  const brokers = brokersRaw
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);

  const clientId = await ask('Client ID', existing.clientId || 'kmon-client');
  const ssl = await confirm('Enable SSL/TLS?', Boolean(existing.ssl));
  const useSasl = await confirm('Configure SASL authentication?', Boolean(existing.sasl));

  let sasl = null;
  if (useSasl) {
    const mechanism = await ask('SASL mechanism (plain | scram-sha-256 | scram-sha-512)', existing.sasl?.mechanism || 'plain');
    const username = await askRequired('SASL username', existing.sasl?.username || '');
    const password = await askRequired('SASL password', existing.sasl?.password || '');
    sasl = { mechanism, username, password };
  }

  return {
    id: existing.id,
    name,
    brokers,
    clientId,
    ssl,
    sasl,
  };
}

export async function connectMenu() {
  printSection('1. Connect to Kafka');

  if (kafkaManager.isConnected()) {
    const st = kafkaManager.getStatus();
    info(`Currently connected to ${st.profileName || st.brokers.join(', ')} (${st.brokerCount} brokers).`);
    const action = await ask('Choose: [1] Switch/Reconnect  [2] Disconnect  [0] Back', '0');
    if (action === '0') return;
    if (action === '2') {
      await kafkaManager.disconnect();
      success('Disconnected from Kafka.');
      await waitForEnter();
      return;
    }
  }

  const { connections, defaultConnectionId } = await getConnections();

  if (connections.length > 0) {
    console.log('\nSaved connection profiles:');
    connections.forEach((conn, idx) => {
      const def = conn.id === defaultConnectionId ? c.green(' (default)') : '';
      console.log(`  ${c.cyan(idx + 1)}. ${conn.name} ${c.dim(`[${conn.brokers.join(', ')}]`)}${def}`);
    });
    console.log(`  ${c.cyan('q')}. Quick connect (enter brokers manually)`);
    console.log(`  ${c.cyan('0')}. Back\n`);

    const choice = await ask('Select profile or option', defaultConnectionId ? '1' : 'q');
    if (choice === '0') return;

    if (choice.toLowerCase() !== 'q') {
      const idx = Number(choice) - 1;
      const selected = connections[idx];
      if (!selected) {
        error('Invalid selection.');
        await waitForEnter();
        return;
      }

      try {
        info(`Connecting to ${selected.name} (${selected.brokers.join(', ')})...`);
        const cluster = await kafkaManager.connect(selected);
        success(`Connected! Cluster ID: ${cluster.clusterId || 'n/a'} | Brokers: ${cluster.brokers.length}`);
      } catch (err) {
        error(`Connection failed: ${err.message}`);
      }
      await waitForEnter();
      return;
    }
  }

  // Quick connect flow
  try {
    const profile = await promptProfileDetails({ name: 'quick-connect' });
    info(`Connecting to ${profile.brokers.join(', ')}...`);
    const cluster = await kafkaManager.connect(profile);
    success(`Connected! Cluster ID: ${cluster.clusterId || 'n/a'} | Brokers: ${cluster.brokers.length}`);

    if (await confirm('Save this connection profile?', true)) {
      await upsertConnection(profile);
      success(`Saved profile "${profile.name}".`);
    }
  } catch (err) {
    error(`Connection failed: ${err.message}`);
  }

  await waitForEnter();
}

