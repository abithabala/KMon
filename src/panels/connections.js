import { deleteConnection, getConnections, setDefaultConnection, upsertConnection } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { promptBottomConfirm, promptBottomInput } from '../ui/tui.js';

export function createConnectionsPanel() {
  let connections = [];
  let defaultId = null;
  let selectedIdx = 0;

  async function refresh() {
    const res = await getConnections();
    connections = res.connections;
    defaultId = res.defaultConnectionId;
    if (selectedIdx >= connections.length) selectedIdx = Math.max(0, connections.length - 1);
  }

  async function promptProfile(existing = {}) {
    const name = await promptBottomInput('Profile name', existing.name || 'local');
    if (name === null) return null;
    const brokersRaw = await promptBottomInput(
      'Brokers (comma-separated)',
      existing.brokers ? existing.brokers.join(',') : 'localhost:9092'
    );
    if (brokersRaw === null) return null;
    const brokers = brokersRaw.split(',').map((b) => b.trim()).filter(Boolean);
    const clientId = await promptBottomInput('Client ID', existing.clientId || 'kmon-client');
    if (clientId === null) return null;
    const envRaw = await promptBottomInput(
      'Environment (local | dev | staging | prod)',
      existing.env || 'local'
    );
    if (envRaw === null) return null;
    const env = ['local', 'dev', 'staging', 'prod'].includes(envRaw) ? envRaw : 'local';
    const readOnly = await promptBottomConfirm(
      'Read-only mode (block writes/deletes)?',
      existing.readOnly ?? env === 'prod'
    );
    const ssl = await promptBottomConfirm('Enable SSL/TLS?', Boolean(existing.ssl));
    let sasl = null;
    if (await promptBottomConfirm('Configure SASL?', Boolean(existing.sasl))) {
      const mechanism = await promptBottomInput('SASL mechanism (plain|scram-sha-256|scram-sha-512)', existing.sasl?.mechanism || 'plain');
      if (mechanism === null) return null;
      const username = await promptBottomInput('SASL username', existing.sasl?.username || '');
      if (username === null) return null;
      const password = await promptBottomInput('SASL password', existing.sasl?.password || '');
      if (password === null) return null;
      sasl = { mechanism, username, password };
    }
    return { id: existing.id, name, brokers, clientId, env, readOnly, ssl, sasl };
  }

  return {
    title: '❖ 2. Manage Connections',
    getFooterHint: () => '↑/↓: Select  a: Add  e: Edit  t: Test  s: Set Default  d: Delete  ←/Esc: Menu',
    async onActivate() {
      await refresh();
    },
    render() {
      const lines = [];
      if (connections.length === 0) {
        lines.push(c.dim('No saved connection profiles. Press "a" to add one.'));
      } else {
        const rows = connections.map((conn) => ({
          def: conn.id === defaultId ? '★' : '',
          name: conn.name,
          env: (conn.env || 'local').toUpperCase(),
          mode: conn.readOnly ? 'RO' : 'RW',
          brokers: conn.brokers.join(', '),
          security: [conn.ssl ? 'SSL' : null, conn.sasl ? `SASL(${conn.sasl.mechanism})` : null].filter(Boolean).join('+') || 'PLAIN',
        }));
        lines.push(
          ...formatTableLines(
            [
              { key: 'def', label: 'Def' },
              { key: 'name', label: 'Name' },
              { key: 'env', label: 'Env' },
              { key: 'mode', label: 'Mode' },
              { key: 'brokers', label: 'Brokers', maxWidth: 28 },
              { key: 'security', label: 'Security' },
            ],
            rows,
            selectedIdx
          )
        );
      }
      lines.push('');
      lines.push(c.dim('Actions: [a] Add  [e] Edit  [t] Test  [s] Set Default  [d] Delete'));
      return { lines, scroll: 0 };
    },
    async handleKey(key, ctx) {
      if (key.name === 'up' || key.name === 'k') {
        if (selectedIdx > 0) selectedIdx -= 1;
        return true;
      }
      if (key.name === 'down' || key.name === 'j') {
        if (selectedIdx < connections.length - 1) selectedIdx += 1;
        return true;
      }
      if (key.name === 'a') {
        const profile = await promptProfile();
        if (!profile) return true;
        await upsertConnection(profile);
        await refresh();
        ctx.setToast(c.green(`✔ Saved "${profile.name}".`));
        return true;
      }
      const target = connections[selectedIdx];
      if (!target) return false;

      if (key.name === 'e') {
        const updated = await promptProfile(target);
        if (!updated) return true;
        await upsertConnection(updated);
        await refresh();
        ctx.setToast(c.green(`✔ Updated "${updated.name}".`));
        return true;
      }
      if (key.name === 't') {
        try {
          const cluster = await ctx.withLoader(`Testing ${target.name}...`, () =>
            kafkaManager.testConnection(target)
          );
          ctx.setToast(c.green(`✔ Reachable! Brokers: ${cluster.brokers.length}`));
        } catch (err) {
          ctx.setToast(c.red(`✖ Test failed: ${err.message}`));
        }
        return true;
      }
      if (key.name === 's') {
        await setDefaultConnection(target.id);
        await refresh();
        ctx.setToast(c.green(`✔ "${target.name}" set as default.`));
        return true;
      }
      if (key.name === 'd') {
        if (await promptBottomConfirm(`Delete "${target.name}"?`, false)) {
          await deleteConnection(target.id);
          await refresh();
          ctx.setToast(c.yellow(`Deleted "${target.name}".`));
        }
        return true;
      }
      return false;
    },
  };
}

