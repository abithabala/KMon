import { getConnections, upsertConnection } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { promptBottomConfirm, promptBottomInput } from '../ui/tui.js';

export function createConnectPanel() {
  let connections = [];
  let defaultId = null;
  let selectedIdx = 0;
  let busy = false;

  async function refresh() {
    const res = await getConnections();
    connections = res.connections;
    defaultId = res.defaultConnectionId;
    if (selectedIdx >= connections.length) selectedIdx = Math.max(0, connections.length - 1);
  }

  async function quickConnect(ctx) {
    const name = await promptBottomInput('Profile name', 'local');
    if (name === null) return;
    const brokersRaw = await promptBottomInput('Bootstrap brokers (comma-separated)', 'localhost:9092');
    if (brokersRaw === null) return;
    const brokers = brokersRaw.split(',').map((b) => b.trim()).filter(Boolean);
    if (brokers.length === 0) return;
    const clientId = await promptBottomInput('Client ID', 'kmon-client');
    if (clientId === null) return;
    const envRaw = await promptBottomInput('Environment (local | dev | staging | prod)', 'local');
    if (envRaw === null) return;
    const env = ['local', 'dev', 'staging', 'prod'].includes(envRaw) ? envRaw : 'local';
    const readOnly = await promptBottomConfirm('Read-only mode (block writes/deletes)?', env === 'prod');
    const ssl = await promptBottomConfirm('Enable SSL/TLS?', false);
    let sasl = null;
    if (await promptBottomConfirm('Configure SASL?', false)) {
      const mechanism = await promptBottomInput('SASL mechanism (plain|scram-sha-256|scram-sha-512)', 'plain');
      if (mechanism === null) return;
      const username = await promptBottomInput('SASL username', '');
      if (username === null) return;
      const password = await promptBottomInput('SASL password', '');
      if (password === null) return;
      sasl = { mechanism, username, password };
    }

    const profile = { name, brokers, clientId, env, readOnly, ssl, sasl };
    busy = true;
    ctx.setToast(c.cyan(`Connecting to ${brokers.join(', ')}...`));
    ctx.redraw();

    try {
      const cluster = await ctx.withLoader(`Connecting to ${brokers.join(', ')}...`, () =>
        kafkaManager.connect(profile)
      );
      ctx.setToast(c.green(`✔ Connected! Brokers: ${cluster.brokers.length}`));
      if (await promptBottomConfirm('Save this connection profile?', true)) {
        await upsertConnection(profile);
        await refresh();
      }
    } catch (err) {
      ctx.setToast(c.red(`✖ Connection failed: ${err.message}`));
    } finally {
      busy = false;
      ctx.redraw();
    }
  }

  return {
    title: '◉ 1. Connect to Kafka',
    getFooterHint: () => '↑/↓: Select Profile  Enter: Connect  n: Quick Connect  d: Disconnect  ←/Esc: Menu',
    async onActivate() {
      await refresh();
    },
    render() {
      const lines = [];
      const st = kafkaManager.getStatus();

      if (st.connected) {
        lines.push(c.green(`● Currently connected to "${st.profileName || st.brokers.join(', ')}"`));
        lines.push(c.dim(`  Cluster ID: ${st.clusterId || 'n/a'} | Brokers: ${st.brokerCount}`));
      } else {
        lines.push(c.yellow('○ Not connected to any Kafka cluster.'));
      }
      lines.push('');

      if (busy) {
        lines.push(c.cyan('⟳ Connecting...'));
        lines.push('');
      }

      lines.push(c.bold('Saved Profiles:'));
      if (connections.length === 0) {
        lines.push(c.dim('  No saved profiles. Press "n" for Quick Connect.'));
      } else {
        const rows = connections.map((conn) => ({
          def: conn.id === defaultId ? '★' : '',
          name: conn.name,
          brokers: conn.brokers.join(', '),
          security: [conn.ssl ? 'SSL' : null, conn.sasl ? 'SASL' : null].filter(Boolean).join('+') || 'PLAIN',
        }));
        lines.push(
          ...formatTableLines(
            [
              { key: 'def', label: 'Def' },
              { key: 'name', label: 'Name' },
              { key: 'brokers', label: 'Brokers', maxWidth: 36 },
              { key: 'security', label: 'Security' },
            ],
            rows,
            selectedIdx
          )
        );
      }

      lines.push('');
      lines.push(c.dim('Actions: [Enter] Connect selected  [n] Quick Connect  [d] Disconnect'));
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
      if (key.name === 'n') {
        await quickConnect(ctx);
        return true;
      }
      if (key.name === 'd') {
        await kafkaManager.disconnect();
        ctx.setToast(c.yellow('Disconnected from Kafka.'));
        return true;
      }
      if (key.name === 'enter') {
        const target = connections[selectedIdx];
        if (!target) {
          await quickConnect(ctx);
          return true;
        }
        busy = true;
        ctx.setToast(c.cyan(`Connecting to ${target.name}...`));
        ctx.redraw();
        try {
          const cluster = await ctx.withLoader(`Connecting to ${target.name}...`, () =>
            kafkaManager.connect(target)
          );
          ctx.setToast(c.green(`✔ Connected to ${target.name} (${cluster.brokers.length} brokers)`));
        } catch (err) {
          ctx.setToast(c.red(`✖ Failed: ${err.message}`));
        } finally {
          busy = false;
        }
        return true;
      }
      return false;
    },
  };
}

