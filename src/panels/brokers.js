import pkg from 'kafkajs';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';

const { ConfigResourceTypes } = pkg;

export function createBrokersPanel() {
  let cluster = null;
  let errorMsg = null;
  let selectedIdx = 0;
  let brokerConfigs = null;
  let scroll = 0;

  async function load() {
    errorMsg = null;
    brokerConfigs = null;
    try {
      const admin = kafkaManager.requireAdmin();
      cluster = await admin.describeCluster();
      cluster.brokers.sort((a, b) => a.nodeId - b.nodeId);
      if (selectedIdx >= cluster.brokers.length) selectedIdx = Math.max(0, cluster.brokers.length - 1);
    } catch (err) {
      cluster = null;
      errorMsg = err.message;
    }
  }

  async function loadConfigs(nodeId) {
    try {
      const admin = kafkaManager.requireAdmin();
      const res = await admin.describeConfigs({
        includeSynonyms: false,
        resources: [{ type: ConfigResourceTypes.BROKER, name: String(nodeId) }],
      });
      brokerConfigs = {
        nodeId,
        entries: (res.resources?.[0]?.configEntries ?? []).slice(0, 60),
      };
      scroll = 0;
    } catch (err) {
      errorMsg = err.message;
    }
  }

  return {
    title: '⛁ 3. Broker Information',
    getFooterHint: () =>
      brokerConfigs
        ? '↑/↓: Scroll Configs  ←/Esc: Back to Brokers'
        : '↑/↓: Select Broker  Enter: View Configs  r: Refresh  ←/Esc: Menu',
    async onActivate(ctx) {
      await ctx.withLoader('Loading broker metadata...', () => load());
    },
    render() {
      if (errorMsg) {
        return { lines: [c.red(`✖ ${errorMsg}`)], scroll: 0 };
      }
      if (!cluster) {
        return { lines: [c.dim('Loading broker information...')], scroll: 0 };
      }

      if (brokerConfigs) {
        const lines = [
          c.bold(`Broker ${brokerConfigs.nodeId} Configuration (top 60)`),
          '',
          ...formatTableLines(
            [
              { key: 'name', label: 'Config Key', maxWidth: 40 },
              { key: 'value', label: 'Value', maxWidth: 32 },
              { key: 'readOnly', label: 'ReadOnly' },
            ],
            brokerConfigs.entries.map((e) => ({
              name: e.configName,
              value: e.isSensitive ? '********' : (e.configValue ?? ''),
              readOnly: e.readOnly ? 'yes' : 'no',
            }))
          ),
        ];
        return { lines, scroll };
      }

      const lines = [
        `Cluster ID   : ${c.cyan(cluster.clusterId || 'n/a')}`,
        `Controller   : ${c.green(`Broker ${cluster.controller}`)}`,
        `Total Brokers: ${c.bold(cluster.brokers.length)}`,
        '',
        ...formatTableLines(
          [
            { key: 'nodeId', label: 'ID', align: 'right' },
            { key: 'host', label: 'Host' },
            { key: 'port', label: 'Port', align: 'right' },
            { key: 'rack', label: 'Rack' },
            { key: 'role', label: 'Role' },
          ],
          cluster.brokers.map((b) => ({
            nodeId: b.nodeId,
            host: b.host,
            port: b.port,
            rack: b.rack ?? '-',
            role: b.nodeId === cluster.controller ? 'Controller' : 'Broker',
          })),
          selectedIdx
        ),
        '',
        c.dim('Press [Enter] on a broker to inspect its configuration, [r] to refresh.'),
      ];
      return { lines, scroll: 0 };
    },
    async handleKey(key) {
      if (brokerConfigs) {
        if (key.name === 'up' || key.name === 'k') {
          scroll = Math.max(0, scroll - 1);
          return true;
        }
        if (key.name === 'down' || key.name === 'j') {
          scroll += 1;
          return true;
        }
        if (key.name === 'left' || key.name === 'escape') {
          brokerConfigs = null;
          scroll = 0;
          return true;
        }
        return false;
      }

      if (key.name === 'up' || key.name === 'k') {
        if (selectedIdx > 0) selectedIdx -= 1;
        return true;
      }
      if (key.name === 'down' || key.name === 'j') {
        if (cluster && selectedIdx < cluster.brokers.length - 1) selectedIdx += 1;
        return true;
      }
      if (key.name === 'r') {
        await load();
        return true;
      }
      if (key.name === 'enter' && cluster?.brokers[selectedIdx]) {
        await loadConfigs(cluster.brokers[selectedIdx].nodeId);
        return true;
      }
      return false;
    },
  };
}

