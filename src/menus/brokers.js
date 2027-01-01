import pkg from 'kafkajs';

const { ConfigResourceTypes } = pkg;
import { kafkaManager } from '../kafka/client.js';
import { ask, waitForEnter } from '../ui/prompt.js';
import { printTable } from '../ui/table.js';
import { c, error, printSection } from '../ui/terminal.js';

export async function brokersMenu() {
  printSection('3. Broker Information');

  try {
    const admin = kafkaManager.requireAdmin();
    const cluster = await admin.describeCluster();

    console.log(`Cluster ID   : ${c.cyan(cluster.clusterId || 'n/a')}`);
    console.log(`Controller   : ${c.green(`Broker ${cluster.controller}`)}`);
    console.log(`Total Brokers: ${c.bold(cluster.brokers.length)}\n`);

    const rows = cluster.brokers
      .slice()
      .sort((a, b) => a.nodeId - b.nodeId)
      .map((b) => ({
        nodeId: b.nodeId,
        host: b.host,
        port: b.port,
        rack: b.rack ?? '-',
        role: b.nodeId === cluster.controller ? 'Controller' : 'Broker',
      }));

    printTable(
      [
        { key: 'nodeId', label: 'ID', align: 'right' },
        { key: 'host', label: 'Host' },
        { key: 'port', label: 'Port', align: 'right' },
        { key: 'rack', label: 'Rack' },
        { key: 'role', label: 'Role' },
      ],
      rows
    );

    const inspect = await ask('\nInspect config for Broker ID (or Enter to go back)', '');
    if (inspect !== '') {
      const res = await admin.describeConfigs({
        includeSynonyms: false,
        resources: [{ type: ConfigResourceTypes.BROKER, name: String(inspect) }],
      });
      const entries = res.resources?.[0]?.configEntries ?? [];
      if (entries.length === 0) {
        console.log(c.dim('No config entries returned.'));
      } else {
        const filter = (await ask('Filter config key (optional)', '')).toLowerCase();
        const filtered = entries
          .filter((e) => !filter || e.configName.toLowerCase().includes(filter))
          .slice(0, 40)
          .map((e) => ({
            name: e.configName,
            value: e.isSensitive ? '********' : (e.configValue ?? ''),
            readOnly: e.readOnly ? 'yes' : 'no',
          }));
        printTable(
          [
            { key: 'name', label: 'Config Key', maxWidth: 42 },
            { key: 'value', label: 'Value', maxWidth: 32 },
            { key: 'readOnly', label: 'ReadOnly' },
          ],
          filtered
        );
      }
    }
  } catch (err) {
    error(err.message);
  }

  await waitForEnter();
}
