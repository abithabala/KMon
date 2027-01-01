import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { waitForEnter, withRawKeypress } from '../ui/prompt.js';
import { printTable } from '../ui/table.js';
import { c, clearScreen, error, printHeader, printSection } from '../ui/terminal.js';

async function collectSnapshot(admin, showInternal) {
  const [cluster, topicNames, groupsRes] = await Promise.all([
    admin.describeCluster(),
    admin.listTopics(),
    admin.listGroups(),
  ]);

  const visibleTopics = showInternal ? topicNames : topicNames.filter((t) => !t.startsWith('__'));
  let totalPartitions = 0;
  let underReplicated = 0;

  if (visibleTopics.length > 0) {
    const meta = await admin.fetchTopicMetadata({ topics: visibleTopics });
    for (const t of meta.topics) {
      totalPartitions += t.partitions.length;
      underReplicated += t.partitions.filter((p) => p.isr.length < p.replicas.length).length;
    }
  }

  return {
    clusterId: cluster.clusterId || 'n/a',
    controller: cluster.controller,
    brokers: cluster.brokers,
    topicCount: visibleTopics.length,
    totalPartitions,
    underReplicated,
    groupCount: groupsRes.groups.length,
    groups: groupsRes.groups.slice(0, 10),
  };
}

export async function monitoringMenu() {
  let admin;
  try {
    admin = kafkaManager.requireAdmin();
  } catch (err) {
    printSection('8. Monitoring');
    error(err.message);
    await waitForEnter();
    return;
  }

  const settings = await getSettings();

  await withRawKeypress(async ({ isStopped, waitStop }) => {
    while (!isStopped()) {
      clearScreen();
      printHeader(kafkaManager.getStatus());
      printSection('8. Live Cluster Monitoring');
      console.log(c.dim(`Refreshing every ${settings.monitorIntervalMs / 1000}s — press q or Esc to return\n`));

      try {
        const snap = await collectSnapshot(admin, settings.showInternalTopics);
        console.log(`Updated At          : ${c.cyan(new Date().toLocaleTimeString())}`);
        console.log(`Cluster ID          : ${snap.clusterId}`);
        console.log(`Controller Broker   : ${snap.controller}`);
        console.log(`Online Brokers      : ${c.green(snap.brokers.length)}`);
        console.log(`Topics              : ${snap.topicCount}`);
        console.log(`Total Partitions    : ${snap.totalPartitions}`);
        console.log(
          `Under-Replicated    : ${snap.underReplicated > 0 ? c.red(snap.underReplicated) : c.green('0')}`
        );
        console.log(`Consumer Groups     : ${snap.groupCount}\n`);

        printTable(
          [
            { key: 'nodeId', label: 'Broker ID', align: 'right' },
            { key: 'host', label: 'Host' },
            { key: 'port', label: 'Port', align: 'right' },
            { key: 'rack', label: 'Rack' },
          ],
          snap.brokers.map((b) => ({
            nodeId: b.nodeId,
            host: b.host,
            port: b.port,
            rack: b.rack ?? '-',
          }))
        );
      } catch (err) {
        error(`Monitor poll failed: ${err.message}`);
      }

      await Promise.race([
        new Promise((resolve) => setTimeout(resolve, settings.monitorIntervalMs)),
        waitStop(),
      ]);
    }
  });
}

