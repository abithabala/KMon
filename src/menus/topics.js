import pkg from 'kafkajs';

const { ConfigResourceTypes } = pkg;
import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { ask, askNumber, askRequired, confirm, waitForEnter } from '../ui/prompt.js';
import { printTable } from '../ui/table.js';
import { c, error, info, printSection, success } from '../ui/terminal.js';

const INTERNAL_PREFIX = '__';

async function fetchTopicsSummary(admin, showInternal) {
  const names = await admin.listTopics();
  const filtered = showInternal ? names : names.filter((n) => !n.startsWith(INTERNAL_PREFIX));
  if (filtered.length === 0) return [];

  const meta = await admin.fetchTopicMetadata({ topics: filtered });
  return meta.topics
    .slice()
    .sort((a, b) => a.name.localeCompare(b.name))
    .map((t) => {
      const partitions = t.partitions.length;
      const rf = t.partitions[0]?.replicas?.length ?? 0;
      const underReplicated = t.partitions.filter((p) => p.isr.length < p.replicas.length).length;
      return {
        name: t.name,
        partitions,
        rf,
        underReplicated,
        internal: t.name.startsWith(INTERNAL_PREFIX) ? 'yes' : 'no',
      };
    });
}

async function inspectTopicPartitions(admin) {
  const topic = await askRequired('Topic name');
  const [meta, offsets] = await Promise.all([
    admin.fetchTopicMetadata({ topics: [topic] }),
    admin.fetchTopicOffsets(topic),
  ]);

  const offsetMap = new Map(offsets.map((o) => [o.partition, o]));
  const topicMeta = meta.topics[0];
  if (!topicMeta) {
    error(`Topic "${topic}" not found.`);
    return;
  }

  const rows = topicMeta.partitions
    .slice()
    .sort((a, b) => a.partitionId - b.partitionId)
    .map((p) => {
      const off = offsetMap.get(p.partitionId);
      const low = off ? BigInt(off.low) : 0n;
      const high = off ? BigInt(off.high) : 0n;
      const count = high >= low ? high - low : 0n;
      return {
        partition: p.partitionId,
        leader: p.leader,
        replicas: p.replicas.join(','),
        isr: p.isr.join(','),
        low: low.toString(),
        high: high.toString(),
        messages: count.toString(),
      };
    });

  printTable(
    [
      { key: 'partition', label: 'Part', align: 'right' },
      { key: 'leader', label: 'Leader', align: 'right' },
      { key: 'replicas', label: 'Replicas' },
      { key: 'isr', label: 'ISR' },
      { key: 'low', label: 'Low Offset', align: 'right' },
      { key: 'high', label: 'High Offset', align: 'right' },
      { key: 'messages', label: 'Messages', align: 'right' },
    ],
    rows
  );
}

export async function topicsMenu() {
  while (true) {
    printSection('4. Topic Management');
    let admin;
    try {
      admin = kafkaManager.requireAdmin();
    } catch (err) {
      error(err.message);
      await waitForEnter();
      return;
    }

    console.log('1. List all topics');
    console.log('2. Inspect topic partitions & offsets');
    console.log('3. Create topic');
    console.log('4. Add partitions to topic');
    console.log('5. View topic configs');
    console.log('6. Delete topic');
    console.log('0. Back\n');

    const choice = await ask('Select option', '1');
    if (choice === '0') return;

    try {
      if (choice === '1') {
        const settings = await getSettings();
        const rows = await fetchTopicsSummary(admin, settings.showInternalTopics);
        info(`Showing ${rows.length} topic(s) (internal topics: ${settings.showInternalTopics ? 'shown' : 'hidden'}).`);
        printTable(
          [
            { key: 'name', label: 'Topic Name', maxWidth: 44 },
            { key: 'partitions', label: 'Partitions', align: 'right' },
            { key: 'rf', label: 'Repl Factor', align: 'right' },
            { key: 'underReplicated', label: 'Under-Repl', align: 'right' },
            { key: 'internal', label: 'Internal' },
          ],
          rows
        );
      } else if (choice === '2') {
        await inspectTopicPartitions(admin);
      } else if (choice === '3') {
        const topic = await askRequired('New topic name');
        const numPartitions = await askNumber('Number of partitions', 1, { min: 1 });
        const replicationFactor = await askNumber('Replication factor', 1, { min: 1 });
        await admin.createTopics({
          topics: [{ topic, numPartitions, replicationFactor }],
        });
        success(`Topic "${topic}" created.`);
      } else if (choice === '4') {
        const topic = await askRequired('Topic name');
        const count = await askNumber('New total partition count', 2, { min: 1 });
        await admin.createPartitions({
          topicPartitions: [{ topic, count }],
        });
        success(`Topic "${topic}" updated to ${count} partitions.`);
      } else if (choice === '5') {
        const topic = await askRequired('Topic name');
        const res = await admin.describeConfigs({
          includeSynonyms: false,
          resources: [{ type: ConfigResourceTypes.TOPIC, name: topic }],
        });
        const entries = (res.resources?.[0]?.configEntries ?? []).map((e) => ({
          name: e.configName,
          value: e.configValue ?? '',
          isDefault: e.isDefault ? 'yes' : 'no',
        }));
        printTable(
          [
            { key: 'name', label: 'Config Key', maxWidth: 42 },
            { key: 'value', label: 'Value', maxWidth: 32 },
            { key: 'isDefault', label: 'Default' },
          ],
          entries
        );
      } else if (choice === '6') {
        const topic = await askRequired('Topic name to DELETE');
        const typed = await ask(`Type "${topic}" to confirm deletion`);
        if (typed === topic && (await confirm(`Permanently delete topic "${topic}"?`, false))) {
          await admin.deleteTopics({ topics: [topic] });
          success(`Topic "${topic}" deleted.`);
        } else {
          console.log(c.dim('Deletion cancelled.'));
        }
      }
    } catch (err) {
      error(`Operation failed: ${err.message}`);
    }

    await waitForEnter();
  }
}
