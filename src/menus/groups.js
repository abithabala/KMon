import { kafkaManager } from '../kafka/client.js';
import { ask, askRequired, confirm, waitForEnter } from '../ui/prompt.js';
import { printTable } from '../ui/table.js';
import { c, error, info, printSection, success } from '../ui/terminal.js';

async function inspectGroupLag(admin, groupId) {
  const [descRes, committedTopics] = await Promise.all([
    admin.describeGroups([groupId]),
    admin.fetchOffsets({ groupId }),
  ]);

  const group = descRes.groups?.[0];
  if (!group) {
    error(`Group "${groupId}" not found.`);
    return;
  }

  console.log(`\nGroup ID : ${c.cyan(group.groupId)}`);
  console.log(`State    : ${c.bold(group.state)}`);
  console.log(`Protocol : ${group.protocolType || '-'} (${group.protocol || '-'})`);
  console.log(`Members  : ${group.members.length}\n`);

  if (group.members.length > 0) {
    printTable(
      [
        { key: 'memberId', label: 'Member ID', maxWidth: 32 },
        { key: 'clientId', label: 'Client ID' },
        { key: 'clientHost', label: 'Host' },
      ],
      group.members.map((m) => ({
        memberId: m.memberId,
        clientId: m.clientId,
        clientHost: m.clientHost,
      }))
    );
    console.log('');
  }

  if (committedTopics.length === 0) {
    console.log(c.dim('No committed offsets found for this group.'));
    return;
  }

  const lagRows = [];
  for (const t of committedTopics) {
    const topicOffsets = await admin.fetchTopicOffsets(t.topic);
    const highMap = new Map(topicOffsets.map((o) => [o.partition, BigInt(o.high)]));

    for (const p of t.partitions) {
      const committed = BigInt(p.offset);
      const high = highMap.get(p.partition) ?? 0n;
      const lag = committed >= 0n && high >= committed ? high - committed : 0n;
      lagRows.push({
        topic: t.topic,
        partition: p.partition,
        committed: committed < 0n ? '-' : committed.toString(),
        high: high.toString(),
        lag: lag.toString(),
      });
    }
  }

  printTable(
    [
      { key: 'topic', label: 'Topic', maxWidth: 34 },
      { key: 'partition', label: 'Part', align: 'right' },
      { key: 'committed', label: 'Committed', align: 'right' },
      { key: 'high', label: 'Log End', align: 'right' },
      { key: 'lag', label: 'Lag', align: 'right' },
    ],
    lagRows
  );
}

export async function groupsMenu() {
  while (true) {
    printSection('7. Consumer Groups');
    let admin;
    try {
      admin = kafkaManager.requireAdmin();
    } catch (err) {
      error(err.message);
      await waitForEnter();
      return;
    }

    console.log('1. List consumer groups');
    console.log('2. Inspect group & lag');
    console.log('3. Reset group offsets (earliest / latest)');
    console.log('4. Delete consumer group');
    console.log('0. Back\n');

    const choice = await ask('Select option', '1');
    if (choice === '0') return;

    try {
      if (choice === '1') {
        const res = await admin.listGroups();
        const rows = res.groups
          .slice()
          .sort((a, b) => a.groupId.localeCompare(b.groupId))
          .map((g) => ({
            groupId: g.groupId,
            protocolType: g.protocolType || '-',
          }));
        info(`Found ${rows.length} consumer group(s).`);
        printTable(
          [
            { key: 'groupId', label: 'Group ID', maxWidth: 50 },
            { key: 'protocolType', label: 'Protocol Type' },
          ],
          rows
        );
      } else if (choice === '2') {
        const groupId = await askRequired('Group ID');
        await inspectGroupLag(admin, groupId);
      } else if (choice === '3') {
        const groupId = await askRequired('Group ID (must be inactive/empty)');
        const topic = await askRequired('Topic name');
        const pos = await ask('Reset to [1] earliest or [2] latest', '1');
        const earliest = pos !== '2';
        if (await confirm(`Reset offsets for "${groupId}" on "${topic}" to ${earliest ? 'earliest' : 'latest'}?`, false)) {
          await admin.resetOffsets({ groupId, topic, earliest });
          success(`Offsets reset for "${groupId}" on "${topic}".`);
        }
      } else if (choice === '4') {
        const groupId = await askRequired('Group ID to DELETE');
        if (await confirm(`Delete consumer group "${groupId}"?`, false)) {
          await admin.deleteGroups([groupId]);
          success(`Deleted consumer group "${groupId}".`);
        }
      }
    } catch (err) {
      error(`Operation failed: ${err.message}`);
    }

    await waitForEnter();
  }
}

