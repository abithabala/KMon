import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { promptBottomConfirm, promptBottomInput } from '../ui/tui.js';
import { TopicMessageSession } from './messageViewer.js';

export function createTopicsPanel() {
  let topics = [];
  let selectedIdx = 0;
  let errorMsg = null;
  let viewMode = 'list'; // 'list' | 'detail' | 'messages'
  let detailTopic = null;
  let partitionRows = [];
  let scroll = 0;
  let settings = null;
  const msgSession = new TopicMessageSession();

  async function loadTopics() {
    errorMsg = null;
    try {
      const admin = kafkaManager.requireAdmin();
      settings = await getSettings();
      const names = await admin.listTopics();
      const filtered = settings.showInternalTopics ? names : names.filter((n) => !n.startsWith('__'));
      if (filtered.length === 0) {
        topics = [];
        return;
      }
      const meta = await admin.fetchTopicMetadata({ topics: filtered });
      topics = meta.topics
        .slice()
        .sort((a, b) => a.name.localeCompare(b.name))
        .map((t) => ({
          name: t.name,
          partitions: t.partitions.length,
          rf: t.partitions[0]?.replicas?.length ?? 0,
          underReplicated: t.partitions.filter((p) => p.isr.length < p.replicas.length).length,
        }));
      if (selectedIdx >= topics.length) selectedIdx = Math.max(0, topics.length - 1);
    } catch (err) {
      topics = [];
      errorMsg = err.message;
    }
  }

  async function openTopicDetail(topicName) {
    errorMsg = null;
    try {
      const admin = kafkaManager.requireAdmin();
      const [meta, offsets] = await Promise.all([
        admin.fetchTopicMetadata({ topics: [topicName] }),
        admin.fetchTopicOffsets(topicName),
      ]);
      const offsetMap = new Map(offsets.map((o) => [o.partition, o]));
      const topicMeta = meta.topics[0];
      partitionRows = (topicMeta?.partitions ?? [])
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
      detailTopic = topicName;
      viewMode = 'detail';
      scroll = 0;
    } catch (err) {
      errorMsg = err.message;
    }
  }

  async function openTopicMessages(topicName, ctx, tail = false) {
    settings = await getSettings();
    viewMode = 'messages';
    scroll = 0;
    if (tail) {
      await msgSession.startTail(topicName, { fromBeginning: false }, () => ctx.redraw());
    } else {
      await ctx.withLoader(`Loading messages from ${topicName}...`, () =>
        msgSession.peek(topicName, { fromBeginning: true }, () => ctx.redraw())
      );
    }
  }

  return {
    title: '☰ 4. Topics & Messages',
    getFooterHint: () => {
      if (viewMode === 'messages') {
        return msgSession.detailFocused
          ? '↑/↓ / PgUp/PgDn: Scroll Detail  j: JSON/Grouped  Enter/Esc/←: Back to Table'
          : '↑/↓: Row  Enter: Detail  j: JSON/Grouped  o: Sort  f: Filter  g: Offset  ←/Esc: Back';
      }
      if (viewMode === 'detail') {
        return 'm: View Messages  t: Live Tail  p: Add Partitions  ←/Esc: Back to List';
      }
      return '↑/↓: Select  Enter: Partitions  m: View Messages  c: Create  d: Delete  r: Refresh';
    },
    async onActivate() {
      viewMode = 'list';
      await loadTopics();
    },
    async onDeactivate() {
      await msgSession.stop();
    },
    render() {
      if (errorMsg) {
        return { lines: [c.red(`✖ ${errorMsg}`)], scroll: 0 };
      }

      if (viewMode === 'messages') {
        return { lines: msgSession.formatLines(settings), scroll };
      }

      if (viewMode === 'detail') {
        const lines = [
          c.bold(`Topic: ${detailTopic}`),
          '',
          ...formatTableLines(
            [
              { key: 'partition', label: 'Part', align: 'right' },
              { key: 'leader', label: 'Leader', align: 'right' },
              { key: 'replicas', label: 'Replicas' },
              { key: 'isr', label: 'ISR' },
              { key: 'low', label: 'Low', align: 'right' },
              { key: 'high', label: 'High', align: 'right' },
              { key: 'messages', label: 'Msgs', align: 'right' },
            ],
            partitionRows
          ),
          '',
          c.dim('Actions: [Enter/m] View Messages  [t] Live Tail  [p] Add Partitions  [←/Esc] Back'),
        ];
        return { lines, scroll };
      }

      const lines = [
        c.dim(`Showing ${topics.length} topic(s)`),
        '',
        ...formatTableLines(
          [
            { key: 'name', label: 'Topic Name', maxWidth: 42 },
            { key: 'partitions', label: 'Parts', align: 'right' },
            { key: 'rf', label: 'RF', align: 'right' },
            { key: 'underReplicated', label: 'Under-Repl', align: 'right' },
          ],
          topics,
          selectedIdx
        ),
        '',
        c.dim('Actions: [Enter] Partitions  [m] View Messages  [c] Create  [d] Delete  [r] Refresh'),
      ];
      return { lines, scroll: 0 };
    },
    async handleKey(key, ctx) {
      if (viewMode === 'messages') {
        if (key.name === 'enter') {
          msgSession.toggleDetailFocus();
          return true;
        }
        if (msgSession.detailFocused) {
          if (key.name === 'up') {
            msgSession.scrollJson(-1);
            return true;
          }
          if (key.name === 'down') {
            msgSession.scrollJson(1);
            return true;
          }
          if (key.name === 'left' || key.name === 'escape') {
            msgSession.detailFocused = false;
            return true;
          }
        }
        if (key.name === 'up') {
          msgSession.selectPrev();
          return true;
        }
        if (key.name === 'down') {
          msgSession.selectNext();
          return true;
        }
        if (key.name === '[' || key.name === 'pageup') {
          msgSession.scrollJson(-3);
          return true;
        }
        if (key.name === ']' || key.name === 'pagedown') {
          msgSession.scrollJson(3);
          return true;
        }
        if (key.name === 'j') {
          msgSession.toggleJsonMode();
          return true;
        }
        if (key.name === 'v') {
          msgSession.toggleLayoutMode();
          return true;
        }
        if (key.name === 'o') {
          msgSession.toggleSortDir();
          return true;
        }
        if (key.name === 'c') {
          msgSession.cycleSortBy();
          return true;
        }
        if (key.name === 't') {
          if (msgSession.tailing) {
            await msgSession.stop();
          } else {
            await msgSession.startTail(
              msgSession.topic,
              { fromBeginning: false, partition: msgSession.partitionFilter, filter: msgSession.filterText },
              () => ctx.redraw()
            );
          }
          return true;
        }
        if (key.name === 'r') {
          await msgSession.peek(
            msgSession.topic,
            {
              fromBeginning: true,
              partition: msgSession.partitionFilter,
              filter: msgSession.filterText,
              startOffset: msgSession.startOffset,
            },
            () => ctx.redraw()
          );
          return true;
        }
        if (key.name === 'g') {
          const raw = await promptBottomInput(
            'Start offset (number, or blank for earliest)',
            msgSession.startOffset !== null ? String(msgSession.startOffset) : ''
          );
          if (raw === null) return true;
          const startOffset = raw === '' ? null : Number(raw);
          await msgSession.peek(
            msgSession.topic,
            {
              fromBeginning: true,
              partition: msgSession.partitionFilter,
              filter: msgSession.filterText,
              startOffset: Number.isNaN(startOffset) ? null : startOffset,
            },
            () => ctx.redraw()
          );
          return true;
        }
        if (key.name === 'p') {
          const raw = await promptBottomInput(
            'Partition (number, or blank for all)',
            msgSession.partitionFilter !== null ? String(msgSession.partitionFilter) : ''
          );
          if (raw === null) return true;
          const partition = raw === '' ? null : Number(raw);
          await msgSession.peek(
            msgSession.topic,
            {
              fromBeginning: true,
              partition: Number.isNaN(partition) ? null : partition,
              filter: msgSession.filterText,
              startOffset: msgSession.startOffset,
            },
            () => ctx.redraw()
          );
          return true;
        }
        if (key.name === 'f') {
          const filter = await promptBottomInput('Filter (text, or key:/header:/value:)', msgSession.filterText);
          if (filter === null) return true;
          await msgSession.peek(
            msgSession.topic,
            {
              fromBeginning: true,
              partition: msgSession.partitionFilter,
              filter,
              startOffset: msgSession.startOffset,
            },
            () => ctx.redraw()
          );
          return true;
        }
        if (key.name === 's') {
          try {
            kafkaManager.requireWritable('Send message');
          } catch (err) {
            ctx.setToast(c.yellow(err.message));
            return true;
          }
          const keyStr = await promptBottomInput('Message key (optional)', '');
          if (keyStr === null) return true;
          const payload = await promptBottomInput('JSON payload', '{"hello":"kafka"}');
          if (payload === null) return true;
          if (payload) {
            try {
              const producer = await kafkaManager.getProducer();
              await producer.send({
                topic: msgSession.topic,
                messages: [{ ...(keyStr ? { key: keyStr } : {}), value: payload }],
              });
              ctx.setToast(c.green(`✔ Sent message to "${msgSession.topic}".`));
              if (!msgSession.tailing) {
                await msgSession.peek(
                  msgSession.topic,
                  { fromBeginning: true, partition: msgSession.partitionFilter, filter: msgSession.filterText },
                  () => ctx.redraw()
                );
              }
            } catch (err) {
              ctx.setToast(c.red(`✖ ${err.message}`));
            }
          }
          return true;
        }
        if (key.name === 'left' || key.name === 'escape') {
          await msgSession.stop();
          viewMode = 'detail';
          scroll = 0;
          return true;
        }
        return false;
      }

      if (viewMode === 'detail') {
        if (key.name === 'm' || key.name === 'enter') {
          await openTopicMessages(detailTopic, ctx, false);
          return true;
        }
        if (key.name === 't') {
          await openTopicMessages(detailTopic, ctx, true);
          return true;
        }
        if (key.name === 'p') {
          try {
            kafkaManager.requireWritable('Add partitions');
          } catch (err) {
            ctx.setToast(c.yellow(err.message));
            return true;
          }
          const raw = await promptBottomInput('New total partition count', String(partitionRows.length + 1));
          const count = Number(raw);
          if (count > partitionRows.length) {
            try {
              const admin = kafkaManager.requireAdmin();
              await admin.createPartitions({ topicPartitions: [{ topic: detailTopic, count }] });
              await openTopicDetail(detailTopic);
              ctx.setToast(c.green(`✔ Updated "${detailTopic}" to ${count} partitions.`));
            } catch (err) {
              ctx.setToast(c.red(`✖ ${err.message}`));
            }
          }
          return true;
        }
        if (key.name === 'left' || key.name === 'escape') {
          viewMode = 'list';
          scroll = 0;
          return true;
        }
        return false;
      }

      // List mode
      if (key.name === 'up' || key.name === 'k') {
        if (selectedIdx > 0) selectedIdx -= 1;
        return true;
      }
      if (key.name === 'down' || key.name === 'j') {
        if (selectedIdx < topics.length - 1) selectedIdx += 1;
        return true;
      }
      if (key.name === 'r') {
        await loadTopics();
        return true;
      }
      if (key.name === 'c') {
        try {
          kafkaManager.requireWritable('Create topic');
        } catch (err) {
          ctx.setToast(c.yellow(err.message));
          return true;
        }
        const name = await promptBottomInput('New topic name', '');
        if (!name) return true;
        const partsRaw = await promptBottomInput('Partitions', '1');
        if (partsRaw === null) return true;
        const rfRaw = await promptBottomInput('Replication factor', '1');
        if (rfRaw === null) return true;
        const parts = Number(partsRaw);
        const rf = Number(rfRaw);
        try {
          const admin = kafkaManager.requireAdmin();
          await admin.createTopics({ topics: [{ topic: name, numPartitions: parts, replicationFactor: rf }] });
          await loadTopics();
          ctx.setToast(c.green(`✔ Created topic "${name}".`));
        } catch (err) {
          ctx.setToast(c.red(`✖ ${err.message}`));
        }
        return true;
      }

      const target = topics[selectedIdx];
      if (!target) return false;

      if (key.name === 'enter') {
        await openTopicDetail(target.name);
        return true;
      }
      if (key.name === 'm') {
        await openTopicDetail(target.name);
        await openTopicMessages(target.name, ctx, false);
        return true;
      }
      if (key.name === 'd') {
        try {
          kafkaManager.requireWritable('Delete topic');
        } catch (err) {
          ctx.setToast(c.yellow(err.message));
          return true;
        }
        if (await promptBottomConfirm(`Delete topic "${target.name}"?`, false)) {
          try {
            const admin = kafkaManager.requireAdmin();
            await admin.deleteTopics({ topics: [target.name] });
            await loadTopics();
            ctx.setToast(c.yellow(`Deleted topic "${target.name}".`));
          } catch (err) {
            ctx.setToast(c.red(`✖ ${err.message}`));
          }
        }
        return true;
      }
      return false;
    },
  };
}

