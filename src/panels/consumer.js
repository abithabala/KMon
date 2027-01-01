import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { promptBottomInput } from '../ui/tui.js';
import { TopicMessageSession } from './messageViewer.js';

export function createConsumerPanel() {
  let topics = [];
  let selectedIdx = 0;
  let errorMsg = null;
  let viewingTopic = null;
  let scroll = 0;
  let settings = null;
  const session = new TopicMessageSession();

  async function loadTopics() {
    errorMsg = null;
    try {
      const admin = kafkaManager.requireAdmin();
      settings = await getSettings();
      const names = await admin.listTopics();
      topics = (settings.showInternalTopics ? names : names.filter((n) => !n.startsWith('__')))
        .sort((a, b) => a.localeCompare(b))
        .map((name) => ({ name }));
      if (selectedIdx >= topics.length) selectedIdx = Math.max(0, topics.length - 1);
    } catch (err) {
      topics = [];
      errorMsg = err.message;
    }
  }

  return {
    title: '▼ 6. Consumer (View Messages)',
    getFooterHint: () =>
      viewingTopic
        ? session.detailFocused
          ? '↑/↓ / PgUp/PgDn: Scroll Detail  j: JSON/Grouped  Enter/Esc/←: Back to Table'
          : '↑/↓: Row  Enter: Detail  j: JSON/Grouped  o: Sort  f: Filter  g: Offset  ←/Esc: Topics'
        : '↑/↓: Select Topic  Enter: Peek Messages  t: Live Tail  r: Refresh  ←/Esc: Menu',
    async onActivate() {
      viewingTopic = null;
      await loadTopics();
    },
    async onDeactivate() {
      await session.stop();
    },
    render() {
      if (errorMsg) {
        return { lines: [c.red(`✖ ${errorMsg}`)], scroll: 0 };
      }

      if (viewingTopic) {
        return { lines: session.formatLines(settings), scroll };
      }

      const lines = [
        c.bold('Select a Topic to Consume Messages:'),
        '',
        ...formatTableLines(
          [{ key: 'name', label: 'Topic Name', maxWidth: 56 }],
          topics,
          selectedIdx
        ),
        '',
        c.dim('Actions: [Enter] Peek Earliest  [t] Live Tail  [r] Refresh'),
      ];
      return { lines, scroll: 0 };
    },
    async handleKey(key, ctx) {
      if (viewingTopic) {
        if (key.name === 'enter') {
          session.toggleDetailFocus();
          return true;
        }
        if (session.detailFocused) {
          if (key.name === 'up') {
            session.scrollJson(-1);
            return true;
          }
          if (key.name === 'down') {
            session.scrollJson(1);
            return true;
          }
          if (key.name === 'left' || key.name === 'escape') {
            session.detailFocused = false;
            return true;
          }
        }
        if (key.name === 'up') {
          session.selectPrev();
          return true;
        }
        if (key.name === 'down') {
          session.selectNext();
          return true;
        }
        if (key.name === '[' || key.name === 'pageup') {
          session.scrollJson(-3);
          return true;
        }
        if (key.name === ']' || key.name === 'pagedown') {
          session.scrollJson(3);
          return true;
        }
        if (key.name === 'j') {
          session.toggleJsonMode();
          return true;
        }
        if (key.name === 'v') {
          session.toggleLayoutMode();
          return true;
        }
        if (key.name === 'o') {
          session.toggleSortDir();
          return true;
        }
        if (key.name === 'c') {
          session.cycleSortBy();
          return true;
        }
        if (key.name === 't') {
          if (session.tailing) {
            await session.stop();
          } else {
            await session.startTail(
              viewingTopic,
              { fromBeginning: false, partition: session.partitionFilter, filter: session.filterText },
              () => ctx.redraw()
            );
          }
          return true;
        }
        if (key.name === 'r') {
          await session.peek(
            viewingTopic,
            {
              fromBeginning: true,
              partition: session.partitionFilter,
              filter: session.filterText,
              startOffset: session.startOffset,
            },
            () => ctx.redraw()
          );
          return true;
        }
        if (key.name === 'g') {
          const raw = await promptBottomInput(
            'Start offset (number, or blank for earliest)',
            session.startOffset !== null ? String(session.startOffset) : ''
          );
          if (raw === null) return true;
          const startOffset = raw === '' ? null : Number(raw);
          await session.peek(
            viewingTopic,
            {
              fromBeginning: true,
              partition: session.partitionFilter,
              filter: session.filterText,
              startOffset: Number.isNaN(startOffset) ? null : startOffset,
            },
            () => ctx.redraw()
          );
          return true;
        }
        if (key.name === 'p') {
          const raw = await promptBottomInput(
            'Partition (number, or blank for all)',
            session.partitionFilter !== null ? String(session.partitionFilter) : ''
          );
          if (raw === null) return true;
          const partition = raw === '' ? null : Number(raw);
          await session.peek(
            viewingTopic,
            {
              fromBeginning: true,
              partition: Number.isNaN(partition) ? null : partition,
              filter: session.filterText,
              startOffset: session.startOffset,
            },
            () => ctx.redraw()
          );
          return true;
        }
        if (key.name === 'f') {
          const filter = await promptBottomInput('Filter (text, or key:/header:/value:)', session.filterText);
          if (filter === null) return true;
          await session.peek(
            viewingTopic,
            {
              fromBeginning: true,
              partition: session.partitionFilter,
              filter,
              startOffset: session.startOffset,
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
                topic: viewingTopic,
                messages: [{ ...(keyStr ? { key: keyStr } : {}), value: payload }],
              });
              ctx.setToast(c.green(`✔ Sent message to "${viewingTopic}".`));
              if (!session.tailing) {
                await session.peek(
                  viewingTopic,
                  { fromBeginning: true, partition: session.partitionFilter, filter: session.filterText },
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
          await session.stop();
          viewingTopic = null;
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
        if (selectedIdx < topics.length - 1) selectedIdx += 1;
        return true;
      }
      if (key.name === 'r') {
        await loadTopics();
        return true;
      }

      const target = topics[selectedIdx];
      if (!target) return false;

      if (key.name === 'enter') {
        viewingTopic = target.name;
        scroll = 0;
        await ctx.withLoader(`Loading messages from ${viewingTopic}...`, () =>
          session.peek(viewingTopic, { fromBeginning: true }, () => ctx.redraw())
        );
        return true;
      }
      if (key.name === 't') {
        viewingTopic = target.name;
        scroll = 0;
        await session.startTail(viewingTopic, { fromBeginning: false }, () => ctx.redraw());
        return true;
      }
      return false;
    },
  };
}

