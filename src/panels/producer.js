import fs from 'node:fs/promises';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { promptBottomInput } from '../ui/tui.js';

export function createProducerPanel() {
  const history = [];
  let errorMsg = null;

  async function sendSingle(ctx) {
    const producer = await kafkaManager.getProducer();
    const topic = await promptBottomInput('Topic name', '');
    if (!topic) return;
    const key = await promptBottomInput('Message key (optional)', '');
    if (key === null) return;
    const partRaw = await promptBottomInput('Partition (optional, blank = auto)', '');
    if (partRaw === null) return;
    const value = await promptBottomInput('Message payload (text or JSON)', '');
    if (!value) return;

    const msg = {
      value,
      ...(key !== '' ? { key } : {}),
      ...(partRaw !== '' ? { partition: Number(partRaw) } : {}),
    };

    const res = await producer.send({ topic, messages: [msg] });
    const meta = res[0];
    history.unshift({
      time: new Date().toLocaleTimeString(),
      topic: meta.topicName,
      partition: meta.partition,
      offset: meta.baseOffset ?? 'n/a',
      preview: value.slice(0, 32),
    });
    if (history.length > 30) history.pop();
    ctx.setToast(c.green(`✔ Sent to ${meta.topicName} [P${meta.partition}, offset ${meta.baseOffset ?? 'n/a'}]`));
  }

  async function sendBatch(ctx) {
    const producer = await kafkaManager.getProducer();
    const topic = await promptBottomInput('Topic name', '');
    if (!topic) return;
    const filePath = await promptBottomInput('File path (one message per line)', '');
    if (!filePath) return;

    const raw = await fs.readFile(filePath, 'utf8');
    const lines = raw.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
    if (lines.length === 0) {
      ctx.setToast(c.yellow('File has no non-empty lines.'));
      return;
    }

    await producer.send({
      topic,
      messages: lines.map((line) => ({ value: line })),
    });
    history.unshift({
      time: new Date().toLocaleTimeString(),
      topic,
      partition: '*',
      offset: `${lines.length} msgs`,
      preview: `Batch: ${filePath}`,
    });
    ctx.setToast(c.green(`✔ Sent ${lines.length} message(s) to "${topic}".`));
  }

  return {
    title: '▲ 5. Producer',
    getFooterHint: () => 's: Send Message  b: Batch from File  ←/Esc: Menu',
    async onActivate() {
      errorMsg = null;
      try {
        kafkaManager.requireKafka();
      } catch (err) {
        errorMsg = err.message;
      }
    },
    render() {
      if (errorMsg) {
        return { lines: [c.red(`✖ ${errorMsg}`)], scroll: 0 };
      }

      const lines = [
        c.bold('Send Messages to Kafka'),
        c.dim('Press [s] to send a single message, or [b] to send lines from a file.'),
        '',
        c.bold('Recent Sent History (this session):'),
        ...formatTableLines(
          [
            { key: 'time', label: 'Time' },
            { key: 'topic', label: 'Topic', maxWidth: 24 },
            { key: 'partition', label: 'Part', align: 'right' },
            { key: 'offset', label: 'Offset', align: 'right' },
            { key: 'preview', label: 'Payload Preview', maxWidth: 30 },
          ],
          history
        ),
      ];
      return { lines, scroll: 0 };
    },
    async handleKey(key, ctx) {
      if (key.name === 's') {
        try {
          kafkaManager.requireWritable('Produce message');
          await sendSingle(ctx);
        } catch (err) {
          ctx.setToast(c.red(`✖ ${err.message}`));
        }
        return true;
      }
      if (key.name === 'b') {
        try {
          kafkaManager.requireWritable('Batch produce');
          await sendBatch(ctx);
        } catch (err) {
          ctx.setToast(c.red(`✖ ${err.message}`));
        }
        return true;
      }
      return false;
    },
  };
}

