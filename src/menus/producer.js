import fs from 'node:fs/promises';
import { kafkaManager } from '../kafka/client.js';
import { ask, askRequired, waitForEnter } from '../ui/prompt.js';
import { c, error, info, printSection, success } from '../ui/terminal.js';

function parseHeaders(raw) {
  if (!raw.trim()) return undefined;
  const headers = {};
  for (const pair of raw.split(',')) {
    const idx = pair.indexOf('=');
    if (idx > 0) {
      headers[pair.slice(0, idx).trim()] = pair.slice(idx + 1).trim();
    }
  }
  return Object.keys(headers).length > 0 ? headers : undefined;
}

export async function producerMenu() {
  while (true) {
    printSection('5. Producer');
    let producer;
    try {
      producer = await kafkaManager.getProducer();
    } catch (err) {
      error(err.message);
      await waitForEnter();
      return;
    }

    console.log('1. Send single message');
    console.log('2. Send batch from file (one message per line)');
    console.log('0. Back\n');

    const choice = await ask('Select option', '1');
    if (choice === '0') return;

    try {
      if (choice === '1') {
        const topic = await askRequired('Topic name');
        const key = await ask('Message key (optional)', '');
        const partRaw = await ask('Partition (optional, blank = auto)', '');
        const headersRaw = await ask('Headers (optional, k1=v1,k2=v2)', '');
        const value = await askRequired('Message payload (text or JSON)');

        const msg = {
          value,
          ...(key !== '' ? { key } : {}),
          ...(partRaw !== '' ? { partition: Number(partRaw) } : {}),
          ...(headersRaw !== '' ? { headers: parseHeaders(headersRaw) } : {}),
        };

        const result = await producer.send({ topic, messages: [msg] });
        const meta = result[0];
        success(
          `Message sent to "${meta.topicName}" [partition: ${meta.partition}, offset: ${meta.baseOffset ?? 'n/a'}]`
        );
      } else if (choice === '2') {
        const topic = await askRequired('Topic name');
        const filePath = await askRequired('File path');
        const content = await fs.readFile(filePath, 'utf8');
        const lines = content
          .split(/\r?\n/)
          .map((l) => l.trim())
          .filter(Boolean);

        if (lines.length === 0) {
          console.log(c.dim('File contains no non-empty lines.'));
        } else {
          info(`Sending ${lines.length} message(s) to "${topic}"...`);
          const messages = lines.map((line) => ({ value: line }));
          const result = await producer.send({ topic, messages });
          success(`Sent ${lines.length} message(s) across ${result.length} partition batch(es).`);
        }
      }
    } catch (err) {
      error(`Produce failed: ${err.message}`);
    }

    await waitForEnter();
  }
}

