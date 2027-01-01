import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { ask, askNumber, askRequired, waitForEnter, withRawKeypress } from '../ui/prompt.js';
import { c, error, formatPayload, formatTimestamp, info, printSection } from '../ui/terminal.js';

function printMessage(topic, partition, message, settings) {
  const ts = formatTimestamp(message.timestamp, settings.timestampFormat);
  const key = message.key ? message.key.toString('utf8') : c.dim('<null>');
  const headerEntries = message.headers
    ? Object.entries(message.headers).map(([k, v]) => `${k}=${v?.toString('utf8') ?? ''}`)
    : [];

  console.log(
    `${c.cyan(`[${topic}#${partition}]`)} ${c.green(`offset=${message.offset}`)} ${c.dim(`ts=${ts}`)} key=${c.yellow(key)}`
  );
  if (headerEntries.length > 0) {
    console.log(c.dim(`  headers: ${headerEntries.join(', ')}`));
  }
  const formatted = formatPayload(message.value, settings.prettyPrintJson);
  for (const line of formatted.split('\n')) {
    console.log(`  ${line}`);
  }
  console.log(c.dim('─'.repeat(60)));
}

export async function consumerMenu() {
  printSection('6. Consumer (View Messages)');

  try {
    kafkaManager.requireKafka();
  } catch (err) {
    error(err.message);
    await waitForEnter();
    return;
  }

  const settings = await getSettings();
  const topic = await askRequired('Topic name');
  const partFilterRaw = await ask('Partition filter (optional, blank = all)', '');
  const partFilter = partFilterRaw !== '' ? Number(partFilterRaw) : null;

  console.log('\nStart position:');
  console.log('1. Earliest (from beginning)');
  console.log('2. Latest (new messages only)');
  if (partFilter !== null) {
    console.log('3. Specific offset');
  }
  const startChoice = await ask('Select start position', '1');

  let specificOffset = null;
  if (startChoice === '3' && partFilter !== null) {
    specificOffset = String(await askNumber('Start offset', 0, { min: 0 }));
  }

  console.log('\nView mode:');
  console.log(`1. Peek up to N messages (default ${settings.defaultFetchLimit})`);
  console.log('2. Live tail (stream until q / Esc / Ctrl+C)');
  const modeChoice = await ask('Select mode', '1');

  const maxMessages =
    modeChoice === '1'
      ? await askNumber('Max messages to read', settings.defaultFetchLimit, { min: 1, max: 5000 })
      : Infinity;

  const textFilter = (await ask('Substring filter on key/value (optional)', '')).toLowerCase();

  const groupId = `kmon-viewer-${Date.now()}`;
  const consumer = kafkaManager.createConsumer(groupId);
  let count = 0;

  try {
    await consumer.connect();
    await consumer.subscribe({
      topic,
      fromBeginning: startChoice === '1' || specificOffset !== null,
    });

    if (specificOffset !== null && partFilter !== null) {
      consumer.on(consumer.events.GROUP_JOIN, () => {
        consumer.seek({ topic, partition: partFilter, offset: specificOffset });
      });
    }

    info(
      modeChoice === '2'
        ? `Tailing "${topic}"... Press q, Esc, or Ctrl+C to stop.`
        : `Reading up to ${maxMessages} message(s) from "${topic}"... Press q to stop early.`
    );
    console.log('');

    await withRawKeypress(async ({ isStopped, waitStop }) => {
      let idleTimer = null;
      let finishRun = null;
      const donePromise = new Promise((resolve) => {
        finishRun = resolve;
      });

      const resetIdleTimer = () => {
        if (modeChoice !== '1') return;
        if (idleTimer) clearTimeout(idleTimer);
        idleTimer = setTimeout(() => {
          finishRun();
        }, 3500);
      };

      resetIdleTimer();

      await consumer.run({
        eachMessage: async ({ topic: t, partition, message }) => {
          if (isStopped() || count >= maxMessages) {
            finishRun();
            return;
          }
          if (partFilter !== null && partition !== partFilter) return;

          if (textFilter) {
            const k = message.key ? message.key.toString('utf8').toLowerCase() : '';
            const v = message.value ? message.value.toString('utf8').toLowerCase() : '';
            if (!k.includes(textFilter) && !v.includes(textFilter)) return;
          }

          count += 1;
          printMessage(t, partition, message, settings);
          resetIdleTimer();

          if (count >= maxMessages) {
            finishRun();
          }
        },
      });

      await Promise.race([donePromise, waitStop()]);
      if (idleTimer) clearTimeout(idleTimer);
    });

    info(`Displayed ${count} message(s).`);
  } catch (err) {
    error(`Consumer error: ${err.message}`);
  } finally {
    try {
      await consumer.disconnect();
    } catch {
      // Ignore cleanup errors
    }
  }

  await waitForEnter();
}

