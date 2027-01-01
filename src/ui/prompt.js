import readline from 'node:readline/promises';
import { stdin as input, stdout as output } from 'node:process';
import { c } from './terminal.js';

let rl = null;

function ensureRl() {
  if (!rl) {
    rl = readline.createInterface({ input, output });
  }
  return rl;
}

export function closePrompt() {
  if (rl) {
    rl.close();
    rl = null;
  }
}

export async function ask(question, defaultValue = '') {
  const iface = ensureRl();
  const suffix = defaultValue !== '' ? c.dim(` [${defaultValue}]`) : '';
  const answer = await iface.question(`${question}${suffix}: `);
  const trimmed = answer.trim();
  return trimmed === '' ? String(defaultValue) : trimmed;
}

export async function askRequired(question, defaultValue = '') {
  while (true) {
    const val = await ask(question, defaultValue);
    if (val.trim() !== '') return val.trim();
    console.log(c.yellow('Value is required. Please try again.'));
  }
}

export async function askNumber(question, defaultValue, { min = -Infinity, max = Infinity } = {}) {
  while (true) {
    const raw = await ask(question, defaultValue !== undefined ? String(defaultValue) : '');
    const num = Number(raw);
    if (!Number.isNaN(num) && Number.isFinite(num) && num >= min && num <= max) {
      return num;
    }
    console.log(c.yellow(`Please enter a valid number (${min}..${max}).`));
  }
}

export async function confirm(question, defaultYes = false) {
  const hint = defaultYes ? 'Y/n' : 'y/N';
  const raw = (await ask(`${question} (${hint})`)).toLowerCase();
  if (raw === '') return defaultYes;
  return raw === 'y' || raw === 'yes';
}

export async function waitForEnter(message = 'Press Enter to continue...') {
  const iface = ensureRl();
  await iface.question(c.dim(`\n${message}`));
}

/**
 * Run an interactive loop that listens for single keypresses (e.g. 'q' to quit)
 * without conflicting with readline.
 */
export async function withRawKeypress(runFn) {
  closePrompt();
  const wasRaw = input.isRaw;
  if (input.isTTY) {
    input.setRawMode(true);
  }
  input.resume();

  let stopped = false;
  const stopWaiters = [];

  const onData = (buf) => {
    const key = buf.toString('utf8');
    // Ctrl+C (\x03), q, Q, or Esc (\x1b)
    if (key === '\x03' || key === 'q' || key === 'Q' || key === '\x1b') {
      stopped = true;
      for (const resolve of stopWaiters.splice(0)) resolve();
    }
  };

  input.on('data', onData);

  const isStopped = () => stopped;
  const waitStop = () =>
    stopped
      ? Promise.resolve()
      : new Promise((resolve) => {
          stopWaiters.push(resolve);
        });

  try {
    await runFn({ isStopped, waitStop });
  } finally {
    input.off('data', onData);
    if (input.isTTY) {
      input.setRawMode(Boolean(wasRaw));
    }
  }
}

