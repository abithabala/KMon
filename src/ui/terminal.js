import { styleText } from 'node:util';

export const c = {
  bold: (s) => styleText('bold', String(s)),
  dim: (s) => styleText('dim', String(s)),
  cyan: (s) => styleText('cyan', String(s)),
  green: (s) => styleText('green', String(s)),
  yellow: (s) => styleText('yellow', String(s)),
  red: (s) => styleText('red', String(s)),
  blue: (s) => styleText('blue', String(s)),
  magenta: (s) => styleText('magenta', String(s)),
};

export function clearScreen() {
  process.stdout.write('\x1Bc');
}

export function printHeader(status) {
  const title = c.bold(c.cyan('KMon — Node.js Terminal Kafka Client'));
  let badge;
  if (status?.connected) {
    const label = status.profileName || status.brokers.join(', ');
    badge = c.green(`[Connected: ${label} | Brokers: ${status.brokerCount}]`);
  } else {
    badge = c.yellow('[Disconnected]');
  }

  const line = c.dim('─'.repeat(72));
  console.log(line);
  console.log(`${title}  ${badge}`);
  console.log(line);
}

export function printSection(title) {
  console.log('');
  console.log(c.bold(c.blue(`▸ ${title}`)));
  console.log(c.dim('─'.repeat(50)));
}

export function success(msg) {
  console.log(c.green(`✔ ${msg}`));
}

export function error(msg) {
  console.log(c.red(`✖ ${msg}`));
}

export function warn(msg) {
  console.log(c.yellow(`⚠ ${msg}`));
}

export function info(msg) {
  console.log(c.cyan(`ℹ ${msg}`));
}

export function formatTimestamp(ts, format = 'local') {
  if (ts === undefined || ts === null || ts === '') return '-';
  const ms = Number(ts);
  if (Number.isNaN(ms)) return String(ts);
  if (format === 'epoch') return String(ms);
  const d = new Date(ms);
  if (format === 'iso') return d.toISOString();
  return d.toLocaleString();
}

export function tryParseJson(value) {
  if (value === null || value === undefined) return { parsed: null, isJson: false };
  const str = Buffer.isBuffer(value) ? value.toString('utf8') : String(value);
  const trimmed = str.trim();
  if ((trimmed.startsWith('{') && trimmed.endsWith('}')) || (trimmed.startsWith('[') && trimmed.endsWith(']'))) {
    try {
      return { parsed: JSON.parse(trimmed), isJson: true, raw: str };
    } catch {
      return { parsed: str, isJson: false, raw: str };
    }
  }
  return { parsed: str, isJson: false, raw: str };
}

export function highlightJson(objOrStr) {
  let jsonStr;
  if (typeof objOrStr === 'string') {
    const { parsed, isJson, raw } = tryParseJson(objOrStr);
    jsonStr = isJson ? JSON.stringify(parsed, null, 2) : raw;
  } else {
    jsonStr = JSON.stringify(objOrStr, null, 2);
  }

  return jsonStr.split('\n').map((line) =>
    line
      .replace(/^(\s*)"([^"]+)"(\s*:)/, (_, ws, k, colon) => `${ws}${c.cyan(`"${k}"`)}${colon}`)
      .replace(/:\s+"([^"]*)"(,?)$/, (_, v, comma) => `: ${c.green(`"${v}"`)}${comma}`)
      .replace(/:\s+(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)(,?)$/, (_, n, comma) => `: ${c.yellow(n)}${comma}`)
      .replace(/:\s+(true|false|null)(,?)$/, (_, b, comma) => `: ${c.magenta(b)}${comma}`)
  );
}

export function formatPayload(value, prettyJson = true) {
  if (value === null || value === undefined) return c.dim('<null>');
  const str = Buffer.isBuffer(value) ? value.toString('utf8') : String(value);
  if (!prettyJson) return str;
  const { parsed, isJson } = tryParseJson(str);
  return isJson ? JSON.stringify(parsed, null, 2) : str;
}

