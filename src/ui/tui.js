import { stdin as input, stdout as output } from 'node:process';
import { c } from './terminal.js';

const ANSI_RE = /\x1b\[[0-9;]*m/g;

export function stripAnsi(str) {
  return String(str).replace(ANSI_RE, '');
}

export function visibleLength(str) {
  return stripAnsi(str).length;
}

export function truncateAnsi(str, maxWidth) {
  if (maxWidth <= 0) return '';
  const s = String(str);
  if (visibleLength(s) <= maxWidth) return s;
  if (maxWidth === 1) return `${stripAnsi(s).slice(0, 1)}`;

  // Truncate while preserving ANSI escape sequences
  let out = '';
  let vis = 0;
  const limit = maxWidth - 1;
  let i = 0;
  while (i < s.length && vis < limit) {
    if (s[i] === '\x1b' && s[i + 1] === '[') {
      const end = s.indexOf('m', i);
      if (end !== -1) {
        out += s.slice(i, end + 1);
        i = end + 1;
        continue;
      }
    }
    out += s[i];
    vis += 1;
    i += 1;
  }
  return `${out}…\x1b[0m`;
}

export function padAnsi(str, width) {
  const truncated = truncateAnsi(str, width);
  const len = visibleLength(truncated);
  return len < width ? truncated + ' '.repeat(width - len) : truncated;
}

export function enterAltScreen() {
  output.write('\x1b[?1049h\x1b[?25l');
}

export function leaveAltScreen() {
  output.write('\x1b[?25h\x1b[?1049l');
}

export function getDimensions() {
  const cols = Math.max(output.columns || 100, 72);
  const rows = Math.max(output.rows || 28, 18);
  return { cols, rows };
}

export function getPanelDimensions() {
  const { cols, rows } = getDimensions();
  const sidebarWidth = Math.min(33, Math.max(27, Math.floor(cols * 0.28)));
  const rightWidth = Math.max(20, cols - sidebarWidth - 3);
  const bodyHeight = Math.max(8, rows - 4);
  return { width: rightWidth - 4, height: bodyHeight - 1 };
}

const BG_ACTIVE_MENU = '\x1b[46m\x1b[30m';
const BG_INACTIVE_MENU = '\x1b[100m\x1b[97m';
const BG_BRAND = '\x1b[45m\x1b[97m\x1b[1m';
const BG_CONN_OK = '\x1b[42m\x1b[30m\x1b[1m';
const BG_CONN_PROD = '\x1b[41m\x1b[97m\x1b[1m';
const BG_CONN_STG = '\x1b[43m\x1b[30m\x1b[1m';
const BG_CONN_DEV = '\x1b[46m\x1b[30m\x1b[1m';
const BG_CONN_OFF = '\x1b[43m\x1b[30m\x1b[1m';
const BG_FOCUS_MENU = '\x1b[46m\x1b[30m\x1b[1m';
const BG_FOCUS_PANEL = '\x1b[45m\x1b[97m\x1b[1m';
const BG_KEYCAP = '\x1b[44m\x1b[97m';
const RESET = '\x1b[0m';

function formatKeycaps(hint) {
  return String(hint)
    .split(/\s{2,}/)
    .map((part) => {
      const idx = part.indexOf(':');
      if (idx <= 0) return c.cyan(part);
      const keys = part.slice(0, idx).trim();
      const desc = part.slice(idx + 1).trim();
      return `${BG_KEYCAP} ${keys} ${RESET} ${c.bold(desc)}`;
    })
    .join('  ');
}

/**
 * Render the full split-pane app frame:
 * - Top app header bar (1 row)
 * - Rounded outer frame with Left SideMenu + Right View Panel
 * - Bottom footer/keycap bar (1 row)
 */
export function renderSplitFrame({
  status,
  menuItems,
  selectedMenuIdx,
  focusArea, // 'menu' | 'panel'
  panelTitle,
  panelLines,
  panelScroll = 0,
  footerHint,
  toastMessage,
}) {
  const { cols, rows } = getDimensions();
  const sidebarWidth = Math.min(33, Math.max(27, Math.floor(cols * 0.28)));
  const rightWidth = Math.max(20, cols - sidebarWidth - 3); // 3 border cols: │ + │ + │
  const bodyHeight = Math.max(8, rows - 4); // header + top border + bottom border + footer

  const out = [];
  out.push('\x1b[H'); // Home cursor

  // 1. Top App Header Bar
  const appTitle = `${BG_BRAND}  ◈ KMon  ${RESET}`;
  let badge;
  if (status?.connected) {
    const envName = (status.env || 'local').toUpperCase();
    const envBg =
      status.env === 'prod'
        ? BG_CONN_PROD
        : status.env === 'staging'
          ? BG_CONN_STG
          : status.env === 'dev'
            ? BG_CONN_DEV
            : BG_CONN_OK;
    const roTag = status.readOnly ? ' [RO]' : '';
    badge = `  ${envBg}  ● [${envName}] ${status.profileName || status.brokers.join(', ')} (${status.brokerCount}b)${roTag}  ${RESET}`;
  } else {
    badge = `  ${BG_CONN_OFF}  ○ Disconnected  ${RESET}`;
  }
  const focusPill =
    focusArea === 'menu'
      ? `${BG_FOCUS_MENU}  ☰ MENU  ${RESET}`
      : `${BG_FOCUS_PANEL}  ▤ PANEL  ${RESET}`;
  const leftHead = `${appTitle}${badge}`;
  const gap = Math.max(1, cols - visibleLength(leftHead) - visibleLength(focusPill));
  out.push(padAnsi(`${leftHead}${' '.repeat(gap)}${focusPill}`, cols));

  // 2. Top Rounded Border
  const leftBorderColor = focusArea === 'menu' ? c.cyan : c.blue;
  const rightBorderColor = focusArea === 'panel' ? c.magenta : c.blue;
  const menuTitle = ` ${c.bold(c.cyan('☰ Navigation'))} `;
  const leftTop = leftBorderColor(
    `╭─${menuTitle}${'─'.repeat(Math.max(0, sidebarWidth - visibleLength(menuTitle) - 1))}`
  );
  const titleText = panelTitle ? ` ${c.bold(c.yellow(panelTitle))} ` : '';
  const rightTop = rightBorderColor(
    `─${titleText}${'─'.repeat(Math.max(0, rightWidth - visibleLength(titleText) - 1))}╮`
  );
  out.push(`${leftTop}${c.blue('┬')}${rightTop}`);

  // 3. Body Rows (1 row top breathing room + Left SideMenu + Right View Panel)
  const contentHeight = Math.max(6, bodyHeight - 1);
  const visiblePanelLines = panelLines.slice(panelScroll, panelScroll + contentHeight);

  // Build visual sidebar rows: add vertical spacing between items when terminal height allows
  const spaciousMenu = contentHeight >= menuItems.length * 2 + 1;
  const sidebarRows = [];
  for (let i = 0; i < menuItems.length; i += 1) {
    if (menuItems[i].key === '0') {
      sidebarRows.push({ type: 'divider' });
    }
    sidebarRows.push({ type: 'item', item: menuItems[i], idx: i });
    if (spaciousMenu && i < menuItems.length - 1 && menuItems[i + 1].key !== '0') {
      sidebarRows.push({ type: 'blank' });
    }
  }

  for (let r = 0; r < bodyHeight; r += 1) {
    if (r === 0) {
      out.push(`${leftBorderColor('│')}${' '.repeat(sidebarWidth)}${c.blue('│')}${' '.repeat(rightWidth)}${rightBorderColor('│')}`);
      continue;
    }

    const cr = r - 1;
    let leftCell = '';
    const sRow = sidebarRows[cr];
    if (sRow?.type === 'item') {
      const { item, idx } = sRow;
      const isSelected = idx === selectedMenuIdx;
      const prefix = isSelected ? ' ▸  ' : '    ';
      const maxLabelLen = Math.max(6, sidebarWidth - 10);
      const labelTxt =
        item.label.length > maxLabelLen ? `${item.label.slice(0, maxLabelLen - 1)}…` : item.label;

      if (isSelected && focusArea === 'menu') {
        const plain = `${prefix}${item.key}. ${item.icon ? `${item.icon} ` : ''}${labelTxt}`;
        leftCell = `${BG_ACTIVE_MENU}${c.bold(padAnsi(plain, sidebarWidth))}${RESET}`;
      } else if (isSelected) {
        const plain = `${prefix}${item.key}. ${item.icon ? `${item.icon} ` : ''}${labelTxt}`;
        leftCell = `${BG_INACTIVE_MENU}${c.bold(padAnsi(plain, sidebarWidth))}${RESET}`;
      } else {
        const colorFn = item.color || c.cyan;
        const iconPart = item.icon ? `${colorFn(item.icon)} ` : '';
        const colored = `${prefix}${c.dim(`${item.key}.`)} ${iconPart}${c.bold(labelTxt)}`;
        leftCell = padAnsi(colored, sidebarWidth);
      }
    } else if (sRow?.type === 'divider') {
      leftCell = c.dim(`  ${'─'.repeat(Math.max(4, sidebarWidth - 4))}  `);
    } else {
      leftCell = ' '.repeat(sidebarWidth);
    }

    const rawRight = cr < visiblePanelLines.length ? visiblePanelLines[cr] : '';
    const rightCell = padAnsi(`  ${rawRight}`, rightWidth);

    out.push(`${leftBorderColor('│')}${leftCell}${c.blue('│')}${rightCell}${rightBorderColor('│')}`);
  }

  // 4. Bottom Rounded Border
  const scrollInfo =
    panelLines.length > bodyHeight
      ? ` ${c.yellow(`${Math.min(panelScroll + 1, panelLines.length)}-${Math.min(panelScroll + bodyHeight, panelLines.length)}/${panelLines.length}`)} `
      : '';
  const leftBottom = leftBorderColor(`╰${'─'.repeat(sidebarWidth)}`);
  const rightBottom = rightBorderColor(
    `${'─'.repeat(Math.max(0, rightWidth - visibleLength(scrollInfo)))}${scrollInfo}╯`
  );
  out.push(`${leftBottom}${c.blue('┴')}${rightBottom}`);

  // 5. Footer / Keycap Bar
  const footer = toastMessage
    ? ` ${toastMessage}`
    : ` ${formatKeycaps(footerHint || '↑/↓: Navigate  Enter/→: Open  Tab: Switch  ←/Esc: Back  q: Quit')}`;
  out.push(padAnsi(footer, cols));

  output.write(out.join('\n'));
}

export function parseKeypress(buf) {
  const s = buf.toString('utf8');
  if (s === '\x03') return { name: 'ctrl-c', raw: s };
  if (s === '\x0b') return { name: 'ctrl-k', raw: s };
  if (s === '\x1b[A') return { name: 'up', raw: s };
  if (s === '\x1b[B') return { name: 'down', raw: s };
  if (s === '\x1b[C') return { name: 'right', raw: s };
  if (s === '\x1b[D') return { name: 'left', raw: s };
  if (s === '\x1b[5~') return { name: 'pageup', raw: s };
  if (s === '\x1b[6~') return { name: 'pagedown', raw: s };
  if (s === '\x1b') return { name: 'escape', raw: s };
  if (s === '\r' || s === '\n') return { name: 'enter', raw: s };
  if (s === '\t') return { name: 'tab', raw: s };
  if (s === '\x7f' || s === '\b') return { name: 'backspace', raw: s };
  return { name: s, raw: s };
}

let promptActive = false;
let loaderTimer = null;
let loaderActive = false;

export function isPromptActive() {
  return promptActive;
}

export function isLoaderActive() {
  return loaderActive;
}

const SPINNER_FRAMES = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];

/**
 * Show a centered animated spinner modal while an async operation runs.
 * Returns a stop() function.
 */
export function startCenterLoader(message = 'Loading...') {
  stopCenterLoader();
  loaderActive = true;
  let frameIdx = 0;

  const draw = () => {
    const { cols, rows } = getDimensions();
    const boxWidth = Math.min(Math.max(44, message.length + 12), cols - 4);
    const innerWidth = boxWidth - 2;
    const startCol = Math.max(1, Math.floor((cols - boxWidth) / 2) + 1);
    const boxHeight = 5;
    const startRow = Math.max(2, Math.floor((rows - boxHeight) / 2) + 1);

    const spinner = c.bold(c.cyan(SPINNER_FRAMES[frameIdx % SPINNER_FRAMES.length]));
    const bodyText = `${spinner}  ${c.bold(message)}`;
    const padLeft = Math.max(1, Math.floor((innerWidth - visibleLength(bodyText)) / 2));
    const centeredBody = `${' '.repeat(padLeft)}${bodyText}`;

    const sub = c.dim('Please wait...');
    const subPad = Math.max(1, Math.floor((innerWidth - visibleLength(sub)) / 2));
    const centeredSub = `${' '.repeat(subPad)}${sub}`;

    const title = ' ◈ KMon ';
    const topDash = Math.max(0, innerWidth - title.length - 1);

    const lines = [
      c.cyan(`╭─${c.bold(c.magenta(title))}${'─'.repeat(topDash)}╮`),
      `${c.cyan('│')}${' '.repeat(innerWidth)}${c.cyan('│')}`,
      `${c.cyan('│')}${padAnsi(centeredBody, innerWidth)}${c.cyan('│')}`,
      `${c.cyan('│')}${padAnsi(centeredSub, innerWidth)}${c.cyan('│')}`,
      c.cyan(`╰${'─'.repeat(innerWidth)}╯`),
    ];

    lines.forEach((line, i) => {
      output.write(`\x1b[${startRow + i};${startCol}H\x1b[0m${line}`);
    });

    frameIdx += 1;
  };

  draw();
  loaderTimer = setInterval(draw, 85);
}

export function stopCenterLoader() {
  if (loaderTimer) {
    clearInterval(loaderTimer);
    loaderTimer = null;
  }
  loaderActive = false;
}

/**
 * Read a single-line input at the bottom of the screen in raw mode.
 * Pressing Esc or Ctrl+C cancels and returns null.
 */
export async function promptBottomInput(question, defaultValue = '') {
  const { cols, rows } = getDimensions();
  const wasRaw = input.isRaw;
  if (input.isTTY) input.setRawMode(true);
  input.resume();
  output.write('\x1b[?25h'); // Show cursor

  const suffix = defaultValue !== '' ? ` [${defaultValue}]` : '';
  const prefix = `${c.cyan('?')} ${question}${c.dim(suffix)} ${c.dim('(Esc: cancel)')}: `;
  let buffer = '';
  promptActive = true;

  const renderLine = () => {
    output.write(`\x1b[${rows};1H\x1b[2K`);
    const text = truncateAnsi(`${prefix}${buffer}`, cols - 1);
    output.write(text);
  };

  renderLine();

  return new Promise((resolve) => {
    const cleanup = (result) => {
      input.off('data', onData);
      promptActive = false;
      output.write('\x1b[?25l'); // Hide cursor
      if (input.isTTY) input.setRawMode(Boolean(wasRaw));
      resolve(result);
    };

    const onData = (buf) => {
      const s = buf.toString('utf8');
      if (s === '\x1b' || s === '\x1b\x1b' || s === '\x03' || s === '\x04') {
        cleanup(null);
        return;
      }
      if (s === '\r' || s === '\n') {
        const trimmed = buffer.trim();
        cleanup(trimmed === '' ? String(defaultValue) : trimmed);
        return;
      }
      if (s === '\x7f' || s === '\b') {
        if (buffer.length > 0) {
          buffer = buffer.slice(0, -1);
          renderLine();
        }
        return;
      }
      // Ignore other escape sequences (arrow keys, etc.)
      if (s.startsWith('\x1b')) return;
      buffer += s;
      renderLine();
    };

    input.on('data', onData);
  });
}

/**
 * Render a centered Modal Confirmation Dialog over the TUI.
 * Supports ←/→/Tab to switch buttons, Enter to confirm, y/n shortcuts, and Esc to cancel.
 */
export async function promptBottomConfirm(question, defaultYes = false) {
  const { cols, rows } = getDimensions();
  const wasRaw = input.isRaw;
  if (input.isTTY) input.setRawMode(true);
  input.resume();
  output.write('\x1b[?25l');

  let selectedYes = Boolean(defaultYes);
  promptActive = true;

  const modalWidth = Math.min(Math.max(50, question.length + 8), cols - 4);
  const innerWidth = modalWidth - 2;
  const startCol = Math.max(1, Math.floor((cols - modalWidth) / 2) + 1);
  const modalHeight = 7;
  const startRow = Math.max(2, Math.floor((rows - modalHeight) / 2) + 1);

  const renderModal = () => {
    const title = ' ⚠ Confirm Action ';
    const topDash = Math.max(0, innerWidth - title.length - 1);
    const yesBtn = selectedYes
      ? `\x1b[42m\x1b[30m\x1b[1m  ✔ Yes  \x1b[0m`
      : c.dim('  [ Yes ]  ');
    const noBtn = !selectedYes
      ? `\x1b[41m\x1b[97m\x1b[1m  ✖ No   \x1b[0m`
      : c.dim('  [ No ]   ');
    const btnLine = `${yesBtn}    ${noBtn}`;
    const btnPadLeft = Math.max(0, Math.floor((innerWidth - visibleLength(btnLine)) / 2));
    const centeredBtns = `${' '.repeat(btnPadLeft)}${btnLine}`;

    const hint = c.dim('←/→/Tab: Switch  Enter: Confirm  Esc: Cancel');
    const hintPad = Math.max(0, Math.floor((innerWidth - visibleLength(hint)) / 2));
    const centeredHint = `${' '.repeat(hintPad)}${hint}`;

    const lines = [
      c.yellow(`╭─${c.bold(title)}${'─'.repeat(topDash)}╮`),
      `${c.yellow('│')}${' '.repeat(innerWidth)}${c.yellow('│')}`,
      `${c.yellow('│')} ${padAnsi(c.bold(question), innerWidth - 1)}${c.yellow('│')}`,
      `${c.yellow('│')}${' '.repeat(innerWidth)}${c.yellow('│')}`,
      `${c.yellow('│')}${padAnsi(centeredBtns, innerWidth)}${c.yellow('│')}`,
      `${c.yellow('│')}${padAnsi(centeredHint, innerWidth)}${c.yellow('│')}`,
      c.yellow(`╰${'─'.repeat(innerWidth)}╯`),
    ];

    lines.forEach((line, i) => {
      output.write(`\x1b[${startRow + i};${startCol}H\x1b[0m${line}`);
    });
  };

  renderModal();

  return new Promise((resolve) => {
    const cleanup = (result) => {
      input.off('data', onData);
      promptActive = false;
      if (input.isTTY) input.setRawMode(Boolean(wasRaw));
      resolve(result);
    };

    const onData = (buf) => {
      const s = buf.toString('utf8');
      if (s === '\x1b' || s === '\x1b\x1b' || s === '\x03' || s === '\x04') {
        cleanup(false);
        return;
      }
      if (s === 'y' || s === 'Y') {
        cleanup(true);
        return;
      }
      if (s === 'n' || s === 'N') {
        cleanup(false);
        return;
      }
      if (s === '\t' || s === '\x1b[C' || s === '\x1b[D' || s === 'h' || s === 'l') {
        selectedYes = !selectedYes;
        renderModal();
        return;
      }
      if (s === '\r' || s === '\n') {
        cleanup(selectedYes);
      }
    };

    input.on('data', onData);
  });
}

/**
 * Centered Multi-Cluster Switcher Modal.
 * Returns the selected connection profile or null if cancelled.
 */
export async function promptClusterSwitch(connections, activeProfileId = null, defaultId = null) {
  if (!connections || connections.length === 0) return null;

  const { cols, rows } = getDimensions();
  const wasRaw = input.isRaw;
  if (input.isTTY) input.setRawMode(true);
  input.resume();
  output.write('\x1b[?25l');

  let selectedIdx = Math.max(
    0,
    connections.findIndex((conn) => conn.id === activeProfileId)
  );
  promptActive = true;

  const maxVisible = Math.min(8, connections.length);
  const modalWidth = Math.min(68, cols - 4);
  const innerWidth = modalWidth - 2;
  const modalHeight = maxVisible + 5;
  const startCol = Math.max(1, Math.floor((cols - modalWidth) / 2) + 1);
  const startRow = Math.max(2, Math.floor((rows - modalHeight) / 2) + 1);

  const renderModal = () => {
    const title = ' ❖ Switch Kafka Cluster ';
    const topDash = Math.max(0, innerWidth - title.length - 1);

    const half = Math.floor(maxVisible / 2);
    let winStart = Math.max(0, selectedIdx - half);
    const winEnd = Math.min(connections.length, winStart + maxVisible);
    if (winEnd - winStart < maxVisible) winStart = Math.max(0, winEnd - maxVisible);

    const lines = [
      c.cyan(`╭─${c.bold(c.yellow(title))}${'─'.repeat(topDash)}╮`),
      `${c.cyan('│')}${' '.repeat(innerWidth)}${c.cyan('│')}`,
    ];

    for (let i = winStart; i < winEnd; i += 1) {
      const conn = connections[i];
      const isSel = i === selectedIdx;
      const isActive = conn.id === activeProfileId;
      const isDef = conn.id === defaultId;
      const marker = isActive ? '●' : isDef ? '★' : ' ';
      const envTag = `[${(conn.env || 'local').toUpperCase()}]`;
      const roTag = conn.readOnly ? '[RO]' : '[RW]';
      const text = ` ${isSel ? '▸' : ' '} ${marker} ${conn.name} ${envTag} ${roTag} (${conn.brokers.join(',')})`;

      if (isSel) {
        lines.push(`${c.cyan('│')}\x1b[46m\x1b[30m\x1b[1m${padAnsi(text, innerWidth)}\x1b[0m${c.cyan('│')}`);
      } else {
        lines.push(`${c.cyan('│')}${padAnsi(text, innerWidth)}${c.cyan('│')}`);
      }
    }

    const hint = c.dim('↑/↓: Select  Enter: Switch Cluster  Esc/q: Cancel');
    const hintPad = Math.max(0, Math.floor((innerWidth - visibleLength(hint)) / 2));
    lines.push(`${c.cyan('│')}${' '.repeat(innerWidth)}${c.cyan('│')}`);
    lines.push(`${c.cyan('│')}${padAnsi(`${' '.repeat(hintPad)}${hint}`, innerWidth)}${c.cyan('│')}`);
    lines.push(c.cyan(`╰${'─'.repeat(innerWidth)}╯`));

    lines.forEach((line, i) => {
      output.write(`\x1b[${startRow + i};${startCol}H\x1b[0m${line}`);
    });
  };

  renderModal();

  return new Promise((resolve) => {
    const cleanup = (result) => {
      input.off('data', onData);
      promptActive = false;
      if (input.isTTY) input.setRawMode(Boolean(wasRaw));
      resolve(result);
    };

    const onData = (buf) => {
      const s = buf.toString('utf8');
      if (s === '\x1b' || s === '\x1b\x1b' || s === '\x03' || s === '\x04' || s === 'q' || s === 'Q') {
        cleanup(null);
        return;
      }
      if (s === '\x1b[A' || s === 'k') {
        if (selectedIdx > 0) {
          selectedIdx -= 1;
          renderModal();
        }
        return;
      }
      if (s === '\x1b[B' || s === 'j') {
        if (selectedIdx < connections.length - 1) {
          selectedIdx += 1;
          renderModal();
        }
        return;
      }
      if (s === '\r' || s === '\n') {
        cleanup(connections[selectedIdx]);
      }
    };

    input.on('data', onData);
  });
}

