import { c } from './terminal.js';
import { getPanelDimensions } from './tui.js';

function truncate(str, maxLen) {
  if (str.length <= maxLen) return str;
  if (maxLen <= 1) return str.slice(0, maxLen);
  return `${str.slice(0, maxLen - 1)}…`;
}

/**
 * Render a Unicode box table to stdout.
 * @param {Array<{ key: string, label: string, maxWidth?: number, align?: 'left'|'right' }>} columns
 * @param {Array<Record<string, unknown>>} rows
 */
export function formatTableLines(columns, rows, selectedIndex = -1, options = {}) {
  if (!rows || rows.length === 0) {
    return [c.dim('(no rows)')];
  }

  const { fullWidth = true, width = null } = options;

  const widths = columns.map((col) => {
    const dataMax = rows.reduce((max, row) => {
      const val = String(row[col.key] ?? '');
      return Math.max(max, val.length);
    }, col.label.length);
    return col.maxWidth ? Math.min(dataMax, col.maxWidth) : dataMax;
  });

  if (fullWidth) {
    const targetWidth = width ?? getPanelDimensions().width;
    const currentWidth = widths.reduce((sum, w) => sum + w, 0) + columns.length * 3 + 1;
    let extra = targetWidth - currentWidth;

    if (extra > 0) {
      const expandIndices = columns
        .map((col, idx) => (col.align !== 'right' && col.label.trim() !== '' ? idx : -1))
        .filter((idx) => idx >= 0);
      const targets = expandIndices.length > 0 ? expandIndices : columns.map((_, idx) => idx);

      let ptr = 0;
      while (extra > 0 && targets.length > 0) {
        const colIdx = targets[ptr % targets.length];
        widths[colIdx] += 1;
        extra -= 1;
        ptr += 1;
      }
    } else if (extra < 0) {
      // Shrink widest columns so the table never overflows the panel and loses ANSI highlights
      let need = -extra;
      while (need > 0) {
        let maxIdx = -1;
        let maxW = 4;
        for (let i = 0; i < widths.length; i += 1) {
          if (widths[i] > maxW) {
            maxW = widths[i];
            maxIdx = i;
          }
        }
        if (maxIdx === -1) break;
        widths[maxIdx] -= 1;
        need -= 1;
      }
    }
  }

  const pad = (val, width, align = 'left') => {
    const s = truncate(String(val ?? ''), width);
    return align === 'right' ? s.padStart(width) : s.padEnd(width);
  };

  const border = (left, mid, right) =>
    c.blue(`${left}${widths.map((w) => '─'.repeat(w + 2)).join(mid)}${right}`);

  const styleCellText = (raw, formatted, col) => {
    const t = String(raw ?? '').trim();
    if (t === '✖ CRIT' || t === 'CRITICAL' || t === 'stalled' || t === 'growing') {
      return `\x1b[31m\x1b[1m${formatted}\x1b[39m\x1b[22m`;
    }
    if (t === '▲ WARN' || t === 'WARNING' || t === 'Empty') {
      return `\x1b[33m\x1b[1m${formatted}\x1b[39m\x1b[22m`;
    }
    if (t === '● OK' || t === 'Stable' || t === 'true' || t === '0s (ok)' || t === '★') {
      return `\x1b[32m\x1b[1m${formatted}\x1b[39m\x1b[22m`;
    }
    if (t === 'false' || t === 'Dead' || t === '-') {
      return `\x1b[2m${formatted}\x1b[22m`;
    }
    if (col.align === 'right' && /^\d/.test(t)) {
      return `\x1b[36m${formatted}\x1b[39m`;
    }
    return formatted;
  };

  const lines = [];
  lines.push(border('╭', '┬', '╮'));
  const headerCells = columns.map(
    (col, i) => `\x1b[44m\x1b[97m\x1b[1m ${pad(col.label, widths[i], col.align)} \x1b[0m`
  );
  lines.push(`${c.blue('│')}${headerCells.join(c.blue('│'))}${c.blue('│')}`);
  lines.push(border('├', '┼', '┤'));

  rows.forEach((row, idx) => {
    const isSel = idx === selectedIndex;
    if (isSel) {
      const cells = columns.map((col, i) => ` ${pad(row[col.key], widths[i], col.align)} `);
      lines.push(
        `${c.cyan('│')}\x1b[46m\x1b[30m\x1b[1m${cells.join('│')}\x1b[0m${c.cyan('│')}`
      );
      return;
    }

    const rowBg = idx % 2 === 1 ? '\x1b[48;5;235m' : '';
    const cells = columns.map((col, i) => {
      const txt = pad(row[col.key], widths[i], col.align);
      const styled = styleCellText(row[col.key], txt, col);
      return rowBg ? `${rowBg} ${styled} \x1b[0m` : ` ${styled} `;
    });
    const sep = rowBg ? `${rowBg}\x1b[90m│\x1b[0m` : c.dim('│');
    lines.push(`${c.blue('│')}${cells.join(sep)}${c.blue('│')}`);
  });

  lines.push(border('╰', '┴', '╯'));
  return lines;
}

export function printTable(columns, rows) {
  for (const line of formatTableLines(columns, rows)) {
    console.log(line);
  }
}

