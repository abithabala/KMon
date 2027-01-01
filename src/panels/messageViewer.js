import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c, formatTimestamp, highlightJson, tryParseJson } from '../ui/terminal.js';
import { getPanelDimensions, padAnsi } from '../ui/tui.js';

function formatBytes(bytes) {
  if (bytes < 1024) return `${bytes} B`;
  return `${(bytes / 1024).toFixed(1)} KB`;
}

export class TopicMessageSession {
  constructor() {
    this.topic = '';
    this.messages = [];
    this.selectedIdx = 0;
    this.jsonScroll = 0;
    this.loading = false;
    this.tailing = false;
    this.error = null;
    this.cluster = null;
    this.filterText = '';
    this.partitionFilter = null;
    this.startOffset = null;
    this.jsonEnvelope = false; // false = Grouped View (Metadata + Headers + JSON Payload), true = Raw Full JSON
    this.layoutMode = 'bottom'; // 'bottom' (Full Table + Grouped Detail) | 'side'
    this.detailFocused = false;
    this.sortBy = 'time'; // 'time' | 'offset' | 'key' | 'part' | 'size'
    this.sortDir = 'asc'; // 'asc' | 'desc'
    this._stopping = false;
  }

  toggleDetailFocus() {
    this.detailFocused = !this.detailFocused;
  }

  toggleSortDir() {
    this.sortDir = this.sortDir === 'asc' ? 'desc' : 'asc';
    this._sortMessages();
    this.selectedIdx = 0;
    this.jsonScroll = 0;
  }

  cycleSortBy() {
    const order = ['time', 'offset', 'key', 'part', 'size'];
    const idx = order.indexOf(this.sortBy);
    this.sortBy = order[(idx + 1) % order.length];
    this._sortMessages();
    this.selectedIdx = 0;
    this.jsonScroll = 0;
  }

  _sortMessages() {
    const mul = this.sortDir === 'asc' ? 1 : -1;
    this.messages.sort((a, b) => {
      let cmp = 0;
      if (this.sortBy === 'time') {
        cmp = Number(a.message.timestamp || 0) - Number(b.message.timestamp || 0);
      } else if (this.sortBy === 'offset') {
        cmp = Number(a.message.offset) - Number(b.message.offset);
      } else if (this.sortBy === 'part') {
        cmp = a.partition - b.partition;
      } else if (this.sortBy === 'key') {
        const ka = a.message.key ? a.message.key.toString('utf8') : '';
        const kb = b.message.key ? b.message.key.toString('utf8') : '';
        cmp = ka.localeCompare(kb);
      } else if (this.sortBy === 'size') {
        const sa = a.message.value ? Buffer.byteLength(a.message.value) : 0;
        const sb = b.message.value ? Buffer.byteLength(b.message.value) : 0;
        cmp = sa - sb;
      }

      if (cmp !== 0) return cmp * mul;
      if (a.partition !== b.partition) return (a.partition - b.partition) * mul;
      return (Number(a.message.offset) - Number(b.message.offset)) * mul;
    });
  }

  toggleJsonMode() {
    this.jsonEnvelope = !this.jsonEnvelope;
    this.jsonScroll = 0;
  }

  toggleLayoutMode() {
    this.layoutMode = this.layoutMode === 'bottom' ? 'side' : 'bottom';
  }

  selectPrev() {
    if (this.selectedIdx > 0) {
      this.selectedIdx -= 1;
      this.jsonScroll = 0;
    }
  }

  selectNext() {
    if (this.selectedIdx < this.messages.length - 1) {
      this.selectedIdx += 1;
      this.jsonScroll = 0;
    }
  }

  scrollJson(delta) {
    this.jsonScroll = Math.max(0, this.jsonScroll + delta);
  }

  async stop() {
    this.tailing = false;
    const active = this.cluster;
    if (!active || this._stopping) return;
    this._stopping = true;
    this.cluster = null;

    try {
      await active.disconnect();
    } catch {
      // Ignore disconnect errors
    } finally {
      this._stopping = false;
    }
  }

  _matchesFilter(message) {
    if (!this.filterText) return true;
    const raw = this.filterText;

    const keyStr = message.key ? message.key.toString('utf8').toLowerCase() : '';
    const valStr = message.value ? message.value.toString('utf8').toLowerCase() : '';
    const hdrEntries = message.headers
      ? Object.entries(message.headers).map(([hk, hv]) => `${hk.toLowerCase()}=${hv ? hv.toString('utf8').toLowerCase() : ''}`)
      : [];

    if (raw.startsWith('key:')) {
      const q = raw.slice(4);
      return keyStr.includes(q);
    }
    if (raw.startsWith('header:')) {
      const q = raw.slice(7);
      return hdrEntries.some((h) => h.includes(q));
    }
    if (raw.startsWith('value:')) {
      const q = raw.slice(6);
      return valStr.includes(q);
    }

    return keyStr.includes(raw) || valStr.includes(raw) || hdrEntries.some((h) => h.includes(raw));
  }

  async _preparePartitionCursor(cluster, topic, fromBeginning, startOffset) {
    const admin = kafkaManager.requireAdmin();
    const [topicOffsets] = await Promise.all([
      admin.fetchTopicOffsets(topic),
      (async () => {
        await cluster.addTargetTopic(topic);
        await cluster.refreshMetadata();
      })(),
    ]);

    const partMeta = cluster.findTopicPartitionMetadata(topic);
    const leaderMap = new Map(partMeta.map((p) => [p.partitionId, p.leader]));

    const cursors = [];
    for (const o of topicOffsets) {
      if (this.partitionFilter !== null && o.partition !== this.partitionFilter) continue;
      const leader = leaderMap.get(o.partition);
      if (leader === undefined || leader < 0) continue;

      const low = BigInt(o.low);
      const high = BigInt(o.high);
      let next;
      if (startOffset !== null) {
        next = BigInt(startOffset) > low ? BigInt(startOffset) : low;
      } else {
        next = fromBeginning ? low : high;
      }

      cursors.push({
        partition: o.partition,
        leader,
        nextOffset: next,
        high,
      });
    }
    return cursors;
  }

  async _fetchBatchFromCursors(cluster, topic, cursors, maxWaitTime = 300) {
    const byLeader = new Map();
    for (const cur of cursors) {
      if (!byLeader.has(cur.leader)) byLeader.set(cur.leader, []);
      byLeader.get(cur.leader).push(cur);
    }

    const fetched = [];
    for (const [nodeId, list] of byLeader.entries()) {
      const broker = await cluster.findBroker({ nodeId });
      const { responses } = await broker.fetch({
        maxWaitTime,
        minBytes: 1,
        maxBytes: 2 * 1024 * 1024,
        topics: [
          {
            topic,
            partitions: list.map((cItem) => ({
              partition: cItem.partition,
              fetchOffset: cItem.nextOffset.toString(),
              maxBytes: 1024 * 1024,
            })),
          },
        ],
      });

      for (const res of responses) {
        for (const pd of res.partitions) {
          const cur = list.find((x) => x.partition === pd.partition);
          const msgs = pd.messages ?? [];
          if (msgs.length > 0 && cur) {
            const lastOffset = BigInt(msgs[msgs.length - 1].offset);
            cur.nextOffset = lastOffset + 1n;
          }
          for (const m of msgs) {
            fetched.push({ topic, partition: pd.partition, message: m });
          }
        }
      }
    }
    return fetched;
  }

  /**
   * Non-destructive peek: uses direct broker.fetch() without joining any consumer group
   * and without committing any offsets.
   */
  async peek(topic, { fromBeginning = true, limit = null, partition = null, filter = '', startOffset = null } = {}, onUpdate) {
    await this.stop();
    this.topic = topic;
    this.messages = [];
    this.selectedIdx = 0;
    this.jsonScroll = 0;
    this.error = null;
    this.loading = true;
    this.partitionFilter = partition;
    this.startOffset = startOffset !== null && startOffset !== '' ? Number(startOffset) : null;
    this.filterText = filter.toLowerCase();
    onUpdate?.();

    const settings = await getSettings();
    const maxCount = limit ?? settings.defaultFetchLimit;
    this.layoutMode = settings.defaultLayoutMode || 'bottom';
    this.jsonEnvelope = settings.defaultJsonMode === 'full';
    this.sortBy = settings.defaultSortBy || 'time';
    this.sortDir = settings.defaultSortDir || 'asc';

    try {
      const cluster = await kafkaManager.createDirectCluster();
      this.cluster = cluster;
      await cluster.connect();

      const cursors = await this._preparePartitionCursor(
        cluster,
        topic,
        fromBeginning || this.startOffset !== null,
        this.startOffset
      );

      let active = cursors.filter((cur) => cur.nextOffset < cur.high);
      while (active.length > 0 && this.messages.length < maxCount) {
        const batch = await this._fetchBatchFromCursors(cluster, topic, active, 300);
        if (batch.length === 0) break;

        for (const item of batch) {
          if (this.startOffset !== null && Number(item.message.offset) < this.startOffset) continue;
          if (!this._matchesFilter(item.message)) continue;
          this.messages.push(item);
          if (this.messages.length >= maxCount && !this.filterText) break;
        }

        active = cursors.filter((cur) => cur.nextOffset < cur.high);
      }

      this._sortMessages();
    } catch (err) {
      this.error = err.message;
    } finally {
      this.loading = false;
      await this.stop();
      onUpdate?.();
    }
  }

  /**
   * Non-destructive live tail: polls direct broker.fetch() without joining any consumer group
   * and without committing any offsets.
   */
  async startTail(topic, { fromBeginning = false, partition = null, filter = '' } = {}, onUpdate) {
    await this.stop();
    this.topic = topic;
    this.messages = [];
    this.selectedIdx = 0;
    this.jsonScroll = 0;
    this.error = null;
    this.tailing = true;
    this.partitionFilter = partition;
    this.filterText = filter.toLowerCase();
    onUpdate?.();

    const settings = await getSettings();
    const maxBuffer = settings.liveTailMaxBuffer ?? 200;
    this.layoutMode = settings.defaultLayoutMode || 'bottom';
    this.jsonEnvelope = settings.defaultJsonMode === 'full';

    try {
      const cluster = await kafkaManager.createDirectCluster();
      this.cluster = cluster;
      await cluster.connect();

      const cursors = await this._preparePartitionCursor(cluster, topic, fromBeginning, null);

      while (this.tailing && this.cluster === cluster) {
        const batch = await this._fetchBatchFromCursors(cluster, topic, cursors, 400);
        if (batch.length > 0) {
          for (const item of batch) {
            if (!this._matchesFilter(item.message)) continue;
            this.messages.push(item);
            if (this.messages.length > maxBuffer) {
              this.messages.shift();
            }
          }
          this.selectedIdx = Math.max(0, this.messages.length - 1);
          this.jsonScroll = 0;
          onUpdate?.();
        }
        await new Promise((r) => setTimeout(r, 500));
      }
    } catch (err) {
      if (this.tailing) {
        this.error = err.message;
        this.tailing = false;
        onUpdate?.();
      }
    } finally {
      await this.stop();
    }
  }

  _buildTableLines(settings, maxRows, totalWidth, compact) {
    const half = Math.floor(maxRows / 2);
    let winStart = Math.max(0, this.selectedIdx - half);
    const winEnd = Math.min(this.messages.length, winStart + maxRows);
    if (winEnd - winStart < maxRows) {
      winStart = Math.max(0, winEnd - maxRows);
    }

    const tableRows = [];
    for (let i = winStart; i < winEnd; i += 1) {
      const { partition, message } = this.messages[i];
      const ts = formatTimestamp(message.timestamp, settings?.timestampFormat || 'local');
      const keyStr = message.key ? message.key.toString('utf8') : '-';
      const headerCount = message.headers ? Object.keys(message.headers).length : 0;
      const sizeBytes = message.value ? Buffer.byteLength(message.value) : 0;
      const rawVal = message.value ? message.value.toString('utf8').replace(/\s+/g, ' ').trim() : '<null>';

      tableRows.push({
        sel: i === this.selectedIdx ? '▸' : ' ',
        idx: i + 1,
        part: partition,
        offset: message.offset,
        ts,
        key: keyStr,
        hdrs: headerCount > 0 ? `${headerCount}` : '-',
        size: formatBytes(sizeBytes),
        preview: rawVal,
      });
    }

    const arrow = this.sortDir === 'asc' ? '▲' : '▼';
    const mark = (col, base) => (this.sortBy === col ? `${base} ${arrow}` : base);

    if (compact) {
      return formatTableLines(
        [
          { key: 'sel', label: ' ' },
          { key: 'idx', label: '#', align: 'right' },
          { key: 'part', label: mark('part', 'P'), align: 'right' },
          { key: 'offset', label: mark('offset', 'Off'), align: 'right' },
          { key: 'key', label: mark('key', 'Key'), maxWidth: 12 },
        ],
        tableRows,
        this.selectedIdx - winStart,
        { width: totalWidth }
      );
    }

    const tsMax = totalWidth < 86 ? 12 : 20;
    const keyMax = totalWidth < 86 ? 10 : 14;
    const previewWidth = Math.max(10, totalWidth - (tsMax + keyMax + 42));
    return formatTableLines(
      [
        { key: 'sel', label: ' ' },
        { key: 'idx', label: '#', align: 'right' },
        { key: 'part', label: mark('part', 'P'), align: 'right' },
        { key: 'offset', label: mark('offset', 'Offset'), align: 'right' },
        { key: 'ts', label: mark('time', 'Timestamp'), maxWidth: tsMax },
        { key: 'key', label: mark('key', 'Key'), maxWidth: keyMax },
        { key: 'hdrs', label: 'Hdr', align: 'right' },
        { key: 'size', label: mark('size', 'Size'), align: 'right' },
        { key: 'preview', label: 'Payload Preview', maxWidth: previewWidth },
      ],
      tableRows,
      this.selectedIdx - winStart,
      { width: totalWidth }
    );
  }

  _buildGroupedDetailCard(settings, boxWidth, maxLines) {
    const selected = this.messages[this.selectedIdx];
    const { topic, partition, message } = selected;
    const ts = formatTimestamp(message.timestamp, settings?.timestampFormat || 'local');
    const keyStr = message.key ? message.key.toString('utf8') : null;
    const sizeBytes = message.value ? Buffer.byteLength(message.value) : 0;
    const { parsed: parsedVal } = tryParseJson(message.value);

    const headersObj = {};
    if (message.headers) {
      for (const [hk, hv] of Object.entries(message.headers)) {
        headersObj[hk] = hv ? hv.toString('utf8') : null;
      }
    }
    const headerEntries = Object.entries(headersObj);

    const innerWidth = Math.max(24, boxWidth - 2);
    const focusTag = this.detailFocused ? ' [SCROLL MODE: ↑/↓ | Esc: Table] ' : '';
    const headerTitle = ` ◈ Message #${this.selectedIdx + 1} Details${focusTag} `;
    const topDash = Math.max(0, innerWidth - headerTitle.length - 1);
    const borderCol = this.detailFocused ? c.magenta : c.cyan;

    const card = [];
    card.push(borderCol(`╭─${c.bold(c.yellow(headerTitle))}${'─'.repeat(topDash)}╮`));

    const content = [];
    const pretty = settings?.prettyPrintJson !== false;

    if (!this.jsonEnvelope) {
      content.push(
        `${c.bold(c.cyan('▸ Metadata:'))} ${c.dim('Topic=')}${c.bold(topic)} ${c.dim('│ P')}${c.cyan(partition)} ${c.dim('│ Off=')}${c.green(message.offset)} ${c.dim('│ Size=')}${c.yellow(formatBytes(sizeBytes))}`
      );
      content.push(
        `  ${c.dim('Key=')}${keyStr ? c.yellow(keyStr) : c.dim('<null>')} ${c.dim('│ Time=')}${ts}`
      );

      if (headerEntries.length === 0) {
        content.push(`${c.bold(c.magenta('▸ Headers (0):'))} ${c.dim('(none)')}`);
      } else {
        const pairs = headerEntries.map(([k, v]) => `${c.cyan(k)}=${c.green(v ?? 'null')}`);
        content.push(`${c.bold(c.magenta(`▸ Headers (${headerEntries.length}):`))} ${pairs.join(c.dim(' │ '))}`);
      }

      content.push(c.bold(c.green('▸ Payload (JSON):')));
      const payloadLines =
        pretty && typeof parsedVal === 'object' && parsedVal !== null
          ? highlightJson(parsedVal)
          : [message.value ? message.value.toString('utf8') : c.dim('<null>')];
      for (const pl of payloadLines) {
        content.push(`  ${pl}`);
      }
    } else {
      content.push(c.bold(c.magenta('▸ Full Kafka Record (JSON)')));
      const record = {
        topic,
        partition,
        offset: message.offset,
        timestamp: ts,
        size: formatBytes(sizeBytes),
        key: keyStr,
        ...(headerEntries.length > 0 ? { headers: headersObj } : {}),
        value: parsedVal,
      };
      const recLines = pretty ? highlightJson(record) : [JSON.stringify(record)];
      for (const jl of recLines) {
        content.push(`  ${jl}`);
      }
    }

    const bodyAvail = Math.max(4, maxLines - 2);
    const maxScroll = Math.max(0, content.length - bodyAvail);
    if (this.jsonScroll > maxScroll) this.jsonScroll = maxScroll;

    const slice = content.slice(this.jsonScroll, this.jsonScroll + bodyAvail);
    for (let i = 0; i < bodyAvail; i += 1) {
      const line = i < slice.length ? slice[i] : '';
      card.push(`${c.cyan('│')} ${padAnsi(line, innerWidth - 1)}${c.cyan('│')}`);
    }

    const scrollNote =
      content.length > bodyAvail
        ? ` [Lines ${this.jsonScroll + 1}-${Math.min(this.jsonScroll + bodyAvail, content.length)}/${content.length}] `
        : '';
    const botDash = Math.max(0, innerWidth - scrollNote.length);
    card.push(c.cyan(`╰${'─'.repeat(botDash)}${c.yellow(scrollNote)}╯`));

    return card;
  }

  formatLines(settings) {
    const dims = getPanelDimensions();
    const lines = [];

    const statusBadge = this.tailing
      ? c.green('● LIVE TAIL (No Group)')
      : this.loading
        ? c.yellow('⟳ Loading...')
        : c.cyan('○ Peek (No Group)');

    const modeBadge = this.jsonEnvelope ? c.magenta('{ } Full JSON (j)') : c.green('▤ Grouped View (j)');
    const sortArrow = this.sortDir === 'asc' ? '▲' : '▼';
    const sortBadge = c.yellow(`[Sort: ${this.sortBy} ${sortArrow}]`);
    const offsetBadge = this.startOffset !== null ? c.blue(` [Off>=${this.startOffset}]`) : '';

    lines.push(
      `${c.bold(c.cyan(`☰ ${this.topic}`))}  ${statusBadge}  ${modeBadge}  ${sortBadge}${offsetBadge}  ${c.dim(`(${this.messages.length} msgs)`)}`
    );

    if (this.error) {
      lines.push('');
      lines.push(c.red(`✖ ${this.error}`));
      return lines;
    }

    if (this.messages.length === 0) {
      lines.push('');
      lines.push(
        this.loading || this.tailing
          ? c.dim('  ⟳ Fetching messages directly from partition leaders...')
          : c.dim('  No messages found. Press [s] to post a JSON message or [r] to refresh.')
      );
      return lines;
    }

    if (this.selectedIdx >= this.messages.length) {
      this.selectedIdx = Math.max(0, this.messages.length - 1);
    }

    const availHeight = Math.max(10, dims.height - 1);
    const useSide = this.layoutMode === 'side';

    if (useSide) {
      const leftW = Math.min(44, Math.max(32, Math.floor(dims.width * 0.38)));
      const rightW = Math.max(30, dims.width - leftW - 1);
      const maxRows = Math.max(4, availHeight - 4);
      const tableLines = this._buildTableLines(settings, maxRows, leftW, true);
      const cardLines = this._buildGroupedDetailCard(settings, rightW, availHeight);

      for (let i = 0; i < availHeight; i += 1) {
        const l = i < tableLines.length ? tableLines[i] : '';
        const r = i < cardLines.length ? cardLines[i] : '';
        lines.push(`${padAnsi(l, leftW)} ${r}`);
      }
    } else {
      const desiredRows = Math.min(Math.max(this.messages.length, 4), Math.max(4, Math.floor(availHeight * 0.38)));
      const tableLines = this._buildTableLines(settings, desiredRows, dims.width, false);
      const detailHeight = Math.max(8, availHeight - tableLines.length);
      const cardLines = this._buildGroupedDetailCard(settings, dims.width, detailHeight);
      lines.push(...tableLines, ...cardLines);
    }

    return lines;
  }
}
