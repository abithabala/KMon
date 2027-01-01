import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { promptBottomConfirm, promptBottomInput } from '../ui/tui.js';

function formatEta(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) return '-';
  if (seconds < 1) return '<1s';
  const s = Math.round(seconds);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const remS = s % 60;
  if (m < 60) return `${m}m ${remS}s`;
  const h = Math.floor(m / 60);
  const remM = m % 60;
  return `${h}h ${remM}m`;
}

function computeEtaAndRate(lagBig, prevSample, currCommitted, currHigh, nowMs) {
  if (lagBig === 0n) {
    return { rateStr: prevSample ? `${Math.max(0, Number(currCommitted - prevSample.committed) / Math.max(0.1, (nowMs - prevSample.ts) / 1000)).toFixed(1)}/s` : '-', etaStr: '0s (ok)' };
  }
  if (!prevSample) {
    return { rateStr: '...', etaStr: 'calc...' };
  }
  const dt = (nowMs - prevSample.ts) / 1000;
  if (dt <= 0.1) return { rateStr: '...', etaStr: 'calc...' };

  const consumed = Number(currCommitted - prevSample.committed);
  const produced = Number(currHigh - prevSample.high);
  const consumeRate = Math.max(0, consumed / dt);
  const produceRate = Math.max(0, produced / dt);
  const netCatchup = consumeRate - produceRate;

  const rateStr = `${consumeRate.toFixed(1)}/s`;
  if (netCatchup > 0.05) {
    return { rateStr, etaStr: formatEta(Number(lagBig) / netCatchup) };
  }
  if (consumeRate > 0.05 && netCatchup <= 0.05) {
    return { rateStr, etaStr: 'growing' };
  }
  return { rateStr: '0.0/s', etaStr: 'stalled' };
}

export function createGroupsPanel() {
  let groups = [];
  let selectedIdx = 0;
  let errorMsg = null;
  let detail = null;
  let scroll = 0;
  let liveMode = true;
  let timer = null;
  let intervalMs = 3000;

  // Previous samples for rate & ETA calculation: Map<key, { committed: bigint, high: bigint, ts: number }>
  const prevGroupSamples = new Map();
  const prevPartSamples = new Map();

  async function fetchGroupLagSnapshot(admin, groupId, nowMs) {
    const [descRes, committedTopics] = await Promise.all([
      admin.describeGroups([groupId]),
      admin.fetchOffsets({ groupId }),
    ]);

    const group = descRes.groups?.[0];
    const topicOffsetsList = await Promise.all(
      committedTopics.map((t) =>
        admin
          .fetchTopicOffsets(t.topic)
          .then((offsets) => ({ topic: t.topic, offsets }))
          .catch(() => ({ topic: t.topic, offsets: [] }))
      )
    );
    const topicHighMap = new Map(
      topicOffsetsList.map((entry) => [
        entry.topic,
        new Map(entry.offsets.map((o) => [o.partition, BigInt(o.high)])),
      ])
    );

    let totalLag = 0n;
    let totalCommitted = 0n;
    let totalHigh = 0n;
    const topicSummaryMap = new Map();
    const lagRows = [];

    for (const t of committedTopics) {
      const highMap = topicHighMap.get(t.topic) ?? new Map();
      let tLag = 0n;
      let tCommitted = 0n;
      let tHigh = 0n;

      for (const p of t.partitions.slice().sort((a, b) => a.partition - b.partition)) {
        const committedRaw = BigInt(p.offset);
        const committed = committedRaw < 0n ? 0n : committedRaw;
        const high = highMap.get(p.partition) ?? 0n;
        const lag = committedRaw < 0n ? high : high >= committed ? high - committed : 0n;

        totalLag += lag;
        totalCommitted += committed;
        totalHigh += high;
        tLag += lag;
        tCommitted += committed;
        tHigh += high;

        const pKey = `${groupId}:${t.topic}:${p.partition}`;
        const prevP = prevPartSamples.get(pKey);
        const { rateStr, etaStr } = computeEtaAndRate(lag, prevP, committed, high, nowMs);
        prevPartSamples.set(pKey, { committed, high, ts: nowMs });

        lagRows.push({
          topic: t.topic,
          partition: p.partition,
          committed: committedRaw < 0n ? '-' : committed.toString(),
          high: high.toString(),
          lag: lag.toString(),
          rate: rateStr,
          eta: etaStr,
        });
      }

      topicSummaryMap.set(t.topic, {
        topic: t.topic,
        partitions: t.partitions.length,
        committed: tCommitted.toString(),
        high: tHigh.toString(),
        lag: tLag.toString(),
      });
    }

    const gPrev = prevGroupSamples.get(groupId);
    const { rateStr: groupRate, etaStr: groupEta } = computeEtaAndRate(
      totalLag,
      gPrev,
      totalCommitted,
      totalHigh,
      nowMs
    );
    prevGroupSamples.set(groupId, { committed: totalCommitted, high: totalHigh, ts: nowMs });

    return {
      group,
      totalLag,
      groupRate,
      groupEta,
      topicRows: Array.from(topicSummaryMap.values()),
      lagRows,
    };
  }

  async function loadGroups(ctx) {
    errorMsg = null;
    try {
      const admin = kafkaManager.requireAdmin();
      const settings = await getSettings();
      intervalMs = settings.monitorIntervalMs;
      const nowMs = Date.now();

      const res = await admin.listGroups();
      const sortedIds = res.groups
        .map((g) => g.groupId)
        .sort((a, b) => a.localeCompare(b))
        .slice(0, 20);

      const snapshots = await Promise.all(
        sortedIds.map((gid) =>
          fetchGroupLagSnapshot(admin, gid, nowMs).catch(() => null)
        )
      );

      groups = snapshots
        .filter(Boolean)
        .map((s) => ({
          groupId: s.group.groupId,
          state: s.group.state || '-',
          members: s.group.members?.length ?? 0,
          topics: s.topicRows.length,
          totalLag: s.totalLag.toString(),
          rate: s.groupRate,
          eta: s.groupEta,
        }));

      if (selectedIdx >= groups.length) selectedIdx = Math.max(0, groups.length - 1);
    } catch (err) {
      groups = [];
      errorMsg = err.message;
    }
    ctx?.redraw();
  }

  async function inspectGroup(groupId, ctx) {
    errorMsg = null;
    try {
      const admin = kafkaManager.requireAdmin();
      const snap = await fetchGroupLagSnapshot(admin, groupId, Date.now());
      if (!snap.group) {
        errorMsg = `Group "${groupId}" not found.`;
        return;
      }
      detail = snap;
    } catch (err) {
      errorMsg = err.message;
    }
    ctx?.redraw();
  }

  function startTimer(ctx) {
    stopTimer();
    if (!liveMode) return;
    timer = setInterval(() => {
      if (detail) {
        inspectGroup(detail.group.groupId, ctx);
      } else {
        loadGroups(ctx);
      }
    }, intervalMs);
  }

  function stopTimer() {
    if (timer) {
      clearInterval(timer);
      timer = null;
    }
  }

  return {
    title: '◎ 7. Consumer Groups & Lag',
    getFooterHint: () =>
      detail
        ? `↑/↓: Scroll  l: Live(${liveMode ? 'ON' : 'OFF'})  x: Reset Offsets  r: Refresh  ←/Esc: Groups`
        : `↑/↓: Select  Enter: Lag Detail  l: Live(${liveMode ? 'ON' : 'OFF'})  d: Delete  r: Refresh  ←/Esc: Menu`,
    async onActivate(ctx) {
      detail = null;
      scroll = 0;
      await ctx.withLoader('Loading consumer groups & lag...', () => loadGroups(ctx));
      startTimer(ctx);
    },
    async onDeactivate() {
      stopTimer();
    },
    render() {
      if (errorMsg) {
        return { lines: [c.red(`✖ ${errorMsg}`)], scroll: 0 };
      }

      const liveBadge = liveMode
        ? c.green(`● LIVE (${intervalMs / 1000}s)`)
        : c.dim('○ Paused');

      if (detail) {
        const g = detail.group;
        const lagColor = detail.totalLag > 0n ? c.yellow(detail.totalLag.toString()) : c.green('0');
        const lines = [
          `${c.bold(c.cyan(`◎ Group: ${g.groupId}`))}  ${liveBadge}`,
          `State: ${c.bold(g.state)}  │  Members: ${g.members.length}  │  Total Lag: ${lagColor}  │  Rate: ${c.cyan(detail.groupRate)}  │  ETA: ${c.magenta(detail.groupEta)}`,
          '',
          c.bold(c.yellow('▸ Lag by Topic')),
          ...formatTableLines(
            [
              { key: 'topic', label: 'Topic', maxWidth: 32 },
              { key: 'partitions', label: 'Parts', align: 'right' },
              { key: 'committed', label: 'Committed', align: 'right' },
              { key: 'high', label: 'Log End', align: 'right' },
              { key: 'lag', label: 'Lag', align: 'right' },
            ],
            detail.topicRows
          ),
          '',
          c.bold(c.cyan('▸ Lag by Partition (with Rate & ETA)')),
          ...formatTableLines(
            [
              { key: 'topic', label: 'Topic', maxWidth: 26 },
              { key: 'partition', label: 'P', align: 'right' },
              { key: 'committed', label: 'Committed', align: 'right' },
              { key: 'high', label: 'Log End', align: 'right' },
              { key: 'lag', label: 'Lag', align: 'right' },
              { key: 'rate', label: 'Rate', align: 'right' },
              { key: 'eta', label: 'ETA', align: 'right' },
            ],
            detail.lagRows
          ),
        ];
        return { lines, scroll };
      }

      const lines = [
        `${c.dim(`Showing ${groups.length} consumer group(s)`)}  ${liveBadge}`,
        '',
        ...formatTableLines(
          [
            { key: 'groupId', label: 'Group ID', maxWidth: 30 },
            { key: 'state', label: 'State', maxWidth: 12 },
            { key: 'members', label: 'Mem', align: 'right' },
            { key: 'topics', label: 'Top', align: 'right' },
            { key: 'totalLag', label: 'Total Lag', align: 'right' },
            { key: 'rate', label: 'Rate', align: 'right' },
            { key: 'eta', label: 'ETA', align: 'right' },
          ],
          groups,
          selectedIdx
        ),
        '',
        c.dim('Actions: [Enter] Inspect Topic/Partition Lag & ETA  [l] Toggle Live  [d] Delete  [r] Refresh'),
      ];
      return { lines, scroll: 0 };
    },
    async handleKey(key, ctx) {
      if (key.name === 'l') {
        liveMode = !liveMode;
        if (liveMode) startTimer(ctx);
        else stopTimer();
        return true;
      }

      if (detail) {
        if (key.name === 'up' || key.name === 'k') {
          scroll = Math.max(0, scroll - 1);
          return true;
        }
        if (key.name === 'down' || key.name === 'j') {
          scroll += 1;
          return true;
        }
        if (key.name === 'pageup') {
          scroll = Math.max(0, scroll - 8);
          return true;
        }
        if (key.name === 'pagedown') {
          scroll += 8;
          return true;
        }
        if (key.name === 'r') {
          await inspectGroup(detail.group.groupId, ctx);
          return true;
        }
        if (key.name === 'x') {
          try {
            kafkaManager.requireWritable('Reset offsets');
          } catch (err) {
            ctx.setToast(c.yellow(err.message));
            return true;
          }
          const topic = await promptBottomInput('Topic to reset offsets for', '');
          if (!topic) return true;
          const pos = await promptBottomInput('Reset to (earliest | latest)', 'earliest');
          if (pos === null) return true;
          const earliest = pos !== 'latest';
          if (await promptBottomConfirm(`Reset "${detail.group.groupId}" on "${topic}" to ${earliest ? 'earliest' : 'latest'}?`, false)) {
            try {
              const admin = kafkaManager.requireAdmin();
              await admin.resetOffsets({ groupId: detail.group.groupId, topic, earliest });
              await inspectGroup(detail.group.groupId, ctx);
              ctx.setToast(c.green('✔ Offsets reset.'));
            } catch (err) {
              ctx.setToast(c.red(`✖ ${err.message}`));
            }
          }
          return true;
        }
        if (key.name === 'left' || key.name === 'escape') {
          detail = null;
          scroll = 0;
          await loadGroups(ctx);
          return true;
        }
        return false;
      }

      if (key.name === 'up' || key.name === 'k') {
        if (selectedIdx > 0) selectedIdx -= 1;
        return true;
      }
      if (key.name === 'down' || key.name === 'j') {
        if (selectedIdx < groups.length - 1) selectedIdx += 1;
        return true;
      }
      if (key.name === 'r') {
        await loadGroups(ctx);
        return true;
      }

      const target = groups[selectedIdx];
      if (!target) return false;

      if (key.name === 'enter') {
        scroll = 0;
        await inspectGroup(target.groupId, ctx);
        return true;
      }
      if (key.name === 'd') {
        try {
          kafkaManager.requireWritable('Delete consumer group');
        } catch (err) {
          ctx.setToast(c.yellow(err.message));
          return true;
        }
        if (await promptBottomConfirm(`Delete consumer group "${target.groupId}"?`, false)) {
          try {
            const admin = kafkaManager.requireAdmin();
            await admin.deleteGroups([target.groupId]);
            await loadGroups(ctx);
            ctx.setToast(c.yellow(`Deleted "${target.groupId}".`));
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
