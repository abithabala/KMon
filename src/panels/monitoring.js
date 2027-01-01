import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { getPanelDimensions, padAnsi, visibleLength } from '../ui/tui.js';

export function createMonitoringPanel() {
  let snap = null;
  let errorMsg = null;
  let timer = null;
  let intervalMs = 3000;
  let scroll = 0;

  let prevClusterSample = null; // { totalMessages: bigint, totalCommitted: bigint, totalLag: bigint, ts: number }
  const prevTopicMsgs = new Map(); // Map<topic, { messages: bigint, ts: number }>
  const prevGroupSamples = new Map(); // Map<groupId, { committed: bigint, lag: bigint, ts: number }>

  function formatRate(deltaBig, dtSec) {
    if (dtSec <= 0.1) return '...';
    const rate = Math.max(0, Number(deltaBig) / dtSec);
    return `${rate.toFixed(1)}/s`;
  }

  function formatTrend(deltaBig) {
    if (deltaBig > 0n) return `↑ +${deltaBig.toString()}`;
    if (deltaBig < 0n) return `↓ ${deltaBig.toString()}`;
    return '→ 0';
  }

  async function poll(ctx) {
    errorMsg = null;
    try {
      const admin = kafkaManager.requireAdmin();
      const settings = await getSettings();
      intervalMs = settings.monitorIntervalMs;
      const nowMs = Date.now();

      const [cluster, topicNames, groupsRes] = await Promise.all([
        admin.describeCluster(),
        admin.listTopics(),
        admin.listGroups(),
      ]);

      const internalCount = topicNames.filter((t) => t.startsWith('__')).length;
      const visibleTopics = settings.showInternalTopics
        ? topicNames
        : topicNames.filter((t) => !t.startsWith('__'));

      let totalPartitions = 0;
      let underReplicated = 0;
      let offlinePartitions = 0;
      let totalMessages = 0n;
      const topicStats = [];

      if (visibleTopics.length > 0) {
        const [meta, offsetResults] = await Promise.all([
          admin.fetchTopicMetadata({ topics: visibleTopics }),
          Promise.all(
            visibleTopics.map((t) =>
              admin
                .fetchTopicOffsets(t)
                .then((offsets) => ({ topic: t, offsets }))
                .catch(() => ({ topic: t, offsets: [] }))
            )
          ),
        ]);

        const offsetMap = new Map(offsetResults.map((r) => [r.topic, r.offsets]));

        for (const t of meta.topics) {
          totalPartitions += t.partitions.length;
          let tUnderRep = 0;
          for (const p of t.partitions) {
            if (p.isr.length < p.replicas.length) {
              underReplicated += 1;
              tUnderRep += 1;
            }
            if (p.leader === null || p.leader === undefined || p.leader < 0 || p.isr.length === 0) {
              offlinePartitions += 1;
            }
          }

          let tMsgs = 0n;
          for (const o of offsetMap.get(t.name) ?? []) {
            const low = BigInt(o.low);
            const high = BigInt(o.high);
            if (high > low) tMsgs += high - low;
          }
          totalMessages += tMsgs;

          const prevT = prevTopicMsgs.get(t.name);
          const rateIn = prevT ? formatRate(tMsgs - prevT.messages, (nowMs - prevT.ts) / 1000) : '...';
          prevTopicMsgs.set(t.name, { messages: tMsgs, ts: nowMs });

          topicStats.push({
            name: t.name,
            partitions: t.partitions.length,
            rf: t.partitions[0]?.replicas?.length ?? 0,
            underRepl: tUnderRep,
            rateIn,
            messages: tMsgs,
          });
        }
      }

      topicStats.sort((a, b) => (b.messages > a.messages ? 1 : b.messages < a.messages ? -1 : 0));

      // Consumer group state & lag breakdown (up to 15 groups for speed)
      const groupIds = groupsRes.groups.map((g) => g.groupId).slice(0, 15);
      let activeGroups = 0;
      let emptyGroups = 0;
      let totalClusterLag = 0n;
      let totalClusterCommitted = 0n;
      const groupLagRows = [];

      if (groupIds.length > 0) {
        try {
          const [desc, offsetsList] = await Promise.all([
            admin.describeGroups(groupIds),
            Promise.all(
              groupIds.map((gid) =>
                admin
                  .fetchOffsets({ groupId: gid })
                  .then((topics) => ({ gid, topics }))
                  .catch(() => ({ gid, topics: [] }))
              )
            ),
          ]);

          const stateMap = new Map((desc.groups ?? []).map((g) => [g.groupId, g.state]));
          for (const g of desc.groups ?? []) {
            if (g.state === 'Stable') activeGroups += 1;
            else emptyGroups += 1;
          }

          // Collect high watermarks for any topic referenced by groups
          const refTopics = new Set();
          for (const entry of offsetsList) {
            for (const t of entry.topics) refTopics.add(t.topic);
          }

          const refHighMap = new Map();
          await Promise.all(
            Array.from(refTopics).map(async (tName) => {
              const found = topicStats.find((ts) => ts.name === tName);
              if (found) {
                // Already fetched above? We only kept sum; fetch or reuse offsetMap if available
              }
              try {
                const offs = await admin.fetchTopicOffsets(tName);
                refHighMap.set(tName, new Map(offs.map((o) => [o.partition, BigInt(o.high)])));
              } catch {
                refHighMap.set(tName, new Map());
              }
            })
          );

          for (const entry of offsetsList) {
            let gLag = 0n;
            let gComm = 0n;
            for (const t of entry.topics) {
              const hMap = refHighMap.get(t.topic) ?? new Map();
              for (const p of t.partitions) {
                const commRaw = BigInt(p.offset);
                const comm = commRaw < 0n ? 0n : commRaw;
                const high = hMap.get(p.partition) ?? 0n;
                gComm += comm;
                if (commRaw < 0n) gLag += high;
                else if (high > comm) gLag += high - comm;
              }
            }
            totalClusterLag += gLag;
            totalClusterCommitted += gComm;

            const prevG = prevGroupSamples.get(entry.gid);
            const gRate = prevG ? formatRate(gComm - prevG.committed, (nowMs - prevG.ts) / 1000) : '...';
            const gTrend = prevG ? formatTrend(gLag - prevG.lag) : '...';
            prevGroupSamples.set(entry.gid, { committed: gComm, lag: gLag, ts: nowMs });

            groupLagRows.push({
              groupId: entry.gid,
              state: stateMap.get(entry.gid) || '-',
              topics: entry.topics.length,
              rateOut: gRate,
              trend: gTrend,
              lag: gLag,
            });
          }
          groupLagRows.sort((a, b) => (b.lag > a.lag ? 1 : b.lag < a.lag ? -1 : 0));
        } catch {
          // Ignore group describe errors
        }
      }

      const hasController =
        cluster.controller !== null && cluster.controller !== undefined && cluster.controller >= 0;

      let healthStatus = 'HEALTHY';
      if (cluster.brokers.length === 0 || !hasController || offlinePartitions > 0) {
        healthStatus = 'CRITICAL';
      } else if (underReplicated > 0) {
        healthStatus = 'DEGRADED';
      }

      let prodRate = '...';
      let consRate = '...';
      let lagTrend = '...';
      let lagDelta = 0n;
      if (prevClusterSample) {
        const dt = (nowMs - prevClusterSample.ts) / 1000;
        prodRate = formatRate(totalMessages - prevClusterSample.totalMessages, dt);
        consRate = formatRate(totalClusterCommitted - prevClusterSample.totalCommitted, dt);
        lagDelta = totalClusterLag - prevClusterSample.totalLag;
        lagTrend = formatTrend(lagDelta);
      }
      prevClusterSample = {
        totalMessages,
        totalCommitted: totalClusterCommitted,
        totalLag: totalClusterLag,
        ts: nowMs,
      };

      snap = {
        updatedAt: new Date().toLocaleTimeString(),
        clusterId: cluster.clusterId || 'n/a',
        controller: cluster.controller,
        hasController,
        brokers: cluster.brokers.slice().sort((a, b) => a.nodeId - b.nodeId),
        totalTopicsAll: topicNames.length,
        visibleTopicCount: visibleTopics.length,
        internalCount,
        totalPartitions,
        underReplicated,
        offlinePartitions,
        totalMessages: totalMessages.toString(),
        prodRate,
        consRate,
        lagTrend,
        lagDelta,
        topTopics: topicStats.slice(0, 6).map((t) => ({
          ...t,
          messages: t.messages.toString(),
        })),
        groupCount: groupsRes.groups.length,
        activeGroups,
        emptyGroups,
        totalClusterLag: totalClusterLag.toString(),
        topLagGroups: groupLagRows.slice(0, 5).map((g) => ({
          ...g,
          lag: g.lag.toString(),
        })),
        healthStatus,
      };
    } catch (err) {
      snap = null;
      errorMsg = err.message;
    }
    ctx?.redraw();
  }

  return {
    title: '∿ 8. Admin Dashboard & Monitoring',
    getFooterHint: () => `Auto-refresh ${intervalMs / 1000}s  ↑/↓: Scroll  r: Refresh Now  ←/Esc: Menu`,
    async onActivate(ctx) {
      scroll = 0;
      await poll(ctx);
      if (timer) clearInterval(timer);
      timer = setInterval(() => {
        poll(ctx);
      }, intervalMs);
    },
    async onDeactivate() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
    },
    render() {
      if (errorMsg) {
        return { lines: [c.red(`✖ ${errorMsg}`)], scroll: 0 };
      }
      if (!snap) {
        return { lines: [c.dim('Collecting cluster admin metrics...')], scroll: 0 };
      }

      const healthBadge =
        snap.healthStatus === 'HEALTHY'
          ? c.green('● HEALTHY (Cluster Alive)')
          : snap.healthStatus === 'DEGRADED'
            ? c.yellow('▲ DEGRADED (Under-Replicated Partitions)')
            : c.red('✖ CRITICAL (Offline Partitions / No Controller)');

      const controllerLine = snap.hasController
        ? c.green(`● ACTIVE (Broker ${snap.controller})`)
        : c.red('✖ MISSING (No Active Controller)');

      const trendStyled =
        snap.lagDelta > 0n
          ? c.red(snap.lagTrend)
          : snap.lagDelta < 0n
            ? c.green(snap.lagTrend)
            : c.cyan(snap.lagTrend);

      const boxW = Math.max(60, getPanelDimensions().width);
      const innerW = boxW - 2;
      const colW = Math.floor((innerW - 1) / 2);
      const rightColW = innerW - colW - 1;

      const kvRow = (lKey, lVal, rKey, rVal) => {
        const left = padAnsi(` ${c.dim(lKey.padEnd(15))} ${lVal}`, colW);
        const right = padAnsi(` ${c.dim(rKey.padEnd(15))} ${rVal}`, rightColW);
        return `${c.cyan('│')}${left}${c.dim('│')}${right}${c.cyan('│')}`;
      };

      const cardTitle = ' ◈ Cluster Overview ';
      const topDash = Math.max(0, innerW - cardTitle.length - 1);

      const healthLeft = `${c.bold('Cluster Health :')} ${healthBadge}`;
      const updatedPill = `\x1b[46m\x1b[30m\x1b[1m ⟳ Updated: ${snap.updatedAt} \x1b[0m`;
      const topGap = Math.max(2, boxW - visibleLength(healthLeft) - visibleLength(updatedPill));

      const underReplTxt = snap.underReplicated > 0 ? c.yellow(snap.underReplicated) : c.green('0');
      const offlineTxt = snap.offlinePartitions > 0 ? c.red(snap.offlinePartitions) : c.green('0');
      const lagTxt = snap.totalClusterLag !== '0' ? c.yellow(snap.totalClusterLag) : c.green('0');

      const lines = [
        `${healthLeft}${' '.repeat(topGap)}${updatedPill}`,
        '',
        c.cyan(`╭─${c.bold(c.yellow(cardTitle))}${'─'.repeat(topDash)}╮`),
        kvRow('Cluster ID:', c.cyan(snap.clusterId), 'Controller:', controllerLine),
        kvRow(
          'Online Brokers:',
          snap.brokers.length > 0 ? c.green(snap.brokers.length) : c.red('0'),
          'Topics:',
          `${c.bold(snap.visibleTopicCount)} ${c.dim(`(+${snap.internalCount} internal)`)}`
        ),
        kvRow('Partitions:', c.bold(snap.totalPartitions), 'Under-Repl/Off:', `${underReplTxt} / ${offlineTxt}`),
        kvRow(
          'Throughput:',
          `${c.green(`In ${snap.prodRate}`)} ${c.dim('/')} ${c.cyan(`Out ${snap.consRate}`)}`,
          'Total Messages:',
          c.bold(c.cyan(snap.totalMessages))
        ),
        kvRow(
          'Consumer Grps:',
          `${c.bold(snap.groupCount)} ${c.dim(`(${snap.activeGroups} stable, ${snap.emptyGroups} other)`)}`,
          'Total Lag:',
          `${lagTxt} ${c.dim('(')}${trendStyled}${c.dim(')')}`
        ),
        c.cyan(`╰${'─'.repeat(innerW)}╯`),
        '',
        c.bold(c.magenta('▸ Top Lagging Consumer Groups (Rate & Trend)')),
        ...formatTableLines(
          [
            { key: 'groupId', label: 'Group ID', maxWidth: 28 },
            { key: 'state', label: 'State', maxWidth: 10 },
            { key: 'topics', label: 'Top', align: 'right' },
            { key: 'rateOut', label: 'Out/s', align: 'right' },
            { key: 'trend', label: 'Trend', align: 'right' },
            { key: 'lag', label: 'Total Lag', align: 'right' },
          ],
          snap.topLagGroups
        ),
        '',
        c.bold(c.yellow('▸ Top Topics by Message Count & Produce Rate')),
        ...formatTableLines(
          [
            { key: 'name', label: 'Topic', maxWidth: 28 },
            { key: 'partitions', label: 'Parts', align: 'right' },
            { key: 'rf', label: 'RF', align: 'right' },
            { key: 'underRepl', label: 'Under-Repl', align: 'right' },
            { key: 'rateIn', label: 'In/s', align: 'right' },
            { key: 'messages', label: 'Messages', align: 'right' },
          ],
          snap.topTopics
        ),
        '',
        c.bold(c.cyan('▸ Cluster Brokers')),
        ...formatTableLines(
          [
            { key: 'nodeId', label: 'ID', align: 'right' },
            { key: 'host', label: 'Host' },
            { key: 'port', label: 'Port', align: 'right' },
            { key: 'rack', label: 'Rack' },
            { key: 'role', label: 'Role' },
          ],
          snap.brokers.map((b) => ({
            nodeId: b.nodeId,
            host: b.host,
            port: b.port,
            rack: b.rack ?? '-',
            role: b.nodeId === snap.controller ? 'Controller' : 'Broker',
          }))
        ),
      ];
      return { lines, scroll };
    },
    async handleKey(key, ctx) {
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
        await poll(ctx);
        return true;
      }
      return false;
    },
  };
}
