import pkg from 'kafkajs';
import { getSettings } from '../config/store.js';
import { kafkaManager } from '../kafka/client.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { getPanelDimensions, padAnsi } from '../ui/tui.js';

const { AssignerProtocol } = pkg;

function decodeAssignedPartitionCount(member) {
  try {
    if (!member?.memberAssignment || member.memberAssignment.length === 0) return 0;
    const decoded = AssignerProtocol.MemberAssignment.decode(member.memberAssignment);
    if (!decoded?.assignment) return 0;
    return Object.values(decoded.assignment).reduce((sum, parts) => sum + (parts?.length ?? 0), 0);
  } catch {
    return null;
  }
}

/**
 * Automated Diagnostic Engine covering all 10 operational consumer-group rules.
 */
export function diagnoseGroupSnapshot({
  group,
  totalLag,
  totalCommitted = 0n,
  totalHigh = 0n,
  totalTopicPartitions,
  prevSample = null,
  rebalanceStreak = 0,
  rebalanceEvents = 0,
  stallStreak = 0,
}) {
  const issues = [];
  const state = group.state || 'Unknown';
  const memberCount = group.members?.length ?? 0;

  const lagDelta = prevSample ? totalLag - prevSample.totalLag : 0n;
  const committedDelta = prevSample ? totalCommitted - prevSample.totalCommitted : 0n;
  const highDelta = prevSample ? totalHigh - prevSample.totalHigh : 0n;

  // 1. Rebalance stuck
  if (state === 'PreparingRebalance' || state === 'CompletingRebalance') {
    issues.push({
      severity: 'CRITICAL',
      code: rebalanceStreak > 1 ? 'REBALANCE_STUCK' : 'REBALANCING',
      detail: `Group remains in "${state}" (${memberCount} member(s)).`,
      fix: 'Investigate membership and coordinator issues; check hanging consumers and session timeouts.',
    });
  }

  // 2. Frequent rebalancing
  if (rebalanceEvents >= 2) {
    issues.push({
      severity: 'WARNING',
      code: 'FREQUENT_REBALANCING',
      detail: `Rebalance events occurred ${rebalanceEvents} times during monitoring.`,
      fix: 'Investigate session.timeout.ms / max.poll.interval.ms and unstable consumer membership.',
    });
  }

  // 3. Empty group with lag
  if ((state === 'Empty' || state === 'Dead' || memberCount === 0) && totalLag > 0n) {
    issues.push({
      severity: 'CRITICAL',
      code: 'EMPTY_WITH_LAG',
      detail: `No active members ("${state}") while ${totalLag.toString()} unconsumed messages exist.`,
      fix: 'Restart or investigate consumers (or reset offsets in [7. Consumer Groups → x] if obsolete).',
    });
  }

  // 4. Too many consumers
  if (totalTopicPartitions > 0 && memberCount > totalTopicPartitions) {
    issues.push({
      severity: 'WARNING',
      code: 'TOO_MANY_CONSUMERS',
      detail: `${memberCount} active members exceed ${totalTopicPartitions} available partition(s).`,
      fix: `Reduce consumer instances to ≤ ${totalTopicPartitions} (or increase partitions).`,
    });
  }

  // 5. Too few consumers
  if (
    state === 'Stable' &&
    memberCount > 0 &&
    totalTopicPartitions > memberCount &&
    (totalLag > 0n && (lagDelta > 0n || totalLag > 100n))
  ) {
    issues.push({
      severity: 'WARNING',
      code: 'TOO_FEW_CONSUMERS',
      detail: `Only ${memberCount} member(s) for ${totalTopicPartitions} partition(s) with lag=${totalLag.toString()}.`,
      fix: `Increase consumer instances (up to ${totalTopicPartitions}) to parallelize workload.`,
    });
  }

  // 6. Consumer lag increasing
  if (prevSample && lagDelta > 0n) {
    issues.push({
      severity: 'CRITICAL',
      code: 'LAG_INCREASING',
      detail: `Lag grew by +${lagDelta.toString()} (total lag: ${totalLag.toString()}).`,
      fix: 'Scale consumers or optimize message processing throughput.',
    });
  }

  // 7. Uneven partition assignment & 8. Stale members
  if (state === 'Stable' && memberCount > 0) {
    const counts = group.members
      .map((m) => decodeAssignedPartitionCount(m))
      .filter((cnt) => cnt !== null);

    if (counts.length > 0) {
      const idleMembers = counts.filter((cnt) => cnt === 0).length;
      if (idleMembers > 0 && memberCount <= totalTopicPartitions) {
        issues.push({
          severity: 'WARNING',
          code: 'STALE_MEMBERS',
          detail: `${idleMembers} of ${memberCount} member(s) have 0 assigned partitions (missing activity).`,
          fix: 'Investigate consumer health, heartbeats, and zombie pods.',
        });
      }

      if (counts.length > 1) {
        const minP = Math.min(...counts);
        const maxP = Math.max(...counts);
        if (maxP - minP > 1) {
          issues.push({
            severity: 'WARNING',
            code: 'UNEVEN_ASSIGNMENT',
            detail: `Uneven partition ownership across members (min=${minP}, max=${maxP} partitions).`,
            fix: 'Review assignment strategy (prefer CooperativeStickyAssignor).',
          });
        }
      }
    }
  } else if (state === 'Dead' && totalLag === 0n) {
    issues.push({
      severity: 'WARNING',
      code: 'STALE_MEMBERS',
      detail: 'Group state is "Dead" with 0 lag (stale group metadata).',
      fix: 'Investigate consumer health or clean up group in [7. Consumer Groups → d].',
    });
  }

  // 9. Offset not committing (Stable group, new messages produced, committed unchanged)
  if (state === 'Stable' && memberCount > 0 && prevSample && committedDelta === 0n && highDelta > 0n) {
    issues.push({
      severity: 'CRITICAL',
      code: 'OFFSET_NOT_COMMITTING',
      detail: `Committed offset unchanged while +${highDelta.toString()} new messages arrived.`,
      fix: 'Check application processing and offset commit logic (auto-commit / commitSync).',
    });
  }

  // 10. Consumer inactive (Stable group with lag > 0, no commit progress across polls)
  if (state === 'Stable' && memberCount > 0 && totalLag > 0n && stallStreak >= 2) {
    issues.push({
      severity: 'CRITICAL',
      code: 'CONSUMER_INACTIVE',
      detail: `Members stopped making offset progress for ${stallStreak} consecutive checks (lag=${totalLag.toString()}).`,
      fix: 'Investigate application deadlocks, slow downstream calls, or broker connectivity.',
    });
  }

  const hasCrit = issues.some((i) => i.severity === 'CRITICAL');
  const hasWarn = issues.some((i) => i.severity === 'WARNING');
  const overall = hasCrit ? 'CRITICAL' : hasWarn ? 'WARNING' : 'OK';

  return {
    groupId: group.groupId,
    state,
    memberCount,
    totalTopicPartitions,
    totalLag,
    overall,
    issues,
  };
}

export function createDiagnosisPanel() {
  let results = [];
  let selectedIdx = 0;
  let issuesOnly = false;
  let liveScan = true;
  let timer = null;
  let intervalMs = 3000;
  let errorMsg = null;

  const prevSamples = new Map(); // Map<groupId, { totalLag, totalCommitted, totalHigh, state }>
  const rebalanceCounts = new Map();
  const rebalanceEventCounts = new Map();
  const stallStreaks = new Map();

  async function runDiagnosis(ctx) {
    errorMsg = null;
    try {
      const admin = kafkaManager.requireAdmin();
      const settings = await getSettings();
      intervalMs = settings.monitorIntervalMs;

      const listRes = await admin.listGroups();
      const groupIds = listRes.groups.map((g) => g.groupId).sort((a, b) => a.localeCompare(b));

      if (groupIds.length === 0) {
        results = [];
        ctx?.redraw();
        return;
      }

      const [descRes, offsetsList] = await Promise.all([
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

      const allTopics = new Set();
      for (const entry of offsetsList) {
        for (const t of entry.topics) allTopics.add(t.topic);
      }
      const topicArr = Array.from(allTopics);

      const topicHighMap = new Map();
      const topicPartCountMap = new Map();
      if (topicArr.length > 0) {
        const [meta, offsRes] = await Promise.all([
          admin.fetchTopicMetadata({ topics: topicArr }),
          Promise.all(
            topicArr.map((t) =>
              admin
                .fetchTopicOffsets(t)
                .then((offsets) => ({ t, offsets }))
                .catch(() => ({ t, offsets: [] }))
            )
          ),
        ]);
        for (const tm of meta.topics) {
          topicPartCountMap.set(tm.name, tm.partitions.length);
        }
        for (const item of offsRes) {
          topicHighMap.set(item.t, new Map(item.offsets.map((o) => [o.partition, BigInt(o.high)])));
        }
      }

      const offsetsByGroup = new Map(offsetsList.map((e) => [e.gid, e.topics]));
      const diagnosed = [];

      for (const group of descRes.groups ?? []) {
        const gid = group.groupId;
        const committedTopics = offsetsByGroup.get(gid) ?? [];
        let totalLag = 0n;
        let totalCommitted = 0n;
        let totalHigh = 0n;
        let totalTopicPartitions = 0;

        for (const ct of committedTopics) {
          totalTopicPartitions += topicPartCountMap.get(ct.topic) ?? ct.partitions.length;
          const hMap = topicHighMap.get(ct.topic) ?? new Map();
          for (const p of ct.partitions) {
            const commRaw = BigInt(p.offset);
            const comm = commRaw < 0n ? 0n : commRaw;
            const high = hMap.get(p.partition) ?? 0n;
            totalCommitted += comm;
            totalHigh += high;
            if (commRaw < 0n) totalLag += high;
            else if (high > comm) totalLag += high - comm;
          }
        }

        const prev = prevSamples.get(gid) ?? null;
        const isRebal =
          group.state === 'PreparingRebalance' || group.state === 'CompletingRebalance';
        const streak = isRebal ? (rebalanceCounts.get(gid) ?? 0) + 1 : 0;
        rebalanceCounts.set(gid, streak);

        let rebalEvents = rebalanceEventCounts.get(gid) ?? 0;
        if (isRebal && prev && prev.state !== group.state) {
          rebalEvents += 1;
          rebalanceEventCounts.set(gid, rebalEvents);
        }

        let stall = stallStreaks.get(gid) ?? 0;
        if (prev && totalLag > 0n && totalCommitted === prev.totalCommitted) {
          stall += 1;
        } else {
          stall = 0;
        }
        stallStreaks.set(gid, stall);

        diagnosed.push(
          diagnoseGroupSnapshot({
            group,
            totalLag,
            totalCommitted,
            totalHigh,
            totalTopicPartitions,
            prevSample: prev,
            rebalanceStreak: streak,
            rebalanceEvents: rebalEvents,
            stallStreak: stall,
          })
        );

        prevSamples.set(gid, { totalLag, totalCommitted, totalHigh, state: group.state });
      }

      const rank = { CRITICAL: 0, WARNING: 1, OK: 2 };
      diagnosed.sort((a, b) => rank[a.overall] - rank[b.overall] || a.groupId.localeCompare(b.groupId));
      results = diagnosed;
      if (selectedIdx >= results.length) selectedIdx = Math.max(0, results.length - 1);
    } catch (err) {
      results = [];
      errorMsg = err.message;
    }
    ctx?.redraw();
  }

  function startTimer(ctx) {
    stopTimer();
    if (!liveScan) return;
    timer = setInterval(() => {
      runDiagnosis(ctx);
    }, intervalMs);
  }

  function stopTimer() {
    if (timer) {
      clearInterval(timer);
      timer = null;
    }
  }

  return {
    title: '✚ 10. Consumer Group Diagnosis',
    getFooterHint: () =>
      `↑/↓: Select  l: Live(${liveScan ? 'ON' : 'OFF'})  f: Filter Issues  r: Re-Scan  ←/Esc: Menu`,
    async onActivate(ctx) {
      await ctx.withLoader('Diagnosing consumer groups...', () => runDiagnosis(ctx));
      startTimer(ctx);
    },
    async onDeactivate() {
      stopTimer();
    },
    render() {
      if (errorMsg) {
        return { lines: [c.red(`✖ ${errorMsg}`)], scroll: 0 };
      }

      const visible = issuesOnly ? results.filter((r) => r.overall !== 'OK') : results;
      if (selectedIdx >= visible.length) selectedIdx = Math.max(0, visible.length - 1);

      const critCount = results.filter((r) => r.overall === 'CRITICAL').length;
      const warnCount = results.filter((r) => r.overall === 'WARNING').length;
      const okCount = results.filter((r) => r.overall === 'OK').length;
      const liveBadge = liveScan ? c.green(`● LIVE (${intervalMs / 1000}s)`) : c.dim('○ Paused');

      const lines = [
        `${c.bold('Scan Summary:')}  Total: ${c.bold(results.length)}   ${c.red(`✖ Critical: ${critCount}`)}   ${c.yellow(`▲ Warning: ${warnCount}`)}   ${c.green(`● Healthy: ${okCount}`)}   ${liveBadge}   ${c.dim(issuesOnly ? '[Issues Only]' : '[All]')}`,
        '',
      ];

      if (visible.length === 0) {
        lines.push(
          results.length === 0
            ? c.dim('No consumer groups found on cluster.')
            : c.green('✔ All consumer groups look healthy! (Press [f] to show all)')
        );
        return { lines, scroll: 0 };
      }

      const rows = visible.map((r) => ({
        groupId: r.groupId,
        state: r.state,
        ratio: `${r.memberCount}/${r.totalTopicPartitions}`,
        lag: r.totalLag.toString(),
        severity: r.overall === 'CRITICAL' ? '✖ CRIT' : r.overall === 'WARNING' ? '▲ WARN' : '● OK',
        summary: r.issues.map((i) => i.code).join(', ') || 'Healthy',
      }));

      lines.push(
        ...formatTableLines(
          [
            { key: 'groupId', label: 'Group ID', maxWidth: 24 },
            { key: 'state', label: 'State', maxWidth: 12 },
            { key: 'ratio', label: 'Mem/Part', align: 'right' },
            { key: 'lag', label: 'Lag', align: 'right' },
            { key: 'severity', label: 'Status' },
            { key: 'summary', label: 'Detected Issues', maxWidth: 26 },
          ],
          rows,
          selectedIdx
        )
      );

      const target = visible[selectedIdx];
      if (target) {
        const boxW = Math.max(56, getPanelDimensions().width);
        const innerW = boxW - 2;
        const borderCol =
          target.overall === 'CRITICAL' ? c.red : target.overall === 'WARNING' ? c.yellow : c.green;
        const title = ` ✚ Diagnosis: ${target.groupId} `;
        const topDash = Math.max(0, innerW - title.length - 1);

        lines.push('');
        lines.push(borderCol(`╭─${c.bold(title)}${'─'.repeat(topDash)}╮`));

        if (target.issues.length === 0) {
          lines.push(
            `${borderCol('│')} ${padAnsi(c.green('● No issues detected. Group is balanced and healthy.'), innerW - 1)}${borderCol('│')}`
          );
        } else {
          for (const iss of target.issues) {
            const badge =
              iss.severity === 'CRITICAL' ? c.red(`✖ [${iss.code}]`) : c.yellow(`▲ [${iss.code}]`);
            lines.push(`${borderCol('│')} ${padAnsi(`${badge} ${iss.detail}`, innerW - 1)}${borderCol('│')}`);
            lines.push(
              `${borderCol('│')} ${padAnsi(`  ${c.cyan('Fix:')} ${iss.fix}`, innerW - 1)}${borderCol('│')}`
            );
          }
        }
        lines.push(borderCol(`╰${'─'.repeat(innerW)}╯`));
      }

      return { lines, scroll: 0 };
    },
    async handleKey(key, ctx) {
      const visible = issuesOnly ? results.filter((r) => r.overall !== 'OK') : results;
      if (key.name === 'up' || key.name === 'k') {
        if (selectedIdx > 0) selectedIdx -= 1;
        return true;
      }
      if (key.name === 'down' || key.name === 'j') {
        if (selectedIdx < visible.length - 1) selectedIdx += 1;
        return true;
      }
      if (key.name === 'l') {
        liveScan = !liveScan;
        if (liveScan) startTimer(ctx);
        else stopTimer();
        return true;
      }
      if (key.name === 'f') {
        issuesOnly = !issuesOnly;
        selectedIdx = 0;
        return true;
      }
      if (key.name === 'r') {
        await ctx.withLoader('Re-scanning consumer groups...', () => runDiagnosis(ctx));
        return true;
      }
      return false;
    },
  };
}
