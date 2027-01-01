#!/usr/bin/env node
import { stdin as input, stdout as output } from 'node:process';
import { getConnections, getSettings } from './config/store.js';
import { kafkaManager } from './kafka/client.js';
import { createBrokersPanel } from './panels/brokers.js';
import { createConfigPanel } from './panels/config.js';
import { createConnectPanel } from './panels/connect.js';
import { createConnectionsPanel } from './panels/connections.js';
import { createConsumerPanel } from './panels/consumer.js';
import { createDiagnosisPanel } from './panels/diagnosis.js';
import { createGroupsPanel } from './panels/groups.js';
import { createMonitoringPanel } from './panels/monitoring.js';
import { createProducerPanel } from './panels/producer.js';
import { createTopicsPanel } from './panels/topics.js';
import { c } from './ui/terminal.js';
import {
  enterAltScreen,
  isLoaderActive,
  isPromptActive,
  leaveAltScreen,
  parseKeypress,
  promptBottomConfirm,
  promptClusterSwitch,
  renderSplitFrame,
  startCenterLoader,
  stopCenterLoader,
} from './ui/tui.js';

const MENU_ITEMS = [
  { key: '1', icon: '◉', color: c.green, label: 'Connect to Kafka', panel: createConnectPanel() },
  { key: '2', icon: '❖', color: c.magenta, label: 'Manage Connections', panel: createConnectionsPanel() },
  { key: '3', icon: '⛁', color: c.blue, label: 'Broker Information', panel: createBrokersPanel() },
  { key: '4', icon: '☰', color: c.cyan, label: 'Topics & Messages', panel: createTopicsPanel() },
  { key: '5', icon: '▲', color: c.yellow, label: 'Producer', panel: createProducerPanel() },
  { key: '6', icon: '▼', color: c.green, label: 'Consumer', panel: createConsumerPanel() },
  { key: '7', icon: '◎', color: c.magenta, label: 'Consumer Groups', panel: createGroupsPanel() },
  { key: '8', icon: '∿', color: c.cyan, label: 'Monitoring', panel: createMonitoringPanel() },
  { key: '9', icon: '⚙', color: c.yellow, label: 'Configuration', panel: createConfigPanel() },
  { key: '10', icon: '✚', color: c.green, label: 'Group Diagnosis', panel: createDiagnosisPanel() },
  { key: '0', icon: '⏻', color: c.red, label: 'Exit', panel: null },
];

let selectedMenuIdx = 0;
let focusArea = 'menu'; // 'menu' | 'panel'
let toastMessage = null;
let toastTimer = null;
let exiting = false;

function setToast(msg, durationMs = 3500) {
  toastMessage = msg;
  if (toastTimer) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    toastMessage = null;
    redraw();
  }, durationMs);
}

function getActivePanel() {
  return MENU_ITEMS[selectedMenuIdx]?.panel ?? null;
}

const ctx = {
  redraw,
  setToast,
  withLoader: async (message, fn) => {
    startCenterLoader(message);
    try {
      return await fn();
    } finally {
      stopCenterLoader();
      redraw();
    }
  },
  focusMenu: () => {
    focusArea = 'menu';
    redraw();
  },
  focusPanel: () => {
    if (getActivePanel()) {
      focusArea = 'panel';
      redraw();
    }
  },
};

function redraw() {
  if (exiting || isPromptActive() || isLoaderActive()) return;
  const activePanel = getActivePanel();
  let panelTitle = 'Exit';
  let panelLines = [
    '',
    c.bold('Exit KMon'),
    c.dim('Press Enter to disconnect from Kafka and quit.'),
  ];
  let panelScroll = 0;
  let footerHint = '↑/↓: Navigate  Enter/→: Open  w/Ctrl+K: Switch Cluster  0/q: Quit';

  if (activePanel) {
    panelTitle = activePanel.title;
    const rendered = activePanel.render(ctx);
    panelLines = rendered.lines;
    panelScroll = rendered.scroll ?? 0;
    if (focusArea === 'panel' && activePanel.getFooterHint) {
      footerHint = activePanel.getFooterHint();
    }
  }

  renderSplitFrame({
    status: kafkaManager.getStatus(),
    menuItems: MENU_ITEMS,
    selectedMenuIdx,
    focusArea,
    panelTitle,
    panelLines,
    panelScroll,
    footerHint,
    toastMessage,
  });
}

async function selectMenuIndex(nextIdx, focusRight = false) {
  const prevPanel = getActivePanel();
  if (prevPanel?.onDeactivate) {
    await prevPanel.onDeactivate(ctx);
  }

  selectedMenuIdx = nextIdx;
  const nextPanel = getActivePanel();
  if (focusRight && nextPanel) {
    focusArea = 'panel';
  }
  redraw();

  if (nextPanel?.onActivate) {
    await nextPanel.onActivate(ctx);
    redraw();
  }
}

async function shutdown(code = 0) {
  if (exiting) return;
  exiting = true;
  if (toastTimer) clearTimeout(toastTimer);
  const activePanel = getActivePanel();
  if (activePanel?.onDeactivate) {
    try {
      await activePanel.onDeactivate(ctx);
    } catch {
      // Ignore cleanup errors
    }
  }
  if (input.isTTY) {
    input.setRawMode(false);
  }
  input.pause();
  leaveAltScreen();
  await kafkaManager.disconnect();
  process.exit(code);
}

async function requestExit() {
  const confirmed = await promptBottomConfirm('Are you sure you want to exit KMon?', false);
  if (confirmed) {
    await shutdown(0);
    return;
  }
  redraw();
}

async function handleClusterSwitch() {
  const { connections, defaultConnectionId } = await getConnections();
  if (connections.length === 0) {
    setToast(c.yellow('No saved clusters. Add profiles in [2. Manage Connections].'));
    redraw();
    return;
  }

  const activeId = kafkaManager.getStatus().profileId;
  const chosen = await promptClusterSwitch(connections, activeId, defaultConnectionId);
  redraw();
  if (!chosen) return;

  const activePanel = getActivePanel();
  if (activePanel?.onDeactivate) {
    await activePanel.onDeactivate(ctx);
  }

  try {
    const cluster = await ctx.withLoader(`Switching to ${chosen.name}...`, () =>
      kafkaManager.connect(chosen)
    );
    setToast(c.green(`✔ Switched to ${chosen.name} (${cluster.brokers.length} brokers)`));
    if (activePanel?.onActivate) {
      await activePanel.onActivate(ctx);
    }
  } catch (err) {
    setToast(c.red(`✖ Switch failed: ${err.message}`));
  }
  redraw();
}

let keyQueue = Promise.resolve();

function handleInput(buf) {
  if (isPromptActive()) return;
  keyQueue = keyQueue
    .then(async () => {
      if (exiting) return;
      const key = parseKeypress(buf);

      if (key.name === 'ctrl-c') {
        await shutdown(0);
        return;
      }

      if (key.name === 'ctrl-k' || key.name === 'w') {
        await handleClusterSwitch();
        return;
      }

      if (key.name === 'tab') {
        if (focusArea === 'menu' && getActivePanel()) {
          focusArea = 'panel';
        } else {
          focusArea = 'menu';
        }
        redraw();
        return;
      }

      if (focusArea === 'panel') {
        const panel = getActivePanel();
        if (panel?.handleKey) {
          const handled = await panel.handleKey(key, ctx);
          if (handled) {
            redraw();
            return;
          }
        }
        if (key.name === 'left' || key.name === 'escape') {
          focusArea = 'menu';
          redraw();
          return;
        }
        if (key.name === 'q') {
          await requestExit();
          return;
        }
        return;
      }

      // focusArea === 'menu'
      if (key.name === 'up' || key.name === 'k') {
        const nextIdx = (selectedMenuIdx - 1 + MENU_ITEMS.length) % MENU_ITEMS.length;
        await selectMenuIndex(nextIdx, false);
        return;
      }
      if (key.name === 'down' || key.name === 'j') {
        const nextIdx = (selectedMenuIdx + 1) % MENU_ITEMS.length;
        await selectMenuIndex(nextIdx, false);
        return;
      }
      if (key.name === 'enter' || key.name === 'right') {
        const item = MENU_ITEMS[selectedMenuIdx];
        if (item.key === '0') {
          await requestExit();
          return;
        }
        focusArea = 'panel';
        redraw();
        return;
      }
      if (key.name === 'q' || key.name === '0') {
        await requestExit();
        return;
      }
      if (/^[1-9]$/.test(key.name)) {
        const idx = MENU_ITEMS.findIndex((m) => m.key === key.name);
        if (idx >= 0) {
          await selectMenuIndex(idx, true);
        }
      }
    })
    .catch((err) => {
      setToast(c.red(`✖ Error: ${err.message}`));
      redraw();
    });
}

async function main() {
  enterAltScreen();
  if (input.isTTY) {
    input.setRawMode(true);
  }
  input.resume();
  input.on('data', handleInput);
  output.on('resize', redraw);

  process.on('SIGINT', () => shutdown(0));
  process.on('SIGTERM', () => shutdown(0));

  await selectMenuIndex(0, false);

  const clusterFlagIdx = process.argv.findIndex((a) => a === '--cluster' || a === '-c');
  const requestedClusterName = clusterFlagIdx >= 0 ? process.argv[clusterFlagIdx + 1] : null;

  const settings = await getSettings().catch(() => null);
  if (requestedClusterName || settings?.autoConnectDefault) {
    const { connections, defaultConnectionId } = await getConnections().catch(() => ({
      connections: [],
      defaultConnectionId: null,
    }));
    const targetProfile = requestedClusterName
      ? connections.find((c) => c.name.toLowerCase() === requestedClusterName.toLowerCase())
      : connections.find((c) => c.id === defaultConnectionId);

    if (requestedClusterName && !targetProfile) {
      setToast(c.yellow(`Cluster profile "${requestedClusterName}" not found.`));
      redraw();
    } else if (targetProfile) {
      try {
        const cluster = await ctx.withLoader(`Connecting to ${targetProfile.name}...`, () =>
          kafkaManager.connect(targetProfile)
        );
        setToast(c.green(`✔ Connected to ${targetProfile.name} (${cluster.brokers.length} brokers)`));
      } catch (err) {
        setToast(c.red(`✖ Connect failed: ${err.message}`));
      }
      redraw();
    }
  }
}

main().catch(async (err) => {
  leaveAltScreen();
  console.error(`Fatal error: ${err.message}`);
  await shutdown(1);
});
