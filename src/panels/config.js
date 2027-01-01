import { DEFAULT_SETTINGS, getConfigPath, getSettings, updateSettings } from '../config/store.js';
import { formatTableLines } from '../ui/table.js';
import { c } from '../ui/terminal.js';
import { promptBottomConfirm, promptBottomInput } from '../ui/tui.js';

const SETTING_DEFS = [
  {
    key: 'defaultFetchLimit',
    label: 'Default Fetch Limit',
    type: 'number',
    min: 1,
    description: 'Max messages to peek per request in Message Viewer',
  },
  {
    key: 'liveTailMaxBuffer',
    label: 'Live Tail Max Buffer',
    type: 'number',
    min: 10,
    description: 'Max messages kept in memory while Live Tailing',
  },
  {
    key: 'monitorIntervalMs',
    label: 'Refresh Interval (ms)',
    type: 'number',
    min: 1000,
    description: 'Polling interval for Monitoring & Live Consumer Lag',
  },
  {
    key: 'prettyPrintJson',
    label: 'Pretty-Print JSON',
    type: 'boolean',
    description: 'Format & syntax-highlight JSON message payloads',
  },
  {
    key: 'showInternalTopics',
    label: 'Show Internal Topics',
    type: 'boolean',
    description: 'Include Kafka internal __* topics in lists & dashboard',
  },
  {
    key: 'timestampFormat',
    label: 'Timestamp Format',
    type: 'enum',
    options: ['local', 'iso', 'epoch'],
    description: 'Message timestamp format (local | iso | epoch)',
  },
  {
    key: 'defaultLayoutMode',
    label: 'Viewer Layout Mode',
    type: 'enum',
    options: ['bottom', 'side'],
    description: 'Default Message Viewer layout (bottom | side)',
  },
  {
    key: 'defaultJsonMode',
    label: 'Detail View Mode',
    type: 'enum',
    options: ['grouped', 'full'],
    description: 'Default message detail style (grouped | full)',
  },
  {
    key: 'defaultSortBy',
    label: 'Default Sort Column',
    type: 'enum',
    options: ['time', 'offset', 'key', 'part', 'size'],
    description: 'Initial sort column in Message Viewer',
  },
  {
    key: 'defaultSortDir',
    label: 'Default Sort Order',
    type: 'enum',
    options: ['asc', 'desc'],
    description: 'Initial sort direction in Message Viewer (asc | desc)',
  },
  {
    key: 'connectionTimeoutMs',
    label: 'Connect Timeout (ms)',
    type: 'number',
    min: 1000,
    description: 'Broker TCP connection timeout in milliseconds',
  },
  {
    key: 'requestTimeoutMs',
    label: 'Request Timeout (ms)',
    type: 'number',
    min: 1000,
    description: 'Kafka admin & metadata request timeout in ms',
  },
  {
    key: 'autoConnectDefault',
    label: 'Auto-Connect Startup',
    type: 'boolean',
    description: 'Automatically connect to default profile on startup',
  },
];

export function createConfigPanel() {
  let settings = { ...DEFAULT_SETTINGS };
  let selectedIdx = 0;

  async function refresh() {
    settings = await getSettings();
  }

  return {
    title: '⚙ 9. Configuration',
    getFooterHint: () => '↑/↓: Select  Enter: Edit/Toggle  r: Reset Defaults  ←/Esc: Menu',
    async onActivate() {
      await refresh();
    },
    render() {
      const rows = SETTING_DEFS.map((s) => ({
        setting: s.label,
        value: String(settings[s.key]),
        description: s.description,
      }));
      const lines = [
        c.dim(`Config file: ${getConfigPath()}   (${SETTING_DEFS.length} settings)`),
        '',
        ...formatTableLines(
          [
            { key: 'setting', label: 'Setting', maxWidth: 24 },
            { key: 'value', label: 'Value', maxWidth: 12 },
            { key: 'description', label: 'Description' },
          ],
          rows,
          selectedIdx
        ),
        '',
        c.dim('Actions: [Enter] Edit / Cycle / Toggle   [r] Reset All to Defaults'),
      ];
      return { lines, scroll: 0 };
    },
    async handleKey(key, ctx) {
      if (key.name === 'up' || key.name === 'k') {
        if (selectedIdx > 0) selectedIdx -= 1;
        return true;
      }
      if (key.name === 'down' || key.name === 'j') {
        if (selectedIdx < SETTING_DEFS.length - 1) selectedIdx += 1;
        return true;
      }
      if (key.name === 'r') {
        if (await promptBottomConfirm('Reset all settings to defaults?', false)) {
          await updateSettings(DEFAULT_SETTINGS);
          await refresh();
          ctx.setToast(c.green('✔ Settings reset to defaults.'));
        }
        return true;
      }
      if (key.name === 'enter') {
        const item = SETTING_DEFS[selectedIdx];
        if (!item) return false;

        let nextValue;
        if (item.type === 'boolean') {
          nextValue = !settings[item.key];
        } else if (item.type === 'number') {
          const raw = await promptBottomInput(item.label, String(settings[item.key]));
          if (raw === null) {
            ctx.setToast(c.dim('Cancelled.'));
            return true;
          }
          const num = Number(raw);
          if (Number.isNaN(num) || num < (item.min ?? 1)) {
            ctx.setToast(c.yellow(`Value must be >= ${item.min ?? 1}.`));
            return true;
          }
          nextValue = num;
        } else if (item.type === 'enum') {
          const optsStr = item.options.join(' | ');
          const val = await promptBottomInput(`${item.label} (${optsStr})`, String(settings[item.key]));
          if (val === null) {
            ctx.setToast(c.dim('Cancelled.'));
            return true;
          }
          if (!item.options.includes(val)) {
            ctx.setToast(c.yellow(`Allowed values: ${optsStr}`));
            return true;
          }
          nextValue = val;
        }

        if (nextValue === settings[item.key]) {
          ctx.setToast(c.dim('No change.'));
          return true;
        }

        const confirmed = await promptBottomConfirm(
          `Update "${item.label}" (${settings[item.key]} → ${nextValue})?`,
          true
        );
        if (!confirmed) {
          ctx.setToast(c.dim('Update cancelled.'));
          return true;
        }

        await updateSettings({ [item.key]: nextValue });
        await refresh();
        ctx.setToast(c.green(`✔ Updated ${item.label} = ${nextValue}.`));
        return true;
      }
      return false;
    },
  };
}
