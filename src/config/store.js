import fs from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import crypto from 'node:crypto';

const CONFIG_DIR = path.join(os.homedir(), '.kmon');
const CONFIG_PATH = path.join(CONFIG_DIR, 'config.json');

export const DEFAULT_SETTINGS = {
  defaultFetchLimit: 20,
  monitorIntervalMs: 3000,
  prettyPrintJson: true,
  showInternalTopics: false,
  timestampFormat: 'local', // 'iso' | 'local' | 'epoch'
  defaultLayoutMode: 'bottom', // 'bottom' | 'side'
  defaultJsonMode: 'grouped', // 'grouped' | 'full'
  defaultSortBy: 'time', // 'time' | 'offset' | 'key' | 'part' | 'size'
  defaultSortDir: 'asc', // 'asc' | 'desc'
  liveTailMaxBuffer: 200,
  connectionTimeoutMs: 8000,
  requestTimeoutMs: 15000,
  autoConnectDefault: false,
};

function defaultConfig() {
  return {
    defaultConnectionId: null,
    connections: [],
    settings: { ...DEFAULT_SETTINGS },
  };
}

/**
 * Load persisted KMon configuration from ~/.kmon/config.json.
 */
export async function loadConfig() {
  try {
    const raw = await fs.readFile(CONFIG_PATH, 'utf8');
    const parsed = JSON.parse(raw);
    return {
      defaultConnectionId: parsed.defaultConnectionId ?? null,
      connections: Array.isArray(parsed.connections) ? parsed.connections : [],
      settings: { ...DEFAULT_SETTINGS, ...(parsed.settings ?? {}) },
    };
  } catch (err) {
    if (err.code === 'ENOENT') {
      return defaultConfig();
    }
    throw err;
  }
}

/**
 * Persist KMon configuration to ~/.kmon/config.json.
 */
export async function saveConfig(config) {
  await fs.mkdir(CONFIG_DIR, { recursive: true });
  await fs.writeFile(CONFIG_PATH, JSON.stringify(config, null, 2), 'utf8');
}

export function getConfigPath() {
  return CONFIG_PATH;
}

export async function getSettings() {
  const cfg = await loadConfig();
  return cfg.settings;
}

export async function updateSettings(partial) {
  const cfg = await loadConfig();
  cfg.settings = { ...cfg.settings, ...partial };
  await saveConfig(cfg);
  return cfg.settings;
}

export async function getConnections() {
  const cfg = await loadConfig();
  return {
    connections: cfg.connections,
    defaultConnectionId: cfg.defaultConnectionId,
  };
}

export async function upsertConnection(profile) {
  const cfg = await loadConfig();
  const id = profile.id || crypto.randomUUID();
  const env = ['local', 'dev', 'staging', 'prod'].includes(profile.env) ? profile.env : 'local';
  const next = {
    id,
    name: profile.name,
    brokers: profile.brokers,
    clientId: profile.clientId || 'kmon-client',
    env,
    readOnly: Boolean(profile.readOnly),
    ssl: Boolean(profile.ssl),
    sasl: profile.sasl ?? null,
  };

  const idx = cfg.connections.findIndex((c) => c.id === id);
  if (idx >= 0) {
    cfg.connections[idx] = next;
  } else {
    cfg.connections.push(next);
  }

  if (!cfg.defaultConnectionId) {
    cfg.defaultConnectionId = id;
  }

  await saveConfig(cfg);
  return next;
}

export async function deleteConnection(id) {
  const cfg = await loadConfig();
  cfg.connections = cfg.connections.filter((c) => c.id !== id);
  if (cfg.defaultConnectionId === id) {
    cfg.defaultConnectionId = cfg.connections[0]?.id ?? null;
  }
  await saveConfig(cfg);
}

export async function setDefaultConnection(id) {
  const cfg = await loadConfig();
  if (!cfg.connections.some((c) => c.id === id)) {
    throw new Error('Connection profile not found.');
  }
  cfg.defaultConnectionId = id;
  await saveConfig(cfg);
}

