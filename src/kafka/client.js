import { createRequire } from 'node:module';
import pkg from 'kafkajs';
import { getSettings } from '../config/store.js';

const { Kafka, logLevel } = pkg;
const require = createRequire(import.meta.url);
const Cluster = require('kafkajs/src/cluster');
const { createLogger, LEVELS } = require('kafkajs/src/loggers');
const defaultSocketFactory = require('kafkajs/src/network/socketFactory');

process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';

class KafkaManager {
  constructor() {
    this.kafka = null;
    this.admin = null;
    this.producer = null;
    this.activeProfile = null;
    this.brokerCount = 0;
    this.clusterId = null;
  }

  buildKafkaInstance(profile, settings = {}) {
    const silentLogCreator = () => () => {
      // Suppress raw kafkajs stdout/stderr JSON logs so they don't corrupt the TUI
    };

    const config = {
      clientId: profile.clientId || 'kmon-client',
      brokers: profile.brokers,
      logLevel: logLevel.NOTHING,
      logCreator: silentLogCreator,
      connectionTimeout: settings.connectionTimeoutMs ?? 8000,
      requestTimeout: settings.requestTimeoutMs ?? 15000,
      retry: {
        retries: 2,
      },
    };

    if (profile.ssl) {
      config.ssl = true;
    }

    if (profile.sasl && profile.sasl.mechanism) {
      config.sasl = {
        mechanism: profile.sasl.mechanism,
        username: profile.sasl.username,
        password: profile.sasl.password,
      };
    }

    return new Kafka(config);
  }

  async connect(profile) {
    await this.disconnect();

    const settings = await getSettings().catch(() => ({}));
    const kafka = this.buildKafkaInstance(profile, settings);
    const admin = kafka.admin();
    await admin.connect();

    const cluster = await admin.describeCluster();

    this.kafka = kafka;
    this.admin = admin;
    this.activeProfile = profile;
    this.brokerCount = cluster.brokers.length;
    this.clusterId = cluster.clusterId;

    return cluster;
  }

  async disconnect() {
    if (this.producer) {
      try {
        await this.producer.disconnect();
      } catch {
        // Ignore disconnect errors during cleanup
      }
      this.producer = null;
    }

    if (this.admin) {
      try {
        await this.admin.disconnect();
      } catch {
        // Ignore disconnect errors during cleanup
      }
      this.admin = null;
    }

    this.kafka = null;
    this.activeProfile = null;
    this.brokerCount = 0;
    this.clusterId = null;
  }

  async testConnection(profile) {
    const settings = await getSettings().catch(() => ({}));
    const kafka = this.buildKafkaInstance(profile, settings);
    const admin = kafka.admin();
    try {
      await admin.connect();
      return await admin.describeCluster();
    } finally {
      try {
        await admin.disconnect();
      } catch {
        // Ignore
      }
    }
  }

  isConnected() {
    return Boolean(this.kafka && this.admin);
  }

  getStatus() {
    return {
      connected: this.isConnected(),
      profileId: this.activeProfile?.id || null,
      profileName: this.activeProfile?.name || null,
      env: this.activeProfile?.env || 'local',
      readOnly: Boolean(this.activeProfile?.readOnly),
      brokers: this.activeProfile?.brokers || [],
      brokerCount: this.brokerCount,
      clusterId: this.clusterId,
    };
  }

  isReadOnly() {
    return Boolean(this.activeProfile?.readOnly);
  }

  requireWritable(action = 'write operation') {
    if (this.isReadOnly()) {
      throw new Error(
        `Blocked: "${this.activeProfile?.name || 'active cluster'}" is Read-Only (${action} disabled).`
      );
    }
  }

  requireAdmin() {
    if (!this.admin) {
      throw new Error('Not connected to Kafka. Please use "1. Connect to Kafka" first.');
    }
    return this.admin;
  }

  requireKafka() {
    if (!this.kafka) {
      throw new Error('Not connected to Kafka. Please use "1. Connect to Kafka" first.');
    }
    return this.kafka;
  }

  async getProducer() {
    const kafka = this.requireKafka();
    if (!this.producer) {
      this.producer = kafka.producer();
      await this.producer.connect();
    }
    return this.producer;
  }

  createConsumer(groupId) {
    const kafka = this.requireKafka();
    return kafka.consumer({ groupId });
  }

  /**
   * Create a direct Cluster instance for non-destructive, group-less Fetch requests.
   * Does not join any consumer group and never commits offsets.
   */
  async createDirectCluster() {
    const profile = this.activeProfile;
    if (!profile) {
      throw new Error('Not connected to Kafka. Please use "1. Connect to Kafka" first.');
    }
    const settings = await getSettings().catch(() => ({}));
    return new Cluster({
      logger: createLogger({ level: LEVELS.NOTHING, logCreator: () => () => {} }),
      socketFactory: defaultSocketFactory(),
      brokers: profile.brokers,
      ssl: profile.ssl ? true : undefined,
      sasl:
        profile.sasl && profile.sasl.mechanism
          ? {
              mechanism: profile.sasl.mechanism,
              username: profile.sasl.username,
              password: profile.sasl.password,
            }
          : undefined,
      clientId: `${profile.clientId || 'kmon-client'}-peek`,
      connectionTimeout: settings.connectionTimeoutMs ?? 8000,
      requestTimeout: settings.requestTimeoutMs ?? 15000,
      retry: { retries: 2 },
    });
  }
}

export const kafkaManager = new KafkaManager();
