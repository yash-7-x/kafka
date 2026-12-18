const { Kafka, logLevel, Partitioners } = require('kafkajs');
const environment = require('./environment');
const { createLogger } = require('../utils/logger');

const logger = createLogger('kafka');
const clients = new Map();
const producers = new Map();
const producerConnections = new Map();

function kafkaLogCreator() {
  return ({ level, log }) => {
    const meta = {};
    if (log.broker) {
      meta.broker = log.broker;
    }
    if (log.groupId) {
      meta.groupId = log.groupId;
    }
    if (log.error) {
      meta.error = typeof log.error === 'string' ? log.error : log.error.message;
    }

    // KafkaJS reports a normal group rebalance as an error response.
    // The application log already explains that rebalance, so this client
    // message is recorded at info instead of looking like a crash.
    if (/rebalanc/i.test(log.message || '')) {
      logger.info(log.message, meta);
      return;
    }

    if (level === logLevel.ERROR) {
      logger.error(log.message, meta);
    } else if (level === logLevel.WARN) {
      logger.warn(log.message, meta);
    } else if (level === logLevel.INFO) {
      logger.info(log.message, meta);
    } else {
      logger.debug(log.message, meta);
    }
  };
}

function createClient(clientId) {
  return new Kafka({
    clientId,
    brokers: environment.kafka.brokers,
    connectionTimeout: 3000,
    requestTimeout: 10000,
    // Library logs stay at WARN. Application logs carry the learning events.
    logLevel: logLevel.WARN,
    logCreator: kafkaLogCreator,
    retry: {
      initialRetryTime: 300,
      retries: 5,
      maxRetryTime: 3000,
    },
  });
}

function getKafka(clientId = environment.kafka.clientId) {
  if (!clients.has(clientId)) {
    clients.set(clientId, createClient(clientId));
  }
  return clients.get(clientId);
}

/**
 * Reuse one producer per client id inside this process.
 * A second connect() would open another broker connection for the same job.
 */
async function connectProducer(clientId = environment.kafka.clientId) {
  const existing = producers.get(clientId);
  if (existing) {
    return existing;
  }

  const pending = producerConnections.get(clientId);
  if (pending) {
    return pending;
  }

  const connection = (async () => {
    const producer = getKafka(clientId).producer({
      allowAutoTopicCreation: false,
      // DefaultPartitioner is the Java-compatible murmur2 partitioner.
      // The same customerId therefore keeps hashing to the same partition.
      // Passing it explicitly also avoids KafkaJS's "default partitioner changed" warning.
      createPartitioner: Partitioners.DefaultPartitioner,
      // Idempotent producers give each record a sequence number. If the
      // producer retries a timed-out publish, the broker keeps the first
      // copy instead of appending a duplicate. KafkaJS expects this producer
      // to keep retrying, because a small retry budget can give up before
      // that deduplication finishes. This is still not end-to-end exactly-once:
      // a consumer can process the same record twice when it crashes before
      // committing its offset.
      idempotent: true,
      retry: {
        retries: Number.MAX_SAFE_INTEGER,
      },
    });

    try {
      await producer.connect();
      producers.set(clientId, producer);
      logger.info('producer connected', {
        clientId,
        brokers: environment.kafka.brokers,
      });
      return producer;
    } catch (error) {
      await producer.disconnect().catch(() => {});
      throw error;
    } finally {
      producerConnections.delete(clientId);
    }
  })();

  producerConnections.set(clientId, connection);
  return connection;
}

async function disconnectProducer(clientId = environment.kafka.clientId) {
  const pending = producerConnections.get(clientId);
  if (pending) {
    await pending.catch(() => {});
  }

  const producer = producers.get(clientId);
  producers.delete(clientId);
  if (producer) {
    await producer.disconnect();
    logger.info('producer disconnected', { clientId });
  }
}

async function disconnectKafka() {
  const clientIds = new Set([...producers.keys(), ...producerConnections.keys()]);
  await Promise.allSettled([...clientIds].map((clientId) => disconnectProducer(clientId)));
}

function createConsumer({ groupId, clientId }) {
  return getKafka(clientId).consumer({
    groupId,
    sessionTimeout: 30000,
    rebalanceTimeout: 60000,
    heartbeatInterval: 3000,
    maxWaitTimeInMs: 1000,
    allowAutoTopicCreation: false,
    // Manual commits only. The runner commits after processing finishes.
    // KafkaJS would otherwise commit on its own interval, which can mark a
    // record done before the handler and the dead-letter publish complete.
  });
}

/**
 * Open a short-lived admin connection, run one operation, and close it.
 * Health checks use this so "the HTTP server is up" is never reported as
 * "Kafka is healthy".
 */
async function withAdmin(work, clientId = `${environment.kafka.clientId}-admin`) {
  const admin = getKafka(clientId).admin();
  await admin.connect();
  try {
    return await work(admin);
  } finally {
    await admin.disconnect().catch((error) => {
      logger.warn('admin disconnect failed', { error: error.message });
    });
  }
}

async function checkBrokerHealth() {
  let timer;
  const admin = getKafka(`${environment.kafka.clientId}-health`).admin({
    retry: { retries: 0 },
  });

  const probe = (async () => {
    await admin.connect();
    const cluster = await admin.describeCluster();
    return {
      status: 'up',
      clusterId: cluster.clusterId,
      brokers: (cluster.brokers || []).map((broker) => ({
        nodeId: broker.nodeId,
        host: broker.host,
        port: broker.port,
      })),
    };
  })();

  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error('Kafka health check timed out'));
    }, 5000);
  });

  try {
    return await Promise.race([probe, timeout]);
  } catch (error) {
    return {
      status: 'down',
      error: error.message,
    };
  } finally {
    clearTimeout(timer);
    await admin.disconnect().catch(() => {});
  }
}

module.exports = {
  getKafka,
  connectProducer,
  disconnectProducer,
  disconnectKafka,
  createConsumer,
  withAdmin,
  checkBrokerHealth,
};
