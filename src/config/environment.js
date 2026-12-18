const dotenv = require('dotenv');

dotenv.config({ quiet: true });

function stringValue(name, fallback) {
  const value = process.env[name];
  if (value === undefined || value.trim() === '') {
    return fallback;
  }
  return value.trim();
}

function integerValue(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') {
    return fallback;
  }
  const value = Number(raw);
  if (!Number.isInteger(value)) {
    throw new Error(`${name} must be an integer. Received "${raw}".`);
  }
  return value;
}

function booleanValue(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') {
    return fallback;
  }
  const normalized = raw.trim().toLowerCase();
  if (normalized === 'true') {
    return true;
  }
  if (normalized === 'false') {
    return false;
  }
  throw new Error(`${name} must be true or false. Received "${raw}".`);
}

const brokers = stringValue('KAFKA_BROKERS', 'localhost:9092')
  .split(',')
  .map((broker) => broker.trim())
  .filter(Boolean);

if (brokers.length === 0) {
  throw new Error('KAFKA_BROKERS must contain at least one broker address.');
}

const environment = {
  nodeEnv: stringValue('NODE_ENV', 'development'),
  port: integerValue('PORT', 3000),
  logLevel: stringValue('LOG_LEVEL', 'info'),
  kafka: {
    brokers,
    clientId: stringValue('KAFKA_CLIENT_ID', 'order-api'),
    ordersTopic: stringValue('KAFKA_ORDERS_TOPIC', 'orders'),
    dlqTopic: stringValue('KAFKA_DLQ_TOPIC', 'orders.dlq'),
    ordersPartitions: integerValue('KAFKA_ORDERS_PARTITIONS', 3),
    dlqPartitions: integerValue('KAFKA_DLQ_PARTITIONS', 1),
    replicationFactor: integerValue('KAFKA_REPLICATION_FACTOR', 1),
    notificationGroupId: stringValue('KAFKA_NOTIFICATION_GROUP_ID', 'notification-service'),
    analyticsGroupId: stringValue('KAFKA_ANALYTICS_GROUP_ID', 'analytics-service'),
    fromBeginning: booleanValue('KAFKA_FROM_BEGINNING', false),
    maxProcessingAttempts: integerValue('KAFKA_MAX_PROCESSING_ATTEMPTS', 3),
    retryBackoffMs: integerValue('KAFKA_RETRY_BACKOFF_MS', 200),
  },
};

if (environment.port < 0 || environment.port > 65535) {
  throw new Error('PORT must be between 0 and 65535.');
}

if (environment.kafka.ordersPartitions < 1 || environment.kafka.dlqPartitions < 1) {
  throw new Error('Topic partition counts must be at least 1.');
}

if (environment.kafka.replicationFactor < 1) {
  throw new Error('KAFKA_REPLICATION_FACTOR must be at least 1.');
}

if (environment.kafka.maxProcessingAttempts < 1) {
  throw new Error('KAFKA_MAX_PROCESSING_ATTEMPTS must be at least 1.');
}

module.exports = environment;
