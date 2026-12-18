const environment = require('../config/environment');
const { buildDlqEvent } = require('../services/event.service');
const { publishDlqEvent } = require('../producers/order.producer');
const { createLogger } = require('../utils/logger');
const { runConsumer } = require('./consumer-runner');

/**
 * Track event IDs that this process has already notified.
 *
 * The set lives in memory. Stopping or crashing the process clears it, so a
 * replay after restart can send the simulated notification again. A production
 * consumer stores the processed event id in a database with a unique
 * constraint and treats a duplicate key as "already done". This set does not
 * provide exactly-once processing.
 */
function createNotificationProcessor({ logger, processedEventIds = new Set() }) {
  return {
    processedEventIds,
    async handle(event, context) {
      if (processedEventIds.has(event.eventId)) {
        logger.warn('duplicate order event skipped', {
          eventId: event.eventId,
          orderId: event.data.orderId,
          customerId: event.data.customerId,
          partition: context.partition,
          offset: context.offset,
        });
        return { duplicate: true };
      }

      if (event.data.simulateFailure === true) {
        throw new Error('Simulated notification processing failure');
      }

      logger.info('order confirmation simulated', {
        eventId: event.eventId,
        orderId: event.data.orderId,
        customerId: event.data.customerId,
        amount: event.data.amount,
        currency: event.data.currency,
        itemCount: Array.isArray(event.data.items) ? event.data.items.length : 0,
        partition: context.partition,
        offset: context.offset,
        email: {
          to: event.data.customerId,
          subject: `Order ${event.data.orderId} confirmed`,
          status: 'simulated',
        },
      });

      // Record the id only after the simulated send. A failed attempt must
      // remain eligible for retry; marking it first would hide the failure.
      processedEventIds.add(event.eventId);
      return { duplicate: false };
    },
  };
}

function resolveInstanceId() {
  if (process.env.CONSUMER_INSTANCE_ID && process.env.CONSUMER_INSTANCE_ID.trim() !== '') {
    return process.env.CONSUMER_INSTANCE_ID.trim();
  }
  return String(process.pid);
}

async function start() {
  const instanceId = resolveInstanceId();
  const groupId = (process.env.CONSUMER_GROUP_ID || environment.kafka.notificationGroupId).trim();
  const clientId = `notification-${instanceId}`;
  const logger = createLogger(clientId);
  const processor = createNotificationProcessor({ logger });

  logger.info('starting notification consumer', {
    groupId,
    clientId,
    fromBeginning: environment.kafka.fromBeginning,
    maxProcessingAttempts: environment.kafka.maxProcessingAttempts,
  });

  await runConsumer({
    logger,
    groupId,
    clientId,
    topics: [environment.kafka.ordersTopic],
    fromBeginning: environment.kafka.fromBeginning,
    maxAttempts: environment.kafka.maxProcessingAttempts,
    backoffMs: environment.kafka.retryBackoffMs,
    handler: (event, context) => processor.handle(event, context),
    publishFailure: async (details) => {
      const dlqEvent = buildDlqEvent(details);
      const metadata = await publishDlqEvent(dlqEvent, clientId);
      logger.warn('event published to dead-letter topic', {
        dlqEventId: dlqEvent.eventId,
        originalEventId: details.originalEvent ? details.originalEvent.eventId : null,
        topic: metadata.topic,
        partition: metadata.partition,
        offset: metadata.offset,
        attempts: details.failure.attempts,
        reason: details.failure.reason,
      });
    },
  });
}

if (require.main === module) {
  start().catch((error) => {
    const logger = createLogger('notification');
    logger.error('notification consumer failed', { error: error.message });
    process.exit(1);
  });
}

module.exports = {
  createNotificationProcessor,
  start,
};
