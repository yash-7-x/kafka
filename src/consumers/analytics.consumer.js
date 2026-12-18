const environment = require('../config/environment');
const { buildDlqEvent } = require('../services/event.service');
const { publishDlqEvent } = require('../producers/order.producer');
const { createLogger } = require('../utils/logger');
const { runConsumer } = require('./consumer-runner');

/**
 * In-memory analytics for events this process has consumed.
 * Restarting the process resets the totals. A replay into this same group
 * does not recount committed records. A new group, or a reset of this group's
 * offsets, reads the events again and adds them again. This service has no
 * idempotency store, which makes that double count visible.
 */
function createAnalyticsProcessor({ logger }) {
  const summary = {
    ordersProcessed: 0,
    revenueByCurrency: {},
  };

  return {
    summary,
    async handle(event, context) {
      const { amount, currency, orderId, customerId } = event.data;
      summary.ordersProcessed += 1;
      summary.revenueByCurrency[currency] = (summary.revenueByCurrency[currency] || 0) + amount;

      logger.info('analytics updated', {
        eventId: event.eventId,
        orderId,
        customerId,
        partition: context.partition,
        offset: context.offset,
        amount,
        currency,
        summary: {
          ordersProcessed: summary.ordersProcessed,
          revenueByCurrency: { ...summary.revenueByCurrency },
        },
      });

      return {
        summary: {
          ordersProcessed: summary.ordersProcessed,
          revenueByCurrency: { ...summary.revenueByCurrency },
        },
      };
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
  const groupId = (process.env.CONSUMER_GROUP_ID || environment.kafka.analyticsGroupId).trim();
  const clientId = `analytics-${instanceId}`;
  const logger = createLogger(clientId);
  const processor = createAnalyticsProcessor({ logger });

  logger.info('starting analytics consumer', {
    groupId,
    clientId,
    fromBeginning: environment.kafka.fromBeginning,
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
        topic: metadata.topic,
        partition: metadata.partition,
        offset: metadata.offset,
        reason: details.failure.reason,
      });
    },
  });
}

if (require.main === module) {
  start().catch((error) => {
    const logger = createLogger('analytics');
    logger.error('analytics consumer failed', { error: error.message });
    process.exit(1);
  });
}

module.exports = {
  createAnalyticsProcessor,
  start,
};
