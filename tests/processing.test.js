const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { buildDlqEvent } = require('../src/services/event.service');
const { handleRecord } = require('../src/consumers/record-handler');
const { nextCommittedOffset } = require('../src/consumers/consumer-runner');
const { createNotificationProcessor } = require('../src/consumers/notification.consumer');
const { createAnalyticsProcessor } = require('../src/consumers/analytics.consumer');

const logger = {
  info() {},
  warn() {},
  error() {},
  debug() {},
};

function orderEvent(overrides = {}) {
  return {
    eventId: 'evt-1',
    eventType: 'order.created',
    eventVersion: 1,
    timestamp: '2026-01-01T00:00:00.000Z',
    data: {
      orderId: 'ORD-1',
      customerId: 'CUS-101',
      amount: 5000,
      currency: 'INR',
      items: [{ productId: 'PROD-101', quantity: 2 }],
    },
    ...overrides,
  };
}

function recordInput(event, extras = {}) {
  return {
    rawValue: JSON.stringify(event),
    topic: 'orders',
    partition: 0,
    offset: '4',
    consumerGroup: 'notification-service',
    maxAttempts: 3,
    backoffMs: 1,
    sleep: async () => {},
    logger,
    ...extras,
  };
}

describe('offset commits', () => {
  it('commits the next offset rather than the offset that was just read', () => {
    assert.equal(nextCommittedOffset('0'), '1');
    assert.equal(nextCommittedOffset('4'), '5');
  });
});

describe('bounded failure handling', () => {
  it('commits after the handler succeeds on a later attempt', async () => {
    let attempts = 0;
    let sleeps = 0;
    const outcome = await handleRecord(recordInput(orderEvent(), {
      sleep: async () => {
        sleeps += 1;
      },
      handler: async () => {
        attempts += 1;
        if (attempts < 3) {
          throw new Error('transient failure');
        }
        return { ok: true };
      },
      publishFailure: async () => {
        throw new Error('dead-letter publish should not be called');
      },
    }));

    assert.equal(outcome.commit, true);
    assert.equal(outcome.action, 'processed');
    assert.equal(attempts, 3);
    assert.equal(sleeps, 2);
  });

  it('publishes to the dead-letter topic after the attempt budget is spent', async () => {
    const published = [];
    let attempts = 0;
    const event = orderEvent();
    const outcome = await handleRecord(recordInput(event, {
      handler: async () => {
        attempts += 1;
        throw new Error('Simulated notification processing failure');
      },
      publishFailure: async (details) => {
        published.push(details);
      },
    }));

    assert.equal(attempts, 3);
    assert.equal(published.length, 1);
    assert.equal(published[0].failure.attempts, 3);
    assert.match(published[0].failure.reason, /Simulated notification processing failure/);
    assert.equal(outcome.commit, true);
    assert.equal(outcome.action, 'dlq');

    const dlqEvent = buildDlqEvent(published[0]);
    assert.equal(dlqEvent.eventType, 'order.processing.failed');
    assert.equal(dlqEvent.originalEvent.eventId, event.eventId);
    assert.equal(dlqEvent.failure.originalTopic, 'orders');
    assert.equal(dlqEvent.failure.partition, 0);
    assert.equal(dlqEvent.failure.offset, '4');
  });

  it('does not commit when the dead-letter publish fails', async () => {
    let attempts = 0;
    const outcome = await handleRecord(recordInput(orderEvent(), {
      handler: async () => {
        attempts += 1;
        throw new Error('still failing');
      },
      publishFailure: async () => {
        throw new Error('dlq unavailable');
      },
    }));

    assert.equal(attempts, 3);
    assert.equal(outcome.commit, false);
    assert.equal(outcome.action, 'dlq-publish-failed');
  });

  it('sends a malformed record to the dead-letter topic without retrying it', async () => {
    let handlerCalls = 0;
    const published = [];
    const outcome = await handleRecord({
      rawValue: '{not-json',
      topic: 'orders',
      partition: 2,
      offset: '8',
      consumerGroup: 'notification-service',
      maxAttempts: 3,
      backoffMs: 1,
      logger,
      handler: async () => {
        handlerCalls += 1;
      },
      publishFailure: async (details) => {
        published.push(details);
      },
    });

    assert.equal(handlerCalls, 0);
    assert.equal(published.length, 1);
    assert.equal(published[0].failure.attempts, 0);
    assert.equal(published[0].originalEvent, null);
    assert.match(published[0].failure.reason, /not valid JSON/);
    assert.equal(outcome.commit, true);
    assert.equal(outcome.action, 'dlq-malformed');
  });
});

describe('notification idempotency', () => {
  it('simulates one confirmation and skips the same event id', async () => {
    const lines = [];
    const processor = createNotificationProcessor({
      logger: {
        info(message, meta) {
          lines.push({ message, meta });
        },
        warn(message, meta) {
          lines.push({ message, meta });
        },
      },
    });
    const event = orderEvent();
    const context = { partition: 1, offset: '9' };

    const first = await processor.handle(event, context);
    const second = await processor.handle(event, context);

    assert.equal(first.duplicate, false);
    assert.equal(second.duplicate, true);
    assert.equal(lines.filter((line) => line.message === 'order confirmation simulated').length, 1);
    assert.equal(lines.filter((line) => line.message === 'duplicate order event skipped').length, 1);
    assert.equal(processor.processedEventIds.has('evt-1'), true);
  });

  it('does not remember an event whose simulated send failed', async () => {
    const processor = createNotificationProcessor({ logger });
    const event = orderEvent();
    event.data.simulateFailure = true;

    await assert.rejects(() => processor.handle(event, { partition: 0, offset: '1' }), /Simulated notification/);
    assert.equal(processor.processedEventIds.has(event.eventId), false);
  });
});

describe('analytics processing', () => {
  it('counts orders and sums revenue independently for each currency', async () => {
    const processor = createAnalyticsProcessor({ logger });
    await processor.handle(orderEvent(), { partition: 0, offset: '0' });
    const second = orderEvent({ eventId: 'evt-2' });
    second.data.orderId = 'ORD-2';
    second.data.amount = 1500;
    second.data.currency = 'USD';
    await processor.handle(second, { partition: 1, offset: '3' });

    assert.equal(processor.summary.ordersProcessed, 2);
    assert.equal(processor.summary.revenueByCurrency.INR, 5000);
    assert.equal(processor.summary.revenueByCurrency.USD, 1500);
  });
});
