const crypto = require('crypto');
const { validateOrderEvent } = require('../utils/validation');

function buildOrderCreatedEvent({
  eventId = crypto.randomUUID(),
  timestamp = new Date().toISOString(),
  orderId,
  customerId,
  amount,
  currency,
  items,
  simulateFailure = false,
}) {
  const data = {
    orderId,
    customerId,
    amount,
    currency,
    items: items.map((item) => ({
      productId: item.productId,
      quantity: item.quantity,
    })),
  };

  // Kept off the normal contract. Present only for the failure demonstration.
  if (simulateFailure) {
    data.simulateFailure = true;
  }

  return {
    eventId,
    eventType: 'order.created',
    eventVersion: 1,
    timestamp,
    data,
  };
}

function parseEventValue(rawValue) {
  if (rawValue === undefined || rawValue === null || rawValue === '') {
    return {
      event: null,
      errors: ['Event value is empty'],
    };
  }

  try {
    const event = JSON.parse(rawValue);
    const errors = validateOrderEvent(event);
    return { event, errors };
  } catch (error) {
    return {
      event: null,
      errors: [`Event value is not valid JSON: ${error.message}`],
    };
  }
}

function buildDlqEvent({
  originalEvent = null,
  rawValue = null,
  failure,
  eventId = crypto.randomUUID(),
  timestamp = new Date().toISOString(),
}) {
  const record = {
    eventId,
    eventType: 'order.processing.failed',
    eventVersion: 1,
    timestamp,
    failure: {
      consumerGroup: failure.consumerGroup,
      originalTopic: failure.topic,
      partition: failure.partition,
      offset: failure.offset,
      attempts: failure.attempts,
      reason: failure.reason,
      failedAt: failure.failedAt || timestamp,
    },
    originalEvent,
  };

  if (!originalEvent && rawValue !== null && rawValue !== undefined) {
    const text = String(rawValue);
    record.rawValue = text.length > 10000 ? `${text.slice(0, 10000)}...[truncated]` : text;
  }

  return record;
}

module.exports = {
  buildOrderCreatedEvent,
  parseEventValue,
  buildDlqEvent,
};
