const crypto = require('crypto');
const environment = require('../config/environment');
const { buildOrderCreatedEvent } = require('../services/event.service');
const { AppError } = require('../utils/errors');
const { validateCreateOrder } = require('../utils/validation');

function normalizeItems(items) {
  return items.map((item) => ({
    productId: item.productId.trim(),
    quantity: item.quantity,
  }));
}

function createOrderService({
  publish,
  createId = () => crypto.randomUUID(),
  now = () => new Date(),
}) {
  if (typeof publish !== 'function') {
    throw new Error('createOrderService requires a publish function');
  }

  return {
    /**
     * Validate the request, build an order.created event, and publish it.
     * Nothing is written to an order database. Kafka is the record of the event.
     */
    async createOrder(input) {
      const errors = validateCreateOrder(input);
      if (errors.length > 0) {
        throw new AppError('Validation failed', 400, errors);
      }

      const orderId = `ORD-${createId().replace(/-/g, '').slice(0, 8).toUpperCase()}`;
      const event = buildOrderCreatedEvent({
        eventId: createId(),
        timestamp: now().toISOString(),
        orderId,
        customerId: input.customerId.trim(),
        amount: input.amount,
        currency: input.currency.trim().toUpperCase(),
        items: normalizeItems(input.items),
        simulateFailure: input.simulateFailure === true,
      });

      let metadata;
      try {
        metadata = await publish(event);
      } catch (error) {
        throw new AppError('Failed to publish order event', 503, [error.message]);
      }

      if (!metadata || metadata.partition === undefined || metadata.offset === undefined) {
        throw new AppError('Failed to publish order event', 503, [
          'Kafka did not return a partition and offset',
        ]);
      }

      return {
        message: 'Order event published. This project does not store orders in a database.',
        orderId,
        eventId: event.eventId,
        topic: metadata.topic || environment.kafka.ordersTopic,
        partition: metadata.partition,
        offset: metadata.offset,
      };
    },
  };
}

module.exports = {
  createOrderService,
};
