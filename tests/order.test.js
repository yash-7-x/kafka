process.env.LOG_LEVEL = 'error';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const express = require('express');
const request = require('supertest');
const { createApp } = require('../src/app');
const { errorMiddleware } = require('../src/middleware/error.middleware');
const { buildProducerRecord } = require('../src/producers/order.producer');
const { buildOrderCreatedEvent } = require('../src/services/event.service');
const { createOrderService } = require('../src/services/order.service');

function idsInOrder(...values) {
  let index = 0;
  return () => {
    const value = values[index];
    index += 1;
    return value;
  };
}

function validBody(overrides = {}) {
  return {
    customerId: 'CUS-101',
    amount: 5000,
    currency: 'INR',
    items: [
      {
        productId: 'PROD-101',
        quantity: 2,
      },
    ],
    ...overrides,
  };
}

function buildApp({ publish, checkHealth } = {}) {
  const published = [];
  const orderService = createOrderService({
    publish: publish || (async (event) => {
      published.push(event);
      return {
        topic: 'orders',
        partition: 1,
        offset: '15',
      };
    }),
    createId: idsInOrder('abc12345-1111-2222-3333-444444444444', 'evt-123'),
    now: () => new Date('2026-01-01T00:00:00.000Z'),
  });

  const app = createApp({
    orderService,
    checkHealth: checkHealth || (async () => ({
      status: 'up',
      clusterId: 'test-cluster',
      brokers: [{ nodeId: 1, host: 'localhost', port: 9092 }],
    })),
  });

  return { app, published };
}

describe('order event construction', () => {
  it('builds the order.created contract', () => {
    const event = buildOrderCreatedEvent({
      eventId: 'evt-123',
      timestamp: '2026-01-01T00:00:00.000Z',
      orderId: 'ORD-123',
      customerId: 'CUS-101',
      amount: 5000,
      currency: 'INR',
      items: [{ productId: 'PROD-101', quantity: 2 }],
    });

    assert.deepEqual(event, {
      eventId: 'evt-123',
      eventType: 'order.created',
      eventVersion: 1,
      timestamp: '2026-01-01T00:00:00.000Z',
      data: {
        orderId: 'ORD-123',
        customerId: 'CUS-101',
        amount: 5000,
        currency: 'INR',
        items: [{ productId: 'PROD-101', quantity: 2 }],
      },
    });
  });

  it('adds simulateFailure only when the caller asks for the failure demonstration', () => {
    const event = buildOrderCreatedEvent({
      eventId: 'evt-123',
      orderId: 'ORD-123',
      customerId: 'CUS-101',
      amount: 5000,
      currency: 'INR',
      items: [],
      simulateFailure: true,
    });

    assert.equal(event.data.simulateFailure, true);
  });

  it('uses customerId as the Kafka message key and asks for a full acknowledgement', () => {
    const event = buildOrderCreatedEvent({
      eventId: 'evt-123',
      orderId: 'ORD-123',
      customerId: 'CUS-101',
      amount: 5000,
      currency: 'INR',
      items: [],
    });
    const record = buildProducerRecord(event);

    assert.equal(record.topic, 'orders');
    assert.equal(record.acks, -1);
    assert.equal(record.messages[0].key, 'CUS-101');
    assert.equal(JSON.parse(record.messages[0].value).eventId, 'evt-123');
    assert.equal(record.messages[0].headers['event-type'], 'order.created');
  });

  it('keeps the same key for the same customer and a different key for another customer', () => {
    const first = buildProducerRecord(buildOrderCreatedEvent({
      eventId: 'evt-1',
      orderId: 'ORD-1',
      customerId: 'CUS-101',
      amount: 10,
      currency: 'INR',
      items: [],
    }));
    const second = buildProducerRecord(buildOrderCreatedEvent({
      eventId: 'evt-2',
      orderId: 'ORD-2',
      customerId: 'CUS-101',
      amount: 20,
      currency: 'INR',
      items: [],
    }));
    const third = buildProducerRecord(buildOrderCreatedEvent({
      eventId: 'evt-3',
      orderId: 'ORD-3',
      customerId: 'CUS-202',
      amount: 30,
      currency: 'INR',
      items: [],
    }));

    assert.equal(first.messages[0].key, second.messages[0].key);
    assert.notEqual(first.messages[0].key, third.messages[0].key);
  });

  it('refuses to publish an event without a key', () => {
    assert.throws(
      () => buildProducerRecord({ eventId: 'evt-1', data: {} }),
      /customerId message key/,
    );
  });
});

describe('order API', () => {
  it('returns project information', async () => {
    const { app } = buildApp();
    const response = await request(app).get('/');

    assert.equal(response.status, 200);
    assert.equal(response.body.name, 'kafka-event-streaming');
    assert.match(response.body.persistence, /does not store orders/);
  });

  it('reports Kafka health separately from the API process', async () => {
    const healthy = buildApp();
    const up = await request(healthy.app).get('/health');
    assert.equal(up.status, 200);
    assert.equal(up.body.api, 'up');
    assert.equal(up.body.kafka.status, 'up');

    const degraded = buildApp({
      checkHealth: async () => ({ status: 'down', error: 'connection refused' }),
    });
    const down = await request(degraded.app).get('/health');
    assert.equal(down.status, 503);
    assert.equal(down.body.status, 'degraded');
    assert.equal(down.body.api, 'up');
    assert.equal(down.body.kafka.status, 'down');
  });

  it('publishes a valid order and returns 202 with broker metadata', async () => {
    const { app, published } = buildApp();
    const response = await request(app).post('/orders').send(validBody());

    assert.equal(response.status, 202);
    assert.equal(response.body.orderId, 'ORD-ABC12345');
    assert.equal(response.body.eventId, 'evt-123');
    assert.equal(response.body.topic, 'orders');
    assert.equal(response.body.partition, 1);
    assert.equal(response.body.offset, '15');
    assert.match(response.body.message, /does not store orders/);
    assert.equal(published[0].eventType, 'order.created');
    assert.equal(published[0].data.customerId, 'CUS-101');
    assert.equal(published[0].data.currency, 'INR');
    assert.equal(published[0].data.simulateFailure, undefined);
  });

  it('rejects a missing customer id, an invalid amount, and an invalid quantity', async () => {
    const { app, published } = buildApp();

    const missingCustomer = await request(app).post('/orders').send(validBody({ customerId: '' }));
    const invalidAmount = await request(app).post('/orders').send(validBody({ amount: -5 }));
    const invalidQuantity = await request(app).post('/orders').send(validBody({
      items: [{ productId: 'PROD-101', quantity: 0 }],
    }));

    assert.equal(missingCustomer.status, 400);
    assert.match(missingCustomer.body.details.join(' '), /customerId/);
    assert.equal(invalidAmount.status, 400);
    assert.match(invalidAmount.body.details.join(' '), /amount/);
    assert.equal(invalidQuantity.status, 400);
    assert.match(invalidQuantity.body.details.join(' '), /quantity/);
    assert.equal(published.length, 0);
  });

  it('rejects malformed JSON', async () => {
    const { app } = buildApp();
    const response = await request(app)
      .post('/orders')
      .set('Content-Type', 'application/json')
      .send('{"customerId":');

    assert.equal(response.status, 400);
    assert.match(response.body.error, /valid JSON/);
  });

  it('returns 503 when publishing fails and does not pretend the order was saved', async () => {
    const { app } = buildApp({
      publish: async () => {
        throw new Error('broker unavailable');
      },
    });

    const response = await request(app).post('/orders').send(validBody());
    assert.equal(response.status, 503);
    assert.match(response.body.error, /Failed to publish/);
    assert.match(response.body.details.join(' '), /broker unavailable/);
  });

  it('returns 404 for an unknown path', async () => {
    const { app } = buildApp();
    const response = await request(app).get('/missing');
    assert.equal(response.status, 404);
  });

  it('hides unexpected error details', async () => {
    const app = express();
    app.get('/boom', () => {
      throw new Error('super-secret');
    });
    app.use(errorMiddleware);

    const response = await request(app).get('/boom');
    assert.equal(response.status, 500);
    assert.equal(response.body.error, 'Internal server error');
    assert.equal(JSON.stringify(response.body).includes('super-secret'), false);
  });
});
