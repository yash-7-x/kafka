const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { validateCreateOrder, validateOrderEvent } = require('../src/utils/validation');

function validOrder(overrides = {}) {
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

function validEvent() {
  return {
    eventId: 'evt-1',
    eventType: 'order.created',
    eventVersion: 1,
    timestamp: '2026-01-01T00:00:00.000Z',
    data: {
      orderId: 'ORD-123',
      customerId: 'CUS-101',
      amount: 5000,
      currency: 'INR',
      items: [
        {
          productId: 'PROD-101',
          quantity: 2,
        },
      ],
    },
  };
}

describe('order request validation', () => {
  it('accepts a complete order', () => {
    assert.deepEqual(validateCreateOrder(validOrder()), []);
  });

  it('accepts an order with an empty items array', () => {
    assert.deepEqual(validateCreateOrder(validOrder({ items: [] })), []);
  });

  it('rejects a missing customer id', () => {
    const errors = validateCreateOrder(validOrder({ customerId: '   ' }));
    assert.match(errors.join(' '), /customerId/);
  });

  it('rejects a missing request body', () => {
    const errors = validateCreateOrder(undefined);
    assert.match(errors.join(' '), /JSON object/);
  });

  it('rejects a zero, negative, or non-numeric amount', () => {
    assert.match(validateCreateOrder(validOrder({ amount: 0 })).join(' '), /amount/);
    assert.match(validateCreateOrder(validOrder({ amount: -10 })).join(' '), /amount/);
    assert.match(validateCreateOrder(validOrder({ amount: '5000' })).join(' '), /amount/);
  });

  it('rejects a blank or non-letter currency', () => {
    assert.match(validateCreateOrder(validOrder({ currency: '' })).join(' '), /currency/);
    assert.match(validateCreateOrder(validOrder({ currency: 'RUPEE' })).join(' '), /currency/);
  });

  it('rejects items when they are not an array', () => {
    assert.match(validateCreateOrder(validOrder({ items: null })).join(' '), /items must be an array/);
  });

  it('rejects invalid item quantities and product ids', () => {
    const fractional = validateCreateOrder(validOrder({
      items: [{ productId: 'PROD-101', quantity: 1.5 }],
    }));
    const zero = validateCreateOrder(validOrder({
      items: [{ productId: 'PROD-101', quantity: 0 }],
    }));
    const blankProduct = validateCreateOrder(validOrder({
      items: [{ productId: '  ', quantity: 1 }],
    }));

    assert.match(fractional.join(' '), /quantity must be a positive integer/);
    assert.match(zero.join(' '), /quantity must be a positive integer/);
    assert.match(blankProduct.join(' '), /productId/);
  });

  it('rejects a non-boolean simulateFailure flag', () => {
    const errors = validateCreateOrder(validOrder({ simulateFailure: 'yes' }));
    assert.match(errors.join(' '), /simulateFailure/);
  });
});

describe('consumed event validation', () => {
  it('accepts an order.created event', () => {
    assert.deepEqual(validateOrderEvent(validEvent()), []);
  });

  it('rejects an event without an event id or order id', () => {
    const missingEventId = validEvent();
    missingEventId.eventId = '';
    const missingOrderId = validEvent();
    delete missingOrderId.data.orderId;

    assert.match(validateOrderEvent(missingEventId).join(' '), /eventId/);
    assert.match(validateOrderEvent(missingOrderId).join(' '), /orderId/);
  });
});
