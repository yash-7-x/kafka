function isPlainObject(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function validateCreateOrder(body) {
  const errors = [];

  if (!isPlainObject(body)) {
    return ['Request body must be a JSON object'];
  }

  if (typeof body.customerId !== 'string' || body.customerId.trim() === '') {
    errors.push('customerId is required and must be a non-empty string');
  } else if (body.customerId.trim().length > 64) {
    errors.push('customerId must be 64 characters or fewer');
  }

  if (typeof body.amount !== 'number' || !Number.isFinite(body.amount) || body.amount <= 0) {
    errors.push('amount must be a positive number');
  }

  if (typeof body.currency !== 'string' || !/^[A-Za-z]{3}$/.test(body.currency.trim())) {
    errors.push('currency must be a 3-letter code such as INR');
  }

  if (!Array.isArray(body.items)) {
    errors.push('items must be an array');
  } else if (body.items.length > 100) {
    errors.push('items must contain 100 entries or fewer');
  } else {
    body.items.forEach((item, index) => {
      if (!isPlainObject(item)) {
        errors.push(`items[${index}] must be an object`);
        return;
      }

      if (typeof item.productId !== 'string' || item.productId.trim() === '') {
        errors.push(`items[${index}].productId must be a non-empty string`);
      } else if (item.productId.trim().length > 64) {
        errors.push(`items[${index}].productId must be 64 characters or fewer`);
      }

      if (!Number.isInteger(item.quantity) || item.quantity <= 0) {
        errors.push(`items[${index}].quantity must be a positive integer`);
      }
    });
  }

  if (body.simulateFailure !== undefined && typeof body.simulateFailure !== 'boolean') {
    errors.push('simulateFailure must be a boolean when it is provided');
  }

  return errors;
}

function validateOrderEvent(event) {
  const errors = [];

  if (!isPlainObject(event)) {
    return ['Event must be a JSON object'];
  }

  if (typeof event.eventId !== 'string' || event.eventId.trim() === '') {
    errors.push('eventId is required');
  }

  if (event.eventType !== 'order.created') {
    errors.push('eventType must be order.created');
  }

  if (event.eventVersion !== 1) {
    errors.push('eventVersion must be 1');
  }

  if (typeof event.timestamp !== 'string' || Number.isNaN(Date.parse(event.timestamp))) {
    errors.push('timestamp must be an ISO-8601 date string');
  }

  if (!isPlainObject(event.data)) {
    errors.push('data is required');
    return errors;
  }

  const dataErrors = validateCreateOrder({
    customerId: event.data.customerId,
    amount: event.data.amount,
    currency: event.data.currency,
    items: event.data.items,
  });

  dataErrors.forEach((error) => {
    errors.push(`data: ${error}`);
  });

  if (typeof event.data.orderId !== 'string' || event.data.orderId.trim() === '') {
    errors.push('data.orderId is required');
  }

  return errors;
}

module.exports = {
  validateCreateOrder,
  validateOrderEvent,
};
