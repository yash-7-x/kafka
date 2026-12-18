const express = require('express');
const { createOrderRouter } = require('./routes/order.routes');
const { errorMiddleware, notFoundMiddleware } = require('./middleware/error.middleware');

function createApp({ orderService, checkHealth }) {
  if (!orderService || typeof orderService.createOrder !== 'function') {
    throw new Error('createApp requires an orderService');
  }
  if (typeof checkHealth !== 'function') {
    throw new Error('createApp requires a checkHealth function');
  }

  const app = express();
  app.disable('x-powered-by');
  app.use(express.json({ limit: '100kb' }));

  app.get('/', (req, res) => {
    res.status(200).json({
      name: 'kafka-event-streaming',
      description: 'Educational event-driven order platform. Services communicate through Apache Kafka instead of calling each other directly.',
      status: 'running',
      persistence: 'This API publishes order events. It does not store orders in a database.',
      endpoints: {
        health: 'GET /health',
        createOrder: 'POST /orders',
      },
    });
  });

  app.get('/health', async (req, res, next) => {
    try {
      const kafka = await checkHealth();
      const healthy = kafka.status === 'up';
      res.status(healthy ? 200 : 503).json({
        status: healthy ? 'ok' : 'degraded',
        api: 'up',
        kafka,
      });
    } catch (error) {
      next(error);
    }
  });

  app.use(createOrderRouter({ orderService }));
  app.use(notFoundMiddleware);
  app.use(errorMiddleware);

  return app;
}

module.exports = {
  createApp,
};
