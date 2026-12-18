const environment = require('./config/environment');
const { checkBrokerHealth, connectProducer, disconnectKafka } = require('./config/kafka');
const { createApp } = require('./app');
const { publishOrderEvent } = require('./producers/order.producer');
const { createOrderService } = require('./services/order.service');
const { createLogger } = require('./utils/logger');

const logger = createLogger('order-api');

async function start() {
  const orderService = createOrderService({
    publish: (event) => publishOrderEvent(event, environment.kafka.clientId),
  });
  const app = createApp({
    orderService,
    checkHealth: checkBrokerHealth,
  });

  const server = await new Promise((resolve, reject) => {
    const listening = app.listen(environment.port, () => {
      logger.info('HTTP server listening', { port: environment.port });
      resolve(listening);
    });
    listening.on('error', reject);
  });

  try {
    await connectProducer(environment.kafka.clientId);
  } catch (error) {
    logger.error('Kafka producer is not connected. GET /health will report Kafka as down until the broker is reachable.', {
      error: error.message,
      brokers: environment.kafka.brokers,
    });
  }

  let shuttingDown = false;

  async function shutdown(signal) {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    logger.info('shutting down', { signal });
    const forceExit = setTimeout(() => {
      logger.error('shutdown timed out');
      process.exit(1);
    }, 10000);
    forceExit.unref();

    await new Promise((resolve) => {
      server.close(() => resolve());
    });
    clearTimeout(forceExit);

    try {
      await disconnectKafka();
    } catch (error) {
      logger.error('Kafka disconnect failed', { error: error.message });
    }

    process.exit(0);
  }

  process.on('SIGINT', () => {
    shutdown('SIGINT');
  });
  process.on('SIGTERM', () => {
    shutdown('SIGTERM');
  });
  process.on('unhandledRejection', (error) => {
    logger.error('unhandled rejection', {
      error: error && error.message ? error.message : String(error),
    });
  });

  return server;
}

if (require.main === module) {
  start().catch((error) => {
    logger.error('server failed to start', { error: error.message });
    process.exit(1);
  });
}

module.exports = {
  start,
};
