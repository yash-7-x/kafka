const environment = require('../src/config/environment');
const { withAdmin } = require('../src/config/kafka');
const { createLogger } = require('../src/utils/logger');

const logger = createLogger('create-topics');

function topicDefinition(name, partitions) {
  return {
    topic: name,
    numPartitions: partitions,
    replicationFactor: environment.kafka.replicationFactor,
  };
}

async function main() {
  const orders = topicDefinition(environment.kafka.ordersTopic, environment.kafka.ordersPartitions);
  const dlq = topicDefinition(environment.kafka.dlqTopic, environment.kafka.dlqPartitions);

  logger.info('creating topics', {
    brokers: environment.kafka.brokers,
    orders,
    dlq,
    dlqNote: 'The dead-letter topic uses one partition because failed records are inspected as a single stream.',
  });

  await withAdmin(async (admin) => {
    const created = await admin.createTopics({
      waitForLeaders: true,
      timeout: 15000,
      topics: [orders, dlq],
    });

    logger.info('createTopics finished', {
      created,
      detail: created
        ? 'Topics were created.'
        : 'Topics already existed. Existing partition counts were left unchanged.',
    });

    const metadata = await admin.fetchTopicMetadata({
      topics: [environment.kafka.ordersTopic, environment.kafka.dlqTopic],
    });

    metadata.topics.forEach((topic) => {
      logger.info('topic is ready', {
        topic: topic.name,
        partitionCount: topic.partitions.length,
        partitions: topic.partitions.map((partition) => ({
          id: partition.partitionId,
          leader: partition.leader,
          replicas: partition.replicas,
          isr: partition.isr,
        })),
      });
    });
  });
}

main().catch((error) => {
  logger.error('topic creation failed', { error: error.message });
  process.exit(1);
});
