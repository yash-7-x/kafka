const environment = require('../src/config/environment');
const { withAdmin } = require('../src/config/kafka');
const { createLogger } = require('../src/utils/logger');

const logger = createLogger('inspect-topics');

async function main() {
  await withAdmin(async (admin) => {
    const listed = await admin.listTopics();
    listed.sort();
    logger.info('topics on the cluster', {
      brokers: environment.kafka.brokers,
      topics: listed,
    });

    const names = [environment.kafka.ordersTopic, environment.kafka.dlqTopic].filter((topic) => listed.includes(topic));
    if (names.length === 0) {
      logger.warn('project topics are missing. Run npm run topics:create.');
      return;
    }

    const metadata = await admin.fetchTopicMetadata({ topics: names });
    for (const topic of metadata.topics) {
      const offsets = await admin.fetchTopicOffsets(topic.name);
      logger.info('topic details', {
        topic: topic.name,
        partitionCount: topic.partitions.length,
        partitions: topic.partitions.map((partition) => {
          const position = offsets.find((item) => item.partition === partition.partitionId);
          return {
            id: partition.partitionId,
            leader: partition.leader,
            replicas: partition.replicas,
            isr: partition.isr,
            earliestOffset: position ? position.low : null,
            latestOffset: position ? position.high : null,
          };
        }),
      });
    }
  });
}

main().catch((error) => {
  logger.error('topic inspection failed', { error: error.message });
  process.exit(1);
});
