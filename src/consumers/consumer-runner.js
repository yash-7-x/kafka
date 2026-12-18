const environment = require('../config/environment');
const { createConsumer, disconnectProducer } = require('../config/kafka');
const { handleRecord } = require('./record-handler');

function nextCommittedOffset(offset) {
  return (BigInt(offset) + 1n).toString();
}

function assignedPartitionCount(memberAssignment) {
  return Object.values(memberAssignment || {}).reduce((sum, partitions) => {
    return sum + (Array.isArray(partitions) ? partitions.length : 0);
  }, 0);
}

async function runConsumer({
  logger,
  groupId,
  clientId,
  topics,
  fromBeginning,
  handler,
  publishFailure,
  maxAttempts = environment.kafka.maxProcessingAttempts,
  backoffMs = environment.kafka.retryBackoffMs,
}) {
  const consumer = createConsumer({ groupId, clientId });
  let shuttingDown = false;

  consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
    const memberAssignment = payload.memberAssignment || {};
    const assignedPartitions = assignedPartitionCount(memberAssignment);
    logger.info('consumer joined group', {
      groupId: payload.groupId,
      memberId: payload.memberId,
      leaderId: payload.leaderId,
      isLeader: payload.isLeader,
      memberAssignment,
      assignedPartitions,
      note: assignedPartitions === 0
        ? 'This member has no partition assignment. A consumer group gives each partition to one member, so extra members stay idle.'
        : 'This member reads only the partitions in memberAssignment. Other members in the same group read the rest.',
    });
  });

  consumer.on(consumer.events.REBALANCING, ({ payload }) => {
    logger.info('consumer group rebalancing', {
      groupId: payload.groupId,
      memberId: payload.memberId,
    });
  });

  consumer.on(consumer.events.CRASH, ({ payload }) => {
    logger.error('consumer crashed', {
      groupId,
      error: payload.error ? payload.error.message : 'unknown error',
      restart: payload.restart,
    });
  });

  async function shutdown(signal) {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    logger.info('consumer shutting down', { signal, groupId, clientId });

    try {
      await consumer.disconnect();
    } catch (error) {
      logger.error('consumer disconnect failed', { error: error.message });
    }

    try {
      await disconnectProducer(clientId);
    } catch (error) {
      logger.error('producer disconnect failed', { error: error.message });
    }
  }

  process.once('SIGINT', () => {
    shutdown('SIGINT').finally(() => process.exit(0));
  });
  process.once('SIGTERM', () => {
    shutdown('SIGTERM').finally(() => process.exit(0));
  });

  await consumer.connect();
  logger.info('consumer connected', {
    groupId,
    clientId,
    brokers: environment.kafka.brokers,
  });

  for (const topic of topics) {
    // fromBeginning matters only when this group has no committed offset.
    // A restart of notification-service continues from its committed offset.
    await consumer.subscribe({ topic, fromBeginning });
  }

  logger.info('consumer subscribed', {
    groupId,
    clientId,
    topics,
    fromBeginning,
  });

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      const outcome = await handleRecord({
        rawValue: message.value ? message.value.toString() : '',
        topic,
        partition,
        offset: message.offset,
        consumerGroup: groupId,
        handler,
        publishFailure,
        maxAttempts,
        backoffMs,
        heartbeat,
        logger,
      });

      if (!outcome.commit) {
        throw new Error(outcome.reason || 'Record processing did not finish, so the offset was not committed');
      }

      // Kafka stores the next offset to read. Committing message.offset + 1
      // means this record is finished. Doing it here, after the handler and
      // any required dead-letter publish, is what keeps a failed record from
      // being acknowledged early.
      const committedOffset = nextCommittedOffset(message.offset);
      await consumer.commitOffsets([
        {
          topic,
          partition,
          offset: committedOffset,
        },
      ]);

      logger.info('offset committed', {
        groupId,
        topic,
        partition,
        consumedOffset: message.offset,
        committedOffset,
        action: outcome.action,
      });
    },
  });

  return consumer;
}

module.exports = {
  runConsumer,
  nextCommittedOffset,
};
