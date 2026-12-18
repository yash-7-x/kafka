const { AssignerProtocol } = require('kafkajs');
const environment = require('../src/config/environment');
const { withAdmin } = require('../src/config/kafka');
const { createLogger } = require('../src/utils/logger');

const logger = createLogger('inspect-groups');

function decodeAssignment(memberAssignment) {
  if (!memberAssignment) {
    return {};
  }

  if (!Buffer.isBuffer(memberAssignment)) {
    return memberAssignment.assignment || memberAssignment;
  }

  if (memberAssignment.length === 0) {
    return {};
  }

  try {
    const decoded = AssignerProtocol.MemberAssignment.decode(memberAssignment);
    return decoded && decoded.assignment ? decoded.assignment : {};
  } catch (error) {
    return { decodeError: error.message };
  }
}

function lagBetween(latestOffset, committedOffset) {
  if (committedOffset === undefined || committedOffset === null || String(committedOffset) === '-1') {
    return null;
  }

  const lag = BigInt(latestOffset) - BigInt(committedOffset);
  return lag < 0n ? '0' : lag.toString();
}

async function describeGroup(admin, groupId) {
  const described = await admin.describeGroups([groupId]);
  const group = described.groups[0];
  const topicNames = [environment.kafka.ordersTopic, environment.kafka.dlqTopic];
  let committed = [];
  try {
    committed = await admin.fetchOffsets({
      groupId,
      topics: topicNames,
    });
  } catch (error) {
    logger.warn('could not fetch committed offsets', {
      groupId,
      error: error.message,
    });
  }

  const latestByTopic = {};
  for (const topic of topicNames) {
    try {
      latestByTopic[topic] = await admin.fetchTopicOffsets(topic);
    } catch (error) {
      latestByTopic[topic] = [];
      logger.warn('could not read topic offsets', { topic, error: error.message });
    }
  }

  const offsets = committed.map((topicOffsets) => ({
    topic: topicOffsets.topic,
    partitions: topicOffsets.partitions.map((partition) => {
      const latest = (latestByTopic[topicOffsets.topic] || []).find((item) => item.partition === partition.partition);
      const committedOffset = String(partition.offset) === '-1' ? null : String(partition.offset);
      return {
        partition: partition.partition,
        committedOffset,
        latestOffset: latest ? latest.high : null,
        // Lag is how many records are still unread. It is latestOffset minus
        // the committed offset. The committed offset is the next record to
        // read, so a consumer that is caught up has lag 0.
        lag: latest && committedOffset !== null ? lagBetween(latest.high, committedOffset) : null,
      };
    }),
  }));

  return {
    groupId: group.groupId,
    state: group.state,
    protocol: group.protocol,
    protocolType: group.protocolType,
    members: (group.members || []).map((member) => ({
      memberId: member.memberId,
      clientId: member.clientId,
      clientHost: member.clientHost,
      assignment: decodeAssignment(member.memberAssignment),
    })),
    offsets,
  };
}

async function main() {
  await withAdmin(async (admin) => {
    const listed = await admin.listGroups();
    const groups = (listed.groups || []).filter((group) => group.protocolType === 'consumer');

    if (groups.length === 0) {
      logger.info('no consumer groups found', {
        hint: 'Start a notification or analytics consumer, then run this script again.',
      });
      return;
    }

    for (const group of groups) {
      try {
        const details = await describeGroup(admin, group.groupId);
        logger.info('consumer group', details);
      } catch (error) {
        logger.error('could not describe consumer group', {
          groupId: group.groupId,
          error: error.message,
        });
      }
    }
  });
}

main().catch((error) => {
  logger.error('consumer group inspection failed', { error: error.message });
  process.exit(1);
});
