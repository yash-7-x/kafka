const environment = require('../config/environment');
const { connectProducer } = require('../config/kafka');
const { createLogger } = require('../utils/logger');

const logger = createLogger('order-producer');

/**
 * The message key decides the partition.
 *
 * KafkaJS uses the default Java-compatible murmur2 partitioner. It hashes
 * the key and maps that hash onto the topic's partitions. The same customerId
 * therefore keeps landing on the same partition, so that customer's events
 * stay in order relative to each other. Different customers can be handled
 * in parallel when their keys hash to different partitions.
 *
 * A missing key is spread round-robin and does not preserve per-customer order.
 */
function buildProducerRecord(event) {
  if (!event || !event.data || typeof event.data.customerId !== 'string' || event.data.customerId === '') {
    throw new Error('Cannot publish an order event without a customerId message key');
  }

  return {
    topic: environment.kafka.ordersTopic,
    // acks -1 waits for the full in-sync replica set. On this single-broker
    // cluster that set is the leader alone. The call does not return until
    // the broker has accepted the record, and a broker error is thrown
    // instead of being discarded.
    acks: -1,
    messages: [
      {
        key: event.data.customerId,
        value: JSON.stringify(event),
        headers: {
          'event-id': event.eventId,
          'event-type': event.eventType,
          'content-type': 'application/json',
        },
      },
    ],
  };
}

function metadataFromRecord(record, fallbackTopic) {
  if (!record || record.errorCode) {
    throw new Error(`Broker rejected the record (error code ${record ? record.errorCode : 'missing'})`);
  }

  const offset = record.baseOffset ?? record.offset;
  if (record.partition === undefined || offset === undefined) {
    throw new Error('Broker acknowledgement did not include a partition and offset');
  }

  return {
    topic: record.topicName || fallbackTopic,
    partition: record.partition,
    offset: String(offset),
  };
}

async function sendRecord(record, clientId) {
  const producer = await connectProducer(clientId);
  let records;
  try {
    records = await producer.send(record);
  } catch (error) {
    logger.error('publish failed', {
      topic: record.topic,
      error: error.message,
    });
    throw error;
  }

  const metadata = metadataFromRecord(records && records[0], record.topic);
  logger.info('event published', metadata);
  return metadata;
}

async function publishOrderEvent(event, clientId) {
  return sendRecord(buildProducerRecord(event), clientId);
}

async function publishDlqEvent(dlqEvent, clientId) {
  const key = (dlqEvent.originalEvent && dlqEvent.originalEvent.data && dlqEvent.originalEvent.data.customerId)
    || (dlqEvent.originalEvent && dlqEvent.originalEvent.eventId)
    || 'malformed';

  return sendRecord({
    topic: environment.kafka.dlqTopic,
    acks: -1,
    messages: [
      {
        key,
        value: JSON.stringify(dlqEvent),
        headers: {
          'event-id': dlqEvent.eventId,
          'event-type': dlqEvent.eventType,
          'content-type': 'application/json',
        },
      },
    ],
  }, clientId);
}

module.exports = {
  buildProducerRecord,
  publishOrderEvent,
  publishDlqEvent,
};
