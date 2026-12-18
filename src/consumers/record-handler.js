const { parseEventValue } = require('../services/event.service');

async function defaultSleep(ms, heartbeat) {
  let remaining = ms;
  while (remaining > 0) {
    const step = Math.min(remaining, 250);
    await new Promise((resolve) => setTimeout(resolve, step));
    remaining -= step;
    if (heartbeat) {
      await heartbeat();
    }
  }
}

/**
 * Process one consumed record with a bounded retry loop.
 *
 * Delivery in this project is at-least-once. The caller commits the offset
 * only when this function returns commit: true, which happens after the
 * handler succeeds or after the failure record is durably published to the
 * dead-letter topic. A crash before that commit delivers the record again.
 *
 * Malformed records are not retried. The same bytes fail the same way, so
 * another attempt would only block the partition. Processing failures are
 * retried up to maxAttempts because those can be transient. The loop is a
 * counted for-loop, so one record cannot spin forever inside this process.
 *
 * If publishing to the dead-letter topic fails, commit stays false. The
 * record remains unacknowledged and can be delivered again. That preserves
 * the event, and it can also create a duplicate dead-letter record if a
 * later attempt succeeds after an earlier publish whose acknowledgement was
 * lost. This is not exactly-once processing.
 */
async function handleRecord({
  rawValue,
  topic,
  partition,
  offset,
  consumerGroup,
  handler,
  publishFailure,
  maxAttempts,
  backoffMs,
  heartbeat = async () => {},
  sleep = defaultSleep,
  now = () => new Date(),
  logger,
}) {
  const parsed = parseEventValue(rawValue);

  if (parsed.errors.length > 0) {
    const reason = parsed.errors.join('; ');
    logger.warn('malformed event sent toward the dead-letter topic', {
      topic,
      partition,
      offset,
      reason,
    });

    try {
      await publishFailure({
        originalEvent: parsed.event,
        rawValue,
        failure: {
          consumerGroup,
          topic,
          partition,
          offset,
          attempts: 0,
          reason,
          failedAt: now().toISOString(),
        },
      });
    } catch (error) {
      logger.error('dead-letter publish failed for a malformed event', {
        topic,
        partition,
        offset,
        error: error.message,
      });
      return {
        commit: false,
        action: 'dlq-publish-failed',
        reason: error.message,
      };
    }

    return {
      commit: true,
      action: 'dlq-malformed',
    };
  }

  let lastError = null;

  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      const result = await handler(parsed.event, {
        topic,
        partition,
        offset,
        attempt,
      });
      return {
        commit: true,
        action: 'processed',
        result,
      };
    } catch (error) {
      lastError = error;
      logger.warn('event processing failed', {
        eventId: parsed.event.eventId,
        topic,
        partition,
        offset,
        attempt,
        maxAttempts,
        error: error.message,
      });

      if (attempt < maxAttempts) {
        await sleep(backoffMs * attempt, heartbeat);
      }
    }
  }

  try {
    await publishFailure({
      originalEvent: parsed.event,
      rawValue,
      failure: {
        consumerGroup,
        topic,
        partition,
        offset,
        attempts: maxAttempts,
        reason: lastError.message,
        failedAt: now().toISOString(),
      },
    });
  } catch (error) {
    logger.error('dead-letter publish failed after retries were exhausted', {
      eventId: parsed.event.eventId,
      topic,
      partition,
      offset,
      error: error.message,
    });
    return {
      commit: false,
      action: 'dlq-publish-failed',
      reason: error.message,
    };
  }

  return {
    commit: true,
    action: 'dlq',
    attempts: maxAttempts,
  };
}

module.exports = {
  handleRecord,
};
