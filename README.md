# Kafka Event Streaming

An educational event-driven order platform. A client creates an order through an HTTP API. The API publishes an `order.created` event to Apache Kafka. A notification service and an analytics service consume that event independently. They never call each other.

This project is a learning system with production-inspired practices. It is not a production deployment. It runs one Kafka broker, stores no orders in a database, and keeps idempotency state in memory.

## Problem

An online shop has to confirm the order to the customer and update revenue figures. If the API calls the email service and the analytics service directly, three things go wrong:

- The API waits for both services, so a slow email sender makes checkout slow.
- Adding a new reaction, such as fraud review, means changing the API.
- If analytics is down, the API has to decide whether checkout fails too.

In this project the API's job ends when Kafka accepts the event. Each downstream service reads the same event when it is ready, at its own pace.

## Why event-driven architecture helps

The services share a contract, the `order.created` event, instead of sharing internal HTTP endpoints.

- The API stays available even when a consumer is restarted.
- Notification and analytics can be deployed, scaled, and replayed separately.
- A new consumer can subscribe later without changing the publisher.
- Kafka keeps the event until the consumers have moved past it, so a short outage does not drop the order.

The tradeoff is that work is no longer a single request/response. The HTTP call returns when the event is published, not when the email has been "sent". Delivery to consumers is at-least-once, so a consumer must tolerate seeing the same event more than once.

## System architecture

```mermaid
flowchart LR
  Client[HTTP client] --> API[Order API]
  API --> Producer[Order producer]
  Producer --> Orders[orders topic]
  Orders --> Notification[notification-service]
  Orders --> Analytics[analytics-service]
  Notification --> DLQ[orders.dlq]
```

```mermaid
sequenceDiagram
  participant Client
  participant API as Order API
  participant Kafka as orders topic
  participant Notification as notification-service
  participant Analytics as analytics-service

  Client->>API: POST /orders
  API->>API: Validate the request and build order.created
  API->>Kafka: Publish the event with key = customerId
  Kafka-->>API: Partition and offset
  API-->>Client: 202 Accepted
  Kafka->>Notification: Deliver the event to this group
  Kafka->>Analytics: Deliver the same event to the other group
  Notification->>Notification: Simulate an order confirmation
  Analytics->>Analytics: Add the amount to the revenue summary
```

Nothing in the notification service imports the analytics service. Kafka is the only link between them.

## How the producer works

`src/producers/order.producer.js` turns an event object into one Kafka record.

- The record value is the JSON event.
- The record key is `customerId`.
- `acks: -1` waits until the broker acknowledgement comes back. The publish call throws if the broker rejects the record. Failures are not dropped.
- The producer is idempotent. If a publish times out and KafkaJS retries it, the broker keeps one copy of that record. This protects the log from duplicates caused by producer retries. It does not make the whole system exactly-once, because a consumer can still process a record twice.

On this single-broker cluster, `acks: -1` means "the only replica has the record". It does not protect the event if that one broker's disk is lost.

The API returns `202 Accepted` together with the topic, partition, and offset from that acknowledgement. `202` means the event was accepted for later processing. It does not mean a confirmation email has already gone out.

## How the broker works

The broker is one Apache Kafka process running in KRaft mode. KRaft stores cluster metadata inside Kafka itself, so this project does not run ZooKeeper.

Docker Compose starts a container named `kafka-lab` and publishes port `9092`. Node.js runs on Windows, outside Docker, so the broker has two client listeners:

| Listener | Who uses it | Advertised address |
| --- | --- | --- |
| `PLAINTEXT` | The broker talking to itself inside Docker | `kafka-lab:29092` |
| `PLAINTEXT_HOST` | Node.js on Windows | `localhost:9092` |
| `CONTROLLER` | The KRaft controller | `kafka-lab:29093`, not advertised to clients |

If the broker advertised only `kafka-lab`, Windows could not resolve that name. If it advertised only `localhost` for internal traffic, the process inside Docker would try to reach itself through a name that points at the wrong place. The split is what makes `localhost:9092` work from this machine.

The topic data is stored in a Docker volume named `kafka_data`, mounted at the broker's log directory. `docker compose down` keeps the volume. `docker compose down -v` deletes it.

Automatic topic creation is turned off. Topics exist because `npm run topics:create` creates them. A typo in a topic name then fails visibly instead of silently creating a one-partition topic.

## Topics and partitions

Two topics are created:

| Topic | Partitions | Replication factor | Role |
| --- | --- | --- | --- |
| `orders` | 3 | 1 | The stream of `order.created` events |
| `orders.dlq` | 1 | 1 | Events a consumer could not process |

A partition is an ordered, append-only log. Offset `0` is the first record in that partition, offset `1` is the next, and so on. Order is guaranteed inside one partition, not across the whole topic.

Three partitions let three consumers in one group work at the same time. Replication factor `1` is required here because there is only one broker. A factor of `3` would be rejected.

`orders.dlq` has one partition so failed events can be read as a single stream while you are learning. The original partition and offset are stored inside the dead-letter record.

## Message keys and partition assignment

The producer sets the Kafka message key to `customerId`. KafkaJS uses the default murmur2 partitioner, the same family of hash the Java client uses. The hash of the key is mapped onto `0`, `1`, or `2`.

That gives two useful properties:

- Events for `CUS-101` keep going to the same partition, so that customer's orders stay in order relative to each other.
- Events for other customers can land on other partitions and be consumed in parallel.

A record with no key is spread round-robin. This project refuses to publish an order event without a `customerId` key.

The hash can still place two different customers on the same partition. That is normal. Equality of keys is stable; different keys are not guaranteed to be split evenly in a tiny sample.

Check it by posting two orders for `CUS-101` and one for `CUS-202`. The `partition` field in the `202` response stays the same for `CUS-101`.

## Consumer groups

A consumer group is a set of processes sharing one group id and a set of committed offsets.

- `notification-service` is one group.
- `analytics-service` is a different group.

Kafka assigns each partition of `orders` to one member of a group. Two members of `notification-service` never read the same partition at the same time. The two groups do not coordinate with each other, so both groups receive every event.

The group coordinator also rebalances. When a member joins or leaves, the group revokes partitions and assigns them again. The consumers log `consumer group rebalancing` and then `consumer joined group` with the new `memberAssignment`.

`group.initial.rebalance.delay.ms` is `0` in this lab so that assignment shows up quickly. A busier cluster waits briefly so several members can join in one rebalance.

## Consumer offsets

An offset is the position of one record inside one partition. It is not a timestamp, and it is not shared across partitions.

Kafka stores a group's progress as the **next offset to read**. After a consumer finishes the record at offset `4`, this project commits offset `5`. The commit happens in `src/consumers/consumer-runner.js` only after processing has finished.

| Situation | What happens |
| --- | --- |
| The handler succeeds and the commit succeeds | A restart continues at the next record |
| The process crashes before the commit | The same record is delivered again |
| The handler keeps failing, and the dead-letter publish succeeds | The offset is committed so the partition can move on |
| The dead-letter publish fails | The offset is not committed. The record stays available |
| A different group reads the same partition | It has its own committed offsets |

Consumers in this project set `autoCommit: false`. KafkaJS would otherwise commit on a timer, which can mark a record complete before the handler, or before the dead-letter publish, has finished.

Committing only after success is what makes at-least-once delivery concrete. If the confirmation is simulated and the process dies before the commit, the next start simulates it again. That is why duplicate handling exists.

## Event replay

Replay means reading events that were already consumed. Two safe options are below. Use a new group when you want to leave `notification-service` where it is.

Do not delete a group, and do not reset its offsets, while members of that group are still running. Stop the consumers with `Ctrl+C` first. Kafka rejects an offset reset for an active group, which is the behavior you want.

**Option 1. A new group.** This is the safer replay. In a new PowerShell window:

```powershell
$env:CONSUMER_GROUP_ID = "notification-replay-1"
$env:KAFKA_FROM_BEGINNING = "true"
npm run consumer:notification
```

`KAFKA_FROM_BEGINNING` is used only when the group has no committed offset yet. It does not rewind a group that already has offsets. A shell variable wins over `.env` because dotenv does not override variables that are already set. The variable stays in that window until you remove it:

```powershell
Remove-Item Env:CONSUMER_GROUP_ID
Remove-Item Env:KAFKA_FROM_BEGINNING
```

**Option 2. Reset the existing group after its members have stopped.**

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group notification-service --reset-offsets --to-earliest --topic orders --execute
```

Start the notification consumer again. It reads the topic from the beginning and commits new offsets as it goes.

The analytics totals live in memory. A replay into a new analytics group counts the same orders again. That is intentional: the analytics service has no idempotency store, so the double count is visible.

## Notification service

Group id: `notification-service`.

For each valid `order.created` event the consumer:

1. Parses the JSON and checks the event shape.
2. Skips the simulated send when this process has already handled that `eventId`.
3. Logs the customer, order, partition, and offset.
4. Logs a simulated confirmation email. No email is sent.
5. Commits the next offset.

Start it from the project directory in its own terminal:

```powershell
npm run consumer:notification
```

A bad JSON record does not stop the process. It is written to `orders.dlq`, then the offset is committed. A processing failure is retried and, if it still fails, also written to the dead-letter topic. See the failure section below.

## Analytics service

Group id: `analytics-service`.

This process reads the same `orders` topic. It adds `amount` to an in-memory total for that `currency`, increments an order count, and logs the running summary with the partition and offset.

It does not import the notification code and it does not care whether the notification service is up. An order published with `simulateFailure: true` still counts as revenue here, while the notification service sends that record to the dead-letter topic. That is the independence the project is here to show.

```powershell
npm run consumer:analytics
```

Restarting the process clears the totals. Kafka still remembers the group's offsets, so a normal restart does not recount old orders. A new group, or an offset reset, does.

## Dead-letter topic

`orders.dlq` holds events that this lab could not process on `orders`.

A dead-letter record looks like this:

```json
{
  "eventId": "a new id for the failure record",
  "eventType": "order.processing.failed",
  "eventVersion": 1,
  "timestamp": "2026-01-01T00:00:00.000Z",
  "failure": {
    "consumerGroup": "notification-service",
    "originalTopic": "orders",
    "partition": 0,
    "offset": "4",
    "attempts": 3,
    "reason": "Simulated notification processing failure",
    "failedAt": "2026-01-01T00:00:00.000Z"
  },
  "originalEvent": {}
}
```

Malformed values that are not valid events keep a truncated `rawValue` instead of `originalEvent`. The message key is the original `customerId` when one can be read.

Read the topic:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.dlq --from-beginning --max-messages 5
```

## Retry and failure handling

The retry loop is in `src/consumers/record-handler.js`.

- A record that is not valid JSON, or does not match `order.created`, goes straight to the dead-letter topic. Retrying the same bytes would fail the same way and would block the partition.
- A handler exception is retried up to `KAFKA_MAX_PROCESSING_ATTEMPTS` (default `3`). The loop is a counted `for` loop. One record cannot spin forever inside the process.
- The wait between attempts is `KAFKA_RETRY_BACKOFF_MS` multiplied by the attempt number. The consumer heartbeats during the wait so the group does not think it has died.
- After the last failed attempt, the original event and the failure metadata are published to `orders.dlq`. The offset on `orders` is committed only after that publish is acknowledged.
- If the dead-letter publish itself fails, the offset is not committed. The consumer raises the error, KafkaJS restarts consumption, and the record is delivered again. The event is kept. A later success can also write a second dead-letter record if an earlier publish had actually landed and the acknowledgement was lost.

The in-process counter is not durable. A crash on attempt 2 starts again at attempt 1 after restart. That bounds work inside one process lifetime, not across crashes.

To see the path on purpose, post an order with `simulateFailure: true`. Only the notification handler throws. Analytics still processes the event. The notification log shows three failures, then a dead-letter publish.

Limitations, stated plainly:

- This is at-least-once processing, not exactly-once.
- Retries happen inside the consumer. There is no separate retry topic.
- A crash after the dead-letter publish and before the offset commit can duplicate the dead-letter record.
- The idempotent producer prevents duplicates caused by producer retries. It does not cover consumer redelivery.

## Duplicate event handling

The notification consumer keeps a `Set` of `eventId` values it has finished. A second delivery of the same id in that same process logs `duplicate order event skipped` and does not simulate a second email. The id is added only after the simulated send. A failed attempt stays eligible for retry.

The set is gone when the process exits. Replay after a restart simulates the email again. That is the behavior to expect from an in-memory demo.

A production consumer stores the event id in a database and uses a unique constraint. Inserting the same id twice is then "already processed", and the record survives restarts. Even that pattern, paired with a normal Kafka consumer, is at-least-once handling of duplicates. It is not a claim of exactly-once end to end. Exactly-once across a database and Kafka needs a transactional outbox or a carefully scoped Kafka transaction, which this project does not implement.

The analytics consumer does not use the set. Replaying it counts revenue again, so the missing idempotency is easy to see.

The automated test `duplicate order event is not notified twice in the same process` covers the in-memory skip. A restarted process will not print the duplicate line for old events; it will treat them as new, because the set was cleared.

## Technology stack

- Node.js 18 or newer, CommonJS
- Express 5
- KafkaJS 2.2
- dotenv
- Node.js `crypto.randomUUID` for event ids
- Apache Kafka 3.9.1 in KRaft mode, image `apache/kafka:3.9.1`
- Docker Compose
- Node.js built-in test runner and Supertest

No email provider, database, or schema registry is installed. Structured logs are JSON lines written to the terminal.

## Folder structure

```text
kafka-event-streaming/
├── src/
│   ├── config/
│   │   ├── environment.js          # reads .env once
│   │   └── kafka.js                # shared clients, producer, health check
│   ├── producers/
│   │   └── order.producer.js       # orders and dead-letter publishes
│   ├── consumers/
│   │   ├── consumer-runner.js      # subscribe, rebalance logs, manual commit
│   │   ├── record-handler.js       # bounded retry and dead-letter decision
│   │   ├── notification.consumer.js
│   │   └── analytics.consumer.js
│   ├── services/
│   │   ├── order.service.js        # validate, build, publish
│   │   └── event.service.js        # event and dead-letter shapes
│   ├── routes/
│   │   └── order.routes.js
│   ├── middleware/
│   │   └── error.middleware.js
│   ├── utils/
│   │   ├── errors.js
│   │   ├── logger.js
│   │   └── validation.js
│   ├── app.js
│   └── server.js
├── scripts/
│   ├── create-topics.js
│   ├── inspect-topics.js
│   └── inspect-consumer-groups.js
├── tests/
│   ├── validation.test.js
│   ├── order.test.js
│   └── processing.test.js
├── docker-compose.yml
├── package.json
├── .env.example
└── README.md
```

`record-handler.js` and `consumer-runner.js` exist so the notification and analytics processes share one offset and retry policy instead of copying it. `errors.js` lets the order service describe an HTTP failure without importing Express middleware.

## Prerequisites

Install these on Windows before the first run:

- [Node.js 18 or newer](https://nodejs.org/) (this project was exercised on Node.js 24)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/), running, with the Linux engine
- Git
- PowerShell. Cursor and VS Code both work. Use the integrated terminal.

Kafka does not need to be installed on Windows. Docker runs it. The Node processes run directly on Windows and connect to `localhost:9092`.

Check the tools:

```powershell
node -v
npm -v
docker version
docker compose version
```

## Installation

Clone the repository and move into it:

```powershell
git clone https://github.com/yash-7-x/kafka.git
Set-Location kafka
```

If you already have this folder open in Cursor, skip the clone and use that folder as the working directory.

Install JavaScript dependencies:

```powershell
npm install
```

Create a local env file if you do not already have one:

```powershell
Copy-Item .env.example .env
```

`.env` is gitignored. `.env.example` is the committed template. No secrets are required for the local broker.

## Environment

| Variable | Default | Purpose |
| --- | --- | --- |
| `PORT` | `3000` | HTTP port |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated broker list |
| `KAFKA_CLIENT_ID` | `order-api` | Client id for the API producer |
| `KAFKA_ORDERS_TOPIC` | `orders` | Main topic |
| `KAFKA_DLQ_TOPIC` | `orders.dlq` | Dead-letter topic |
| `KAFKA_ORDERS_PARTITIONS` | `3` | Used by topic creation |
| `KAFKA_DLQ_PARTITIONS` | `1` | Used by topic creation |
| `KAFKA_REPLICATION_FACTOR` | `1` | Must stay `1` for this single broker |
| `KAFKA_NOTIFICATION_GROUP_ID` | `notification-service` | Notification group |
| `KAFKA_ANALYTICS_GROUP_ID` | `analytics-service` | Analytics group |
| `KAFKA_FROM_BEGINNING` | `false` | Earliest offset when the group has none |
| `KAFKA_MAX_PROCESSING_ATTEMPTS` | `3` | Handler attempts before the dead-letter topic |
| `KAFKA_RETRY_BACKOFF_MS` | `200` | Base backoff between attempts |

Runtime overrides, set in the terminal rather than in `.env`:

| Variable | Purpose |
| --- | --- |
| `CONSUMER_INSTANCE_ID` | Makes members easy to tell apart in the logs |
| `CONSUMER_GROUP_ID` | Replaces that process's group id, used for replay |

## Docker setup

From the project directory:

```powershell
docker compose up -d
```

Wait until the container is healthy:

```powershell
docker ps
```

`kafka-lab` should show a healthy status. The first start formats KRaft storage and can take about half a minute.

Follow the broker log:

```powershell
docker compose logs -f kafka
```

Stop following logs with `Ctrl+C`. That does not stop the broker.

Stop the broker and keep the topics:

```powershell
docker compose down
```

Stop the broker and delete the stored logs:

```powershell
docker compose down -v
```

## Create the topics

Topic creation is a Node.js admin script, not an automatic broker side effect.

```powershell
npm run topics:create
```

Running it again is safe. If the topics already exist, the script says so and leaves their partition counts alone.

Confirm the partition count:

```powershell
npm run topics:inspect
```

You should see `orders` with 3 partitions and `orders.dlq` with 1 partition. The same facts from inside the container:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

The Apache Kafka image keeps its tools in `/opt/kafka/bin`, and the script names end in `.sh`. `localhost:9092` works inside the container because that listener is bound on all interfaces.

## Run each service

Use one terminal per process. In Cursor or VS Code, open **Terminal > New Terminal**, or split the current terminal. The new-terminal shortcut is Ctrl+Shift+` (backtick). Each terminal's environment variables belong to that terminal.

**Terminal 1, the API**

```powershell
npm start
```

`npm run dev` restarts the API when files change.

**Terminal 2, notifications**

```powershell
$env:CONSUMER_INSTANCE_ID = "notification-a"
npm run consumer:notification
```

**Terminal 3, analytics**

```powershell
$env:CONSUMER_INSTANCE_ID = "analytics-a"
npm run consumer:analytics
```

Wait until each consumer logs `consumer joined group`. The notification member should list all three `orders` partitions while it is the only member of its group. Analytics does the same inside its own group.

Stop a process with `Ctrl+C`. The handlers disconnect the Kafka client before exiting.

## API

Base URL: `http://localhost:3000`

### `GET /`

Service description. This route does not contact Kafka.

```json
{
  "name": "kafka-event-streaming",
  "description": "Educational event-driven order platform. Services communicate through Apache Kafka instead of calling each other directly.",
  "status": "running",
  "persistence": "This API publishes order events. It does not store orders in a database.",
  "endpoints": {
    "health": "GET /health",
    "createOrder": "POST /orders"
  }
}
```

### `GET /health`

Checks the broker with a short-lived admin connection. The API can be up while Kafka is down. That response is `503` and `kafka.status` is `down`. A healthy response:

```json
{
  "status": "ok",
  "api": "up",
  "kafka": {
    "status": "up",
    "clusterId": "MkU3OEVBNTcwNTJENDM2Qk",
    "brokers": [
      { "nodeId": 1, "host": "localhost", "port": 9092 }
    ]
  }
}
```

The advertised host in that list is `localhost` because that is the listener the Windows client used.

### `POST /orders`

Request:

```json
{
  "customerId": "CUS-101",
  "amount": 5000,
  "currency": "INR",
  "items": [
    {
      "productId": "PROD-101",
      "quantity": 2
    }
  ]
}
```

Rules:

- `customerId` is a non-empty string.
- `amount` is a positive number. A numeric string such as `"5000"` is rejected so a client cannot quietly send the wrong JSON type.
- `currency` is three letters, such as `INR`. It is stored in upper case.
- `items` is an array. It may be empty.
- Each `productId` is a non-empty string.
- Each `quantity` is a positive integer.
- `simulateFailure` is optional. When it is `true`, the notification consumer fails on purpose. Analytics still counts the order.

Success, `202`:

```json
{
  "message": "Order event published. This project does not store orders in a database.",
  "orderId": "ORD-ABC12345",
  "eventId": "evt-123",
  "topic": "orders",
  "partition": 1,
  "offset": "15"
}
```

The published event:

```json
{
  "eventId": "evt-123",
  "eventType": "order.created",
  "eventVersion": 1,
  "timestamp": "2026-01-01T00:00:00.000Z",
  "data": {
    "orderId": "ORD-ABC12345",
    "customerId": "CUS-101",
    "amount": 5000,
    "currency": "INR",
    "items": [
      { "productId": "PROD-101", "quantity": 2 }
    ]
  }
}
```

Validation failure, `400`:

```json
{
  "error": "Validation failed",
  "details": [
    "customerId is required and must be a non-empty string"
  ]
}
```

Broker failure, `503`:

```json
{
  "error": "Failed to publish order event",
  "details": [
    "The producer is disconnected"
  ]
}
```

There is no order table to query afterwards. The evidence that the order happened is the Kafka record, the API's partition and offset, and the consumer logs.

PowerShell request:

```powershell
$body = @{
  customerId = "CUS-101"
  amount = 5000
  currency = "INR"
  items = @(
    @{ productId = "PROD-101"; quantity = 2 }
  )
} | ConvertTo-Json -Depth 5

Invoke-RestMethod -Method Post -Uri http://localhost:3000/orders -ContentType "application/json" -Body $body
```

Failure demonstration:

```powershell
$body = @{
  customerId = "CUS-101"
  amount = 5000
  currency = "INR"
  items = @(
    @{ productId = "PROD-101"; quantity = 1 }
  )
  simulateFailure = $true
} | ConvertTo-Json -Depth 5

Invoke-RestMethod -Method Post -Uri http://localhost:3000/orders -ContentType "application/json" -Body $body
```

## Postman

1. Create a request. Method `GET`, URL `http://localhost:3000/health`. Send. Confirm `kafka.status` is `up` before posting orders.
2. Create a request. Method `POST`, URL `http://localhost:3000/orders`.
3. Open **Body**, choose **raw**, and choose **JSON**.
4. Paste the order JSON from the section above. Send.
5. Expect `202` and a body with `orderId`, `eventId`, `partition`, and `offset`.
6. Look at the notification terminal and the analytics terminal. Both should log that same `eventId`. The partition and offset match. The group ids do not.
7. Send a second order for `CUS-101`. The partition should match the first response.
8. Change `amount` to `-1` and send again. Expect `400` and a `details` array. Neither consumer logs a new event.
9. Add `"simulateFailure": true` to a valid body and send. The notification terminal logs three failures and a dead-letter publish. The analytics terminal still logs the order.
10. Save the requests in a collection named `kafka-event-streaming` if you want to repeat the lab.

## Partition experiments

Publish a few orders while the consumers are running, then read the `partition` field and the `memberAssignment` log line.

**Experiment A. One topic, three partitions, one notification consumer**

Start a single notification consumer. Its join log lists all three partitions, for example `"orders": [0, 1, 2]`. One member owns the whole topic when it is alone in the group. Kafka does not leave partitions unassigned just because more members could exist later.

**Experiment B. Two notification consumers, one group**

Leave the first consumer running. In a second terminal:

```powershell
$env:CONSUMER_INSTANCE_ID = "notification-b"
npm run consumer:notification
```

Do not set `CONSUMER_GROUP_ID`. Both processes use `notification-service`. You will see a rebalance. After it settles, the two `memberAssignment` values split the three partitions. One member receives two partitions and the other receives one. The same partition is not listed for both members.

**Experiment C. Three consumers in that group**

Start `notification-c` the same way. Each member receives one partition. Adding the third member triggers another rebalance. This is as parallel as this topic can get, because there are three partitions.

**Experiment D. Four consumers, three partitions**

Start `notification-d`. The join log for one member shows `assignedPartitions` of `0` and a note that the member is idle. Kafka will not invent a fourth partition to give that process work. It waits until another member leaves. Stop one of the other three with `Ctrl+C` and the idle member joins the next rebalance with a partition.

**Experiment E. Two groups, one topic**

Run `npm run consumer:notification` and `npm run consumer:analytics` together. Post one order. Both terminals log the same `eventId`, partition, and offset. Then run:

```powershell
npm run groups:inspect
```

You should see `notification-service` and `analytics-service` as separate groups, each with its own committed offsets. Reading in one group does not move the other group's offsets.

While any of these consumers are running, inspect the group from the broker too:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group notification-service
```

The describe output shows members, assigned partitions, current offsets, and lag.

## Offset and replay experiments

1. Post an order with both consumers running. `npm run groups:inspect` shows a committed offset and a lag of `0` on the partitions that received the record. Lag is the latest offset minus the committed offset. The committed value is the next record to read, so a caught-up partition has lag `0`.
2. Stop the notification consumer with `Ctrl+C`. Post another order. Analytics logs it. Notification does not, because it is stopped. Start notification again without changing the group id. It reads the new record and does not repeat the older one. The committed offset told it where to resume.
3. Stop notification again. Reset that group's offsets with the command in the replay section, or start a new group with `KAFKA_FROM_BEGINNING=true`. The consumer logs the old events again. Analytics is unchanged if you did not reset the analytics group.
4. To see a crash window in the design, read the commit in `consumer-runner.js`. The offset moves only after the handler returns and any dead-letter publish has been acknowledged. A kill during the handler, before that commit, is the case that produces a duplicate delivery.

## Monitoring and debugging

Useful commands from the project directory:

```powershell
docker ps
docker compose logs -f kafka
docker compose ps
npm run topics:inspect
npm run groups:inspect
```

Broker tools:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group notification-service
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-service
```

`npm run groups:inspect` prints members, assignments, committed offsets, the latest offsets, and lag. Run it in a fourth terminal while the consumers are up.

If PowerShell reports that the input device is not a TTY, remove `-it` from any `docker exec -it` command you copied from elsewhere. The commands above do not need a TTY.

### Common errors

| What you see | What it usually means |
| --- | --- |
| `ECONNREFUSED 127.0.0.1:9092` | Docker Desktop is stopped, `kafka-lab` is not running, or it is not healthy yet |
| `GET /health` returns `503` while `GET /` returns `200` | The API process is up and the broker is not. This is the health check doing its job |
| `This server does not host this topic-partition` or metadata that points at a hostname other than `localhost` | The advertised listener is wrong for a Windows client. Use this repository's Compose file |
| `UNKNOWN_TOPIC_OR_PARTITION` | The topics were not created. Run `npm run topics:create` |
| The consumer starts and never logs an order | The group already committed an offset at the end of the topic, or the order was produced before you subscribed and `KAFKA_FROM_BEGINNING` is false. Use a new group, or reset offsets while the group is stopped |
| Offset reset says the group is active | A consumer with that group id is still running. Stop it first |
| One of four notification consumers is idle | Expected. Three partitions cannot be assigned to four members |
| `The producer is disconnected` on `POST /orders` | The broker was down at publish time. Check `docker ps`, then post again |
| `TimeoutNegativeWarning` mentioning a large negative number | A known KafkaJS 2.2 timer warning on current Node.js versions. Node clamps the timer to 1ms. Topic creation, publish, and consume still completed in this project |
| `The coordinator is loading` or `The group coordinator is not available` once at startup | The broker is still creating internal coordinator state. KafkaJS retries. Wait for `producer connected` or `consumer joined group` |
| `The group is rebalancing, so a rejoin is needed` | A member joined or left. The next lines should be `consumer group rebalancing` and a new `consumer joined group` assignment |
| Port `9092` or `3000` is already allocated | Another Kafka or another copy of this API is running. Stop it, or change `PORT` in `.env` |
| `npm` is not recognized | Node.js is not installed, or a new terminal was opened before the installer refreshed `PATH` |

Logs are one JSON object per line, with `timestamp`, `level`, `service`, `message`, and `meta`. Set `LOG_LEVEL=debug` in the terminal when you need the quieter client details. KafkaJS itself is kept at warning level so heartbeats do not bury the application logs.

## Tests

Unit tests do not need a running broker. Kafka publishes are replaced with test doubles.

```powershell
npm test
```

The suite covers:

- Required fields, amount, currency, and item quantity validation
- The `order.created` event shape
- The producer record key, `acks: -1`, and rejection of a missing key
- `POST /orders` success, validation errors, malformed JSON, and a publish failure
- `GET /health` when the broker probe is up and when it is down
- Bounded retries, dead-letter publication, and the decision not to commit when that publication fails
- In-memory duplicate suppression in the notification processor
- Analytics totals by currency

`npm test` does not prove that Docker, the broker, or a live consumer works. Those checks are manual and are described in the final section of a local run's notes if you are following the repository history. After pulling the project, run the Docker steps above and the Postman collection. Treat a green unit suite plus a real `202`, two consumer logs, and a dead-letter record as the integration check.

## Architectural limitations

- One broker and replication factor `1`. A disk or container loss can lose events that have not been copied anywhere else. The volume only helps across a normal container restart.
- No authentication, TLS, or network policy. The listener is plaintext on localhost.
- The API does not store orders. You cannot ask it for an order later.
- Idempotency and analytics totals are in memory.
- Retry attempts are not stored, so a crash restarts the attempt count.
- There is no schema registry. A bad event is detected with hand-written checks.
- Consumers commit one record at a time, which is clear and slower than batched commits.
- The dead-letter topic is not automatically replayed back onto `orders`.
- Money is a JavaScript number. Real systems should use integer minor units.
- The project does not implement the transactional outbox pattern, so a future database write and the Kafka publish would not be atomic.

## Production improvements

If this design were taken toward a real system, the next steps would be:

- Three or more brokers, replication factor `3`, and `min.insync.replicas` of `2`.
- TLS and SASL, plus separate client credentials for the API and each consumer.
- A schema registry and a versioned `order.created` contract.
- An order database written through an outbox, so a saved order and its event cannot diverge.
- Persistent idempotency keys with a unique constraint.
- A monitored dead-letter queue, with a deliberate replay tool and an alert on its depth.
- Consumer lag alerts, broker disk alerts, and trace ids carried from the HTTP request into the event.
- Kubernetes or another scheduler, with a consumer count that stays at or below the partition count unless extra members are only there for failover.
- Load and chaos tests that kill a consumer during processing and assert the duplicate policy.

Those items are deliberately not half-implemented here.

## Learning outcomes

After running the lab you should be able to explain:

- Why the API returns `202` instead of waiting for email and analytics.
- What a topic, a partition, an offset, and a message key each are.
- Why the same `customerId` stays on one partition, and why that does not order the whole topic.
- Why two consumers in one group split partitions, while two groups both receive every event.
- Why a fourth consumer in a three-partition group sits idle.
- What a committed offset means, why a crash before the commit causes a duplicate, and how to replay without deleting a live group.
- Why an in-memory `eventId` set disappears on restart, and what a database unique key changes.
- Why a bounded retry plus a dead-letter topic is different from an infinite loop, and why that still is not exactly-once.

## License

MIT.
