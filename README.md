# Kafka Reservations Lab

A small reservation system in Spring Boot 4 + Spring for Apache Kafka, built to learn Kafka by poking at it.
It comes with a live **flow view** (http://localhost:8080) that draws every record on its partition and shows
which consumer group has processed it, plus endpoints to pause consumers, slow them down, break them and
replay topics.

```
 POST /api/reservations
        │  (producer, key = resourceId)
        ▼
 ┌──────────────────────────────┐        ┌────────────────────────┐
 │ reservation.requested  P0 P1 P2 ├──────►│ availability-service   │ decides: capacity per room per day
 └──────────────┬───────────────┘        └───────────┬────────────┘
                │ fails 3× / not JSON                 │ (producer, key = reservationId)
                ▼                                     ▼
 ┌──────────────────────────────┐        ┌──────────────────────────────┐
 │ reservation.requested.DLT    │        │ reservation.status  P0 P1 P2  │
 └──────────────┬───────────────┘        └───────┬──────────────┬──────┘
                ▼                                ▼              ▼
          dlt-inspector               reservation-service   notification-service
                                      (updates status)      (sends "emails")
```

One app plays all four services, but each has its **own consumer group**, so Kafka treats them exactly like
separate applications. State is in memory on purpose (the lab is about Kafka, not JPA).

## Run it

Needs Java 21+, Maven and Docker.

```bash
docker compose up -d          # Kafka 4.1 (KRaft, single node) on :9092, Kafka UI on :8090
mvn spring-boot:run           # app + flow view on :8080
```

- Flow view: http://localhost:8080
- Kafka UI (browse topics, messages, headers, groups): http://localhost:8090
- Requests for IntelliJ's HTTP client: [requests.http](requests.http)
- Tests use an embedded broker, no Docker needed: `mvn test`

Stop everything with `docker compose down` (add `-v` to wipe the topics).

## Where each concept lives in the code

| Concept | File |
|---|---|
| Topics, partitions, replication factor | [KafkaTopicsConfig.java](src/main/java/lab/reservations/kafka/KafkaTopicsConfig.java) |
| Producer, message key, JSON serialization | [ReservationService.java](src/main/java/lab/reservations/reservation/ReservationService.java), [application.yml](src/main/resources/application.yml) |
| Consumer, consumer group, concurrency | [AvailabilityService.java](src/main/java/lab/reservations/availability/AvailabilityService.java) |
| Two groups on one topic (pub/sub) | [NotificationListener.java](src/main/java/lab/reservations/notification/NotificationListener.java) + `onDecision` in ReservationService |
| Retries, dead-letter topic, poison pills | [KafkaErrorHandlingConfig.java](src/main/java/lab/reservations/kafka/KafkaErrorHandlingConfig.java), `ErrorHandlingDeserializer` in application.yml |
| Reading a DLT and its headers | [DeadLetterInspector.java](src/main/java/lab/reservations/playground/DeadLetterInspector.java) |
| Offsets, lag, partition owners (AdminClient) | [KafkaInspector.java](src/main/java/lab/reservations/playground/KafkaInspector.java) |
| Pause / resume / stop / rewind consumers | [PlaygroundController.java](src/main/java/lab/reservations/playground/PlaygroundController.java) |
| Hooks for observing producers and consumers | [FlowProducerListener.java](src/main/java/lab/reservations/flow/FlowProducerListener.java), [FlowRecordInterceptor.java](src/main/java/lab/reservations/flow/FlowRecordInterceptor.java) |
| End-to-end test with an embedded broker | [ReservationFlowTest.java](src/test/java/lab/reservations/ReservationFlowTest.java) |

## Labs

Do them in order; each takes 5–15 minutes. Keep the flow view and the app log side by side.

### 1. One message, end to end
**Do:** book a room in the flow view (or `POST /api/reservations`).
**Watch:** the response is `202 Accepted` with status `PENDING`. A square drops into one partition of
`reservation.requested` (PRODUCED), gets a green dot when availability-service processes it, a decision appears
in `reservation.status`, and it gets two dots there, one per group. Then the reservation turns CONFIRMED.
**Learn:** topic, partition, offset, key, consumer group, and why the API is asynchronous.
**Then:** find the same record in Kafka UI → Topics → `reservation.requested` → Messages. Look at the
`__TypeId__` header the JSON serializer added.

### 2. Keys decide partitions, partitions decide order
**Do:** click *Same room 3× at once* (room-b holds 1 per day).
**Watch:** all three land in the **same partition**, because they share the key `room-b`. One is confirmed and two
are rejected, in send order.
**Learn:** Kafka guarantees order only within a partition. Choosing the key is choosing the scope of ordering.
**Break it:** in `ReservationService.request` change the key to `reservation.id()`. Now requests for one room
spread across partitions and threads. Run the scenario a few times with a 200 ms delay (lab 4): sometimes the
room gets overbooked, because the check and the booking happen on different threads at the same time.

### 3. Consumer groups and parallelism
**Do:** click *Burst of 30*. In the availability-service card, each partition has an owner: one consumer thread
each (`concurrency: 3`).
**Change:** set `app.availability.concurrency` to `1`, restart: one consumer owns all three partitions. Set it to
`4`: the group has 4 members but only 3 partitions, so one member is idle.
**Learn:** partitions are the upper limit of parallelism within a group.
**Notice the skew:** there are only 3 keys (room-a, room-b, desk-7), and with 3 partitions two of them can hash
to the same partition, leaving another one empty and its consumer idle. More partitions don't help if you
don't have enough distinct keys. Add more rooms in application.yml and watch the load spread.
**Bonus, a real rebalance:** start a second instance with `SERVER_PORT=8081 mvn spring-boot:run`. Watch the
owners change in the flow view as Kafka splits the partitions between the two apps. Stop it and they move back.

### 4. Lag and back-pressure
**Do:** set the processing delay to 500 ms, then *Burst of 30*.
**Watch:** lag grows in availability-service and drains at 2 records/s per partition. Requests pile up in Kafka
instead of overloading the service.
**Then:** set the delay to 0, click *Pause* on notification-service, send a burst. Only that group's lag grows;
reservation-service is unaffected. *Resume* and it catches up from its committed offset.
**Learn:** each group has its own offsets. A slow consumer doesn't slow the producer or other groups.

### 5. Retries and the dead-letter topic
**Do:** *Flaky guest*, then *Failing guest*.
**Watch:** the flaky record gets red rings (failed attempts) on the **same offset**, then succeeds on delivery 3.
The failing one fails 3 times and is copied to `reservation.requested.DLT`; the partition moves on. Its
reservation stays PENDING forever (a real system would compensate).
**Then:** open the DLT record in Kafka UI and read the `kafka_dlt-*` headers: original topic, partition, offset,
exception class, message and stack trace.
**Learn:** `DefaultErrorHandler` + `FixedBackOff` = blocking retries (the partition waits). Read about
`@RetryableTopic` for non-blocking retries, where the partition does not wait.

### 6. Poison pill
**Do:** *Poison pill*: a record that is not JSON.
**Watch:** no retries, straight to the DLT. Retrying cannot fix bad bytes, so `DeserializationException` is
non-retryable by default.
**Learn:** why `ErrorHandlingDeserializer` wraps the JSON deserializer in application.yml. It turns a crash in
`poll()` into an error for one record, which the error handler can deal with.

### 7. Replay and idempotency
**Do:** click *Rewind* on availability-service (it leaves the group, its offsets are reset to the beginning,
it rejoins). With *Idempotent* on, every record is re-read and skipped ("skipped duplicate").
**Then:** *Clear its in-memory state* and rewind again: bookings are rebuilt from the log. Kafka was the
source of truth all along.
**Break it:** turn *Idempotent* off and rewind without clearing. Every request is decided again against the
already-filled calendar, and confirmed reservations flip to REJECTED.
**Learn:** Kafka delivers at least once; replays and redeliveries happen. Consumers must be idempotent.

### 8. Restart the app
**Do:** stop the app, start it again.
**Watch:** reservations are gone (in memory), but Kafka still has every record, and the groups continue from their
committed offsets, so nothing is reprocessed. Do lab 7's clear + rewind to rebuild the bookings.
**Learn:** committed offsets live in Kafka (`__consumer_offsets`), not in your app.

## Useful CLI commands

```bash
# Topics and partition leaders
docker exec lab-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic reservation.requested

# Read a topic with key, partition and offset
docker exec -it lab-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic reservation.status --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true

# A group's members, committed offsets and lag
docker exec lab-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group availability-service

# Reset a group's offsets (the group must be stopped)
docker exec lab-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group notification-service --topic reservation.status --reset-offsets --to-earliest --execute
```

## Going further

- **Transactional outbox.** `ReservationService.request` saves and then sends without a shared transaction. If the
  app dies in between, the reservation stays PENDING forever. Add a database table for outgoing events and a relay.
- **Kafka transactions.** Make availability-service's read → decide → write atomic (`transaction-id-prefix`,
  `isolation.level=read_committed`): exactly-once within Kafka.
- **Cancellation.** Add `DELETE /api/reservations/{id}` that publishes `ReservationCancelled` with the same key
  (`resourceId`), so it is ordered with the requests for that room.
- **Schemas.** Replace JSON with Avro or Protobuf and a schema registry; try an incompatible change.
- **Kafka Streams.** Rebuild availability-service as a stream processor with a state store, which survives
  restarts and rebalances, unlike the in-memory map here.
- **RabbitMQ version.** Same domain on RabbitMQ: exchanges, routing keys, queues, acks, DLX. It is a good
  way to feel the difference between a log (Kafka) and a queue (RabbitMQ).
