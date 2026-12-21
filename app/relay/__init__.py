# Purpose: Group the outbox process that hands committed database events to Kafka.
# Notes: Delivery may repeat; consumers rely on database state and idempotency to avoid reexecution.
