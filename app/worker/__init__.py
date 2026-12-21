# Purpose: Group the background consumer that dispatches Kafka jobs to review execution.
# Notes: PostgreSQL owns progress and execution rights; receiving a message alone allows no start.
