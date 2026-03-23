# keyrouter

`keyrouter` is a **PoC/MVP** Go module for routing Kafka messages by logical key.

Goal: treat a key (for example, `user_id`, `chat_id`, `account_id`) like a "sub-topic" so messages for the same key are processed sequentially, while different keys can be processed in parallel.

## Status

This repository is currently an experimental MVP:

- API and behavior may change
- In-memory partition store only (`manager.NewInMemoryPartitionStore`)

## How it works (current MVP)

1. Create Kafka topics up front.
2. Start `PartitionManagerFranz` so it loads topic metadata.
3. Register known keys with `RegisterKey(topic, key)`.
4. Producer resolves `key -> partition` and writes directly to that partition.
5. Consumer subscribes to the partition for a specific key via `NewTopicKeyConsumer`.

## Example
For example usage, look at `tests/e2e/base_test.go`

## Tests

E2E test with Kafka testcontainer (requires Docker):

```bash
go test ./tests/e2e -run TestSingleClients -v
```
