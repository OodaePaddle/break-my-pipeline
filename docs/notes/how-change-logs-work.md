# How change logs work

## The problem
The ingester saves an edit to Postgres, and Kafka needs to hear about it. If the code
writes to both ("dual write"), a crash between the two leaves them disagreeing.
The fix is to write once, to Postgres, and derive Kafka's copy from that write.

## Postgres's write-ahead log (WAL)
Before changing its data files, Postgres appends a record of the change to the WAL
and flushes it at commit. After a crash it replays the WAL. Each position in it has
a number, the LSN (log sequence number).

## Logical decoding
The raw WAL describes changes to disk pages. With `wal_level=logical`, Postgres can
translate it into row changes ("this row was inserted into `outbox`"). The built-in
`pgoutput` plugin does that translation. Only committed transactions are delivered,
in commit order.

## Replication slots
A slot is Postgres's bookmark for one reader. Postgres keeps all WAL the reader has
not confirmed. So if Debezium stops, nothing is lost, **but the WAL keeps growing**
and can fill the disk. Watch this in any real deployment.

## Debezium
It reads through a slot and publishes each row change to Kafka, saving its position
as it goes. If it crashes between publishing and saving, it publishes again after
restart. That is **at-least-once** delivery: nothing lost, duplicates possible.

## The outbox pattern
The app inserts an "event" row into an `outbox` table in the same transaction as the
real data. Both happen or neither does. Debezium watches the outbox, so the message
format is chosen by you, not tied to your table layout.

## Kafka is a change log too
A topic is split into partitions, each an append-only log. Every message has an offset.
Order is guaranteed only within a partition, so messages that share a key go to the
same one. A consumer group records how far it has read (the committed offset).

- Commit **before** processing: a crash loses messages.
- Commit **after** processing: a crash repeats messages.

We commit after, and make repeats harmless.

## Effectively once
Delivery is at-least-once, but writing the same document with the same id twice leaves
one document. The result looks as if each event happened once. Versions do the same
job for order: OpenSearch rejects a write older than what it already has.

## Questions to be able to answer
1. Why not write to Postgres and Kafka from the same function?
2. What happens to Postgres if Debezium is down for a day?
3. Why key messages by page?
4. Why is "exactly once delivery" the wrong claim here?
