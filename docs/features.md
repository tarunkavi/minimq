# Features

✅ means shipped, ⬜ means not built yet.

## Core features

What minimq needs to be a basic working queue.

| | # | Feature | Why it's needed |
|---|---|---|---|
| ✅ | 1 | Named queues with many producers and consumers | Any number of clients can `SEND` and `SUBSCRIBE` to the same queue. Each message goes to one consumer at a time. |
| ✅ | 2 | `CONNECT` / `CONNECTED` handshake | Standard STOMP clients wait for this reply before they do anything else. |
| ✅ | 3 | `RECEIPT` and `ERROR` replies | Without them, a producer can't tell whether its message was accepted, and mistakes only show up in the server log. |
| ✅ | 4 | A queue size limit | With no consumers, `messages` would grow until the server runs out of memory. When full, the queue rejects the message with an `ERROR`. |
| ✅ | 5 | ACK and redelivery | If a consumer disconnects or crashes before it sends an ACK, its messages go back to the queue. Used with `ack:client-individual`. |
| ⬜ | 6 | Count unacked messages in the queue limit | Messages waiting for an ACK don't count yet, so a consumer that never sends one can still use up memory. |
| ⬜ | 7 | Prefetch limit | Caps how many unacked messages one consumer can hold, so a slow consumer doesn't collect them all. |
| ⬜ | 8 | `NACK` | Lets a consumer reject a message it can't process. |
| ⬜ | 9 | Saving to disk | Without it, a restart loses every waiting message. |

### Saving to disk

- ✅ Write messages to a log file (WAL), one per queue
- ✅ Reload the log after a restart, when a queue is first used
- ⬜ Clean up acknowledged messages

## Deferred

- ⬜ Redelivery after a timeout, for a consumer that stays connected but never sends an ACK
