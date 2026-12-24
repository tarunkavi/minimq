# Features

What minimq needs to be a basic working queue. ✅ means shipped, ⬜ means not built yet.

| | # | Feature | Why it's needed |
|---|---|---|---|
| ✅ | 1 | `CONNECT` / `CONNECTED` handshake | Standard STOMP clients wait for this reply before they do anything else. |
| ⬜ | 2 | ACK and redelivery | A message is lost if the consumer disconnects or crashes before finishing it. |
| ✅ | 3 | `RECEIPT` and `ERROR` replies | Without them, a producer can't tell whether its message was accepted, and mistakes only show up in the server log. |
| ✅ | 4 | A queue size limit | With no consumers, `messages` would grow until the server runs out of memory. When full, the queue rejects the message with an `ERROR`. |
| ⬜ | 5 | Saving to disk | Without it, a restart loses every waiting message. |

## Saving to disk

This comes after the first four. An in-memory queue is still a valid basic queue, so it can wait. It's also the biggest piece:

- ⬜ Write messages to a log file
- ⬜ Reload the log on startup
- ⬜ Clean up acknowledged messages
