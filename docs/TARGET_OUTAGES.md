# When Huron fails: 5xx responses and timeouts

How a processor treats a Huron that is in trouble, as opposed to one that is throttling (429). The code is in
integration-huron-person (`src/data-target/ApiClientForJWT.ts`, `TargetOutage.ts`, `PersonDataTarget.ts`) and here in
`src/ApiErrorRetryStrategy.ts`.

## What happens to a request

1. **Each request has its own connection** (`ApiClientForJWT`, `keepAlive: false`).
2. **A 5xx or a timeout is retried up to 3 times**, after a random delay of at least 1 second and at most 2, 4 and then
   8 (`THROTTLING_AND_OUTAGES`, the processor's `retries` in the context files). A 429 is retried up to 5 times.
3. **A create (POST) is not retried after a 5xx or a timeout**: Huron may have created the person before failing. It is
   retried only when Huron can't have acted on it (429, or no connection made). This holds for every retry strategy.
4. **After 5 people in a row are lost to an outage, the chunk's remaining people are not attempted**. They count as
   failures ("Not attempted"), so their stored hashes stay as they were and a later run tries them again.

`THROTTLING_ONLY` still exists for a landscape that shouldn't retry a 5xx. `retryStrategyOptions` can set the figures
(`maxOutageRetries`, `minDelayMs`, ...).

## The incident of 2026-12-21

Staging's run `2026-12-21T06:00:24.247Z`, with `THROTTLING_ONLY` and connections reused (Node's default):

- At 08:53 UTC one lookup in task `b47cd481ea35473d98737b6067ba850c` hung for 11 seconds and got a 500. The task's next
  74 people then failed within 0.7 seconds, each on its first request. The other tasks worked normally meanwhile.
- From 11:14 to 12:12 UTC the same happened with 504s (first a wait of about 29 seconds) in 196 bursts: about 22,800 people
  failed. Huron had slowed from 11:00, and the tasks still working had steady throughput throughout.
- Once a task's requests had started failing at once, only one recovered before its chunk ended.

The failures followed the connection, as far as the logs can show:

| After a slow failure | Next request succeeded | Next request failed at once |
|---|---|---|
| 504 (connection kept, no retry) | 45 of 213 | 159 of 213 |
| Client timeout (connection closed, retried after a delay) | 39 of 45 | 1 of 45 |

The second row had both a new connection and a delay, so the logs can't tell which of them helped; the processors now do
both. A short pause alone would keep the connection: Node closes an idle one only after 5 seconds. What in front of
Huron's API behaves this way is not known.

About a third of the requests of a chunk of deactivations were the same lookup of the API user, repeated for every
person. It is now made once per chunk.
