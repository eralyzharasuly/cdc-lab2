# Notes

Team: Eraly Zharasuly

**How to run my image:**
`IMAGE=ghcr.io/eralyzharasuly/cdc-lab2:<commit SHA> docker compose up`, then
`curl -X POST localhost:8001/say -d '{"text":"hi"}'` and `curl localhost:8002/log`.

**One design decision and why:**
Every peer has one FIFO queue with one sender thread, and every item has a sequence number.
An item is retried until the peer confirms it, and the receiver ignores repeated numbers.
So chat, store and money arrive exactly once and in order. Chandy-Lamport needs FIFO channels.

**One bug I had, how I found it, and a link to the commit that fixed it:**
The first CI run failed: `test` passed, but `publish` ended with `denied` from ghcr.io.
I found it in the Actions log. Re-running the failed job fixed it, so there is no fix commit.
