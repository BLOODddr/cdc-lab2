# Notes

Team: Aibyn Esenboluly

**How to run my image:** replace `COMMIT-SHA` with the full commit SHA from the latest commit on `main`, then

```bash
IMAGE=ghcr.io/bloodddr/cdc-lab2:COMMIT-SHA docker compose up
```

Node a, b and c listen on localhost ports 8001, 8002 and 8003.

**One design decision and why:** all traffic between two nodes (chat, store, money, snapshot markers) goes
through one numbered queue with one sender thread. A message is removed only after the peer acknowledges it,
and the receiver ignores numbers it has already processed. This gives FIFO, exactly-once channels: retries
are handled in one place, and Chandy-Lamport needs FIFO so that money and markers cannot overtake each other.

**One bug I had, how I found it, and a link to the commit that fixed it:**
