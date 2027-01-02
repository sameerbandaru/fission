# F35 · Two minutes with FISSION

[**Download the 2:07 MP4**](F35-demo.mp4) · [Evidence and code](../JUDGE.md) · [Interactive replay](https://sameerbandaru.github.io/fission/)

The draft is designed to work muted. It visualizes **recorded** Virtax experiments, shows the actual offline explorer, and includes a time-compressed excerpt from a new **local** PostgreSQL run. It is not footage of a new cloud run. The following narration is optional; the video has no audio track.

| Time | Screen | Suggested voice-over |
|---|---|---|
| 0:00–0:09 | [Redis reply](../raftiverse/evidence-showdown-live.json#L158-L179) | Redis said OK. After failover, a different value won. Could the client have seen that coming? |
| 0:09–0:20 | [Three-VM fork](../raftiverse/mesh/vxlan.mjs#L181-L291) | FISSION freezes traffic between the guests, captures all three machines with Virtax, and restores them on a new private network. VXLAN keeps the addresses the applications know. |
| 0:20–0:35 | [Three branches](../raftiverse/live_showdown.mjs#L199-L240) | From one checkpoint, the first primary accepts a write it loses on rejoin. In the next fork, WAIT on the same connection reports zero replica acknowledgements. In the third, a lag guard refuses the write. |
| 0:35–0:45 | [Before and after](../raftiverse/evidence-redis-vxlan-live.json#L13-L74) | In a separate run, compare the process ID and all three connection pairs. The existing subscriber sees the child event. The original does not. |
| 0:45–0:54 | [Restore trials](../raftiverse/README.md) | Each dot is a three-machine restore. Twenty trials per engine. All three medians were under 610 milliseconds on this host. |
| 0:54–1:09 | [Power-cut explorer](../raftiverse/evidence-powercut-matrix-live.json) | These controls replay recorded runs. With one node down, all three take writes. With two down, etcd and NATS lose quorum. Redis can still promote the last replica. With all three down, nothing answers. |
| 1:09–1:21 | [The held SQL frame](11-framed-contention.md) | What if the application is waiting for a reply? A holds a row lock. B is blocked. We stop the last six bytes of A’s read at the relay, before delivery. |
| 1:21–1:33 | [F92](evidence/F92-live-virtax-framed.json) | In this one twelve-VM run, each copy delivers the reply once. Three decisions give six hundred, seven hundred and nine hundred. The source still shows a thousand, with B waiting. |
| 1:33–1:48 | [Local PostgreSQL](../framed_witness.py) | Here’s the same protocol on a real local database, without VMs. We try to release the frame twice. The second attempt fails. A sees nine hundred, the observer sees a thousand, and B still waits. |
| 1:48–1:59 | [F92](../scripts/verify_f92.test.mjs) and [Raftiverse](../raftiverse/test_verify_all.py) negative controls | Remove a socket, change a receipt or contradict the replica count. A green summary should not be enough. The verifiers reject all five changes. |
| 1:59–2:07 | `npm run judge` | You can check the same records from a fresh checkout. No cloud account or dependency install required. |

## Rehearse without spending credits

Run `npm run judge` from the repository root with Node 22+, npm and Python 3.11+ as `python`. Expect **238/238** and **88/88** on this revision, plus the negative tests and explorer comparison. For the browser section open `raftiverse/explorer-live.html` locally and select **1 node**, **2 nodes (quorum loss)** and **All 3 down**.

For the SQL segment activate a virtual environment, install `python -m pip install -r requirements.txt`, and put PostgreSQL 15+ `initdb` and `pg_ctl` on `PATH`. Run as a regular user:

```sh
python framed_witness.py
python -m unittest test_framed_witness -v
```

Look for `duplicateRejected: true`, `waiterStillBlocked: true`, `readResult: 900` and `observerAfter: 1000`. Local sequence numbers can differ from F92. `npm ci` then `npm run test:framed` also exercises three clean coordinator runs, capture failure and quarantine using real SQL with simulated VM resources.

## Owner hand-in

- If adding new live footage, reserve the necessary time within **180 seconds**. Only use a separately authorized disposable cluster after confirming tariff, remaining budget, stop time and inventory. The [F92 runbook](11-framed-contention.md#f92--live-verification-runbook-and-result) describes the gates. A safe rehearsal after `npm ci` is `node scripts/live_framed_f92.mjs --dry-run --run-id framed-live --report F92-recording.json`. Never overwrite the retained run. Keep secrets, credentials and unrelated windows off screen.
- Review the final revision, video and any narration. Check cleanup, unresolved IDs, host release and final charges separately. A zero guest count does not stop host billing.
- Publish only after review. Check both public URLs signed out, including **video playback**. Replace the README’s relative MP4 link with the hosted watch link if available. A local draft is not a published submission.
- Confirm team details and submit at [virtax.dev/hackathon/submit](https://virtax.dev/hackathon/submit) before **2 Jan 2027, 23:59 CET** (3 Jan, 04:29 IST). Save the timestamp, URLs, revision and receipt. The [rules](https://virtax.dev/hackathon/) say the last hand-in counts.
