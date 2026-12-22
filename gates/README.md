# Optional live integration checks

These are developer tools. The normal test suite does not require either check.
Use disposable sessions in a folder with no private files. Review each command before running it.
A live test can start a paid agent turn. G1 exercises the older Codex IPC connection.
If your installation only supports the native queue, a failed G1 does not diagnose queue delivery.
G2 involves a Claude inbox setting that applies to other local applications too.
Read the [privacy notes](../README.md#privacy-and-trust) before changing it.

Keep files under `gates/results/` private. They can include session IDs, titles and machine paths.
Run commands from a terminal in the project root.

## Before you start: the Codex scratch task

1. Open the ChatGPT app and go to Codex. Start a **new task** in a harmless folder, e.g. make one with `mkdir -p ~/relay-scratch`.
2. Set its permissions to **Full access** (the permissions menu next to the message box).
3. Send it a first message such as: `relay scratch: a test task for Spark Session Relay. Just reply OK.`
4. Rename the task to exactly **relay scratch** (right-click the task in the sidebar → Rename).

## G1: Codex (run in this order)

| # | Command | What it does | Time |
|---|---|---|---|
| 1 | `python3 gates/g1_codex_probe.py versions` | Read-only. Shows the installed ChatGPT version, and the exact error Codex gives when a request uses the wrong protocol version. | seconds |
| 2 | `python3 gates/g1_codex_probe.py probe` | Read-only. Shows the task's id, title, idle/busy state and its log file (the "rollout" file). Copy the id: if the task is ever not on screen, add `--thread <id>` to the next commands. | seconds |
| 3 | `python3 gates/g1_codex_probe.py start-turn --i-opened-a-scratch-task` | Sends **one** tiny message: "Spark Session Relay gate G1: reply with the single word OK. (gate run …)". **Watch the Codex window:** it should appear as a new turn, and Codex should answer OK with the task's own model and settings. Write down what you see. | up to 3 min |
| 4 | `python3 gates/g1_codex_probe.py busy-turn --i-opened-a-scratch-task --make-busy` | Starts a turn that runs `sleep 45`. While that turn runs, it tries to start a second turn, and records how Codex refuses. Wait until the 45-second turn has finished before step 5. | about 1 min |
| 5 | `python3 gates/g1_codex_probe.py follow --minutes 10` | Keeps a *follower* (a live subscription to the task's updates) open for 10 minutes and prints one line per minute. **During those minutes:** at about minute 1, type `say hi` into the scratch task. At about minute 3, click a **different** task in Codex, so the scratch task is off screen until the end. | 10 min |

**What the results mean** (each run ends with a `VERDICT:` line):
| Step | Verdict | Meaning and what happens next |
|---|---|---|
| 1 | "A wrong version looks exactly like task not held" | Expected. The relay's version check (it re-reads the ChatGPT version) catches Codex updates. Nothing to change. |
| 1 | "A wrong version gives its own error …" | Fine. This distinguishes a version mismatch from a closed task. |
| 3 | `PASS: … replies at turn START` | Best case. |
| 3 | `PASS (late reply)` or `FALLBACK` | Codex answers only when the turn is finished, or not at all. That still works: when Codex has not answered within 30 s, the relay reports the message as "uncertain" (it may have arrived), and the sender asks its partner instead of sending it again. |
| 3 | `CHECK: … not in the rollout file` | Check the Codex window. If the turn is missing, stop and record the discrepancy. |
| 3 | `FAIL: start-turn was rejected` | Stop this check. Verify the app version and IPC support. |
| 3 | `FAIL: no reply …` | Check the scratch task before retrying. Avoid sending duplicate turns. |
| 4 | `PASS: the busy error … is classified as busy` | Expected. |
| 4 | `ACTION: …` | Record the redacted error type for compatibility checks. |
| 4 | `ACCEPTED WHILE BUSY` | Codex took a second message while it was busy. Check how the app handles concurrent requests before relying on the result. |
| 5 | `HELD at the end` (while off screen) | The follower keeps the task reachable even off screen. |
| 5 | `NOT HELD at the end` | Codex lets go of tasks you are not looking at. The relay then shows them as "the user must open it". |

## G2: Claude (part 1, a throwaway engine)

**This change can let any local program running under your account start Claude turns. Skip this check if you do not want that behavior.**

**Before:** `~/.claude/settings.json` must **not** contain `crossSessionInbound` yet. The script checks this and stops if the line is already there.

```bash
python3 gates/g2_claude_accept_probe.py
```
1. The script starts a throwaway Claude engine. It is a hidden background Claude that uses the small haiku model, has no tools and runs in a temporary folder; nothing appears on screen. The script sends it one test message. Expect `frame 1 (before): held`: Claude parks a message from outside until it is approved. Each of these lines also says what the relay itself would report for that message; normally the two agree.
2. The script then asks: **Now add "crossSessionInbound": "accept" to ~/.claude/settings.json, save, and press Enter**.
   - Open `~/.claude/settings.json` in a text editor.
   - Only if you accept the risk, merge `"crossSessionInbound": "accept"` into the top-level JSON object. Keep the rest of the file intact.
   - Save, go back to the terminal and press Enter. If the file is not quite right (a missing comma, say), the script says so and asks again. The parked message waits up to 15 minutes.
3. Over about a minute, the script:
   - checks whether the parked message now comes through;
   - sends a second message to the **same** engine, to see whether Claude picked up the change without a restart (a *hot reload*);
   - if not, sends a third message to a **fresh** engine.
   It then shuts the engine down and removes its files.

| Verdict | Meaning and what happens next |
|---|---|
| `PASS: … WITHOUT restarting the engine (hot reload)` | Best case. Sessions that are already open start accepting relay messages. |
| `PASS (no hot reload)` | It works, but only for sessions opened after the edit. Close and reopen each open Claude session once. Until then, a relay message to an older session is held, and the sender is told to ask you. |
| `FAIL: accept from user settings is not honoured` | Stop this check and review the effective policy. Do not override managed settings. |
| `INCONCLUSIVE` | Check for a policy or setting that already permits delivery. Leave managed settings intact. |

## G2: Claude (part 2, a real Desktop session)

1. In Claude Desktop, start a **new** Code session in the folder `~/relay-scratch` (the same harmless folder as the Codex task). Rename it exactly **relay scratch**. A new session matters, because sessions opened before your edit may not have the setting yet. Leave it idle; don't type in it.
2. Find its id with this command:
   ```bash
   python3 gates/g2_claude_accept_probe.py desktop --host-session list
   ```
   It prints `ERROR: no open Claude Desktop session with that id. Open now:` followed by every open session's id and title. That error is expected (it also saves a record with that error; ignore it). Copy the id of "relay scratch" from that line.
3. Send the one test message:
   ```bash
   python3 gates/g2_claude_accept_probe.py desktop --host-session local_…
   ```
   The message appears in the Claude window as coming from "another Claude session", and Claude should answer **G2 OK**. The script saves the exact text Claude was shown to `gates/results/g2-desktop-…-model-visible.txt`.

| Verdict | Meaning and what happens next |
|---|---|
| `PASS: delivered …` | Expected. |
| `HELD` | Try a fresh session after the edit. If the message is held again, stop the check. |
| `NOT DELIVERED` | Stop this check. Record the failure without sharing the raw output. |
| ends with `WARNING: the relay's rule … would have reported …` | The relay would have told the sender something other than what really happened. Record the discrepancy before relying on that app version. |

## After testing

End the disposable conversations. If you enabled inbound messages for the test only, restore
your previous settings. Share a short redacted summary of failures rather than the raw results.
