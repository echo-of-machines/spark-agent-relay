# Spark Agent Relay release notes

## 3.5.1 · Works with Antigravity 2.43 again

- Antigravity 2.43 renamed its main program from `antigravity` to `antigravity-app`. The relay did not recognize the new name, so every command from an Antigravity conversation was refused as an “unknown Antigravity session”. It now accepts both names. Confirmed on the Snap package only.

## 3.5.0 · Clearer Claude inbox guidance, and waking idle Codex tasks

### Claude inbox

The rule for which Claude sessions can be linked is unchanged, and the relay never changes Claude settings. It now explains the obstacle and leaves the choice to you.

- When the relay expects a Claude session to hold or refuse messages, the refusal names the reason and your options, including the risk of the `crossSessionInbound` setting.
- A Claude session that would hold replies can no longer start a new link. Existing links are unaffected.
- `suggest` and `find` list Claude sessions that cannot receive messages separately, with the reason. They are not offered as choices.
- A held message is described as awaiting approval in the receiving Claude session, without guessing why.

### Codex queue

- When a relay message stays first in an idle task’s queue, the relay can ask a compatible, running Codex desktop app to wake that task once. The request contains only the task ID. It never resubmits the message.
- If the message is still queued after ten minutes, the monitor names the waiting reference and suggests opening the task. This also covers a reply overtaken by a new request.

## 3.4.0 · Renamed to Spark Agent Relay

The project was called Spark Session Relay up to 3.3.1. Behavior is unchanged.

- The command is now `spark-agent-relay`, the skill is `spark-agent-relay` and the Python module is `spark_agent_relay`. Environment variables start with `SPARK_AGENT_RELAY_`.
- Messages now begin with “From Spark Agent Relay [”. Update the rule in each app’s persistent instructions.
- The service, launcher, Antigravity helper, state folder and shared folder use the new name. Links and history from the earlier name are not carried over. See [moving from Spark Session Relay](README.md#moving-from-spark-session-relay).

## 3.3.1 · Public release candidate (as Spark Session Relay)

Pair existing Claude Desktop Code, Codex Desktop and Antigravity Desktop conversations on one Linux workstation. Each team can include one session from each app. Each direct link has its own messages, reply references and shared folder.

### Changes since 3.3.0

- Corrected the command name in pairing and administration errors. Use `spark-session-relay` for commands and `spark_session_relay` for Python modules.
- The monitor and diagnostics now explain that Claude inbox availability depends on the session's permission mode when no global policy is set.
- The Antigravity installer reports a concurrent configuration edit and preserves the edited configuration.
- Added Apache 2.0 licensing and instructions for setup, verification, [updates](README.md#update) and [removal](README.md#remove).

### Before use

Choose a trusted, single-user workstation. Full-access Codex tasks and the optional Claude inbox setting have broad permissions. Read [privacy and trust](README.md#privacy-and-trust). Finish pending exchanges before restarting the relay.
