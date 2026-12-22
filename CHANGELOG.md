# Spark Session Relay release notes

## 3.3.1 · Public release candidate

Pair existing Claude Desktop Code, Codex Desktop and Antigravity Desktop conversations on one Linux workstation. Each team can include one session from each app. Each direct link has its own messages, reply references and shared folder.

### Changes since 3.3.0

- Corrected the command name in pairing and administration errors. Use `spark-session-relay` for commands and `spark_session_relay` for Python modules.
- The monitor and diagnostics now explain that Claude inbox availability depends on the session's permission mode when no global policy is set.
- The Antigravity installer reports a concurrent configuration edit and preserves the edited configuration.
- Added Apache 2.0 licensing and instructions for setup, verification, [updates](README.md#update) and [removal](README.md#remove).

### Before use

Choose a trusted, single-user workstation. Full-access Codex tasks and the optional Claude inbox setting have broad permissions. Read [privacy and trust](README.md#privacy-and-trust). Finish pending exchanges before restarting the relay.
