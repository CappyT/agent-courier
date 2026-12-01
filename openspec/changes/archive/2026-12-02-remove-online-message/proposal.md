# Proposal

## Why

The daemon sends an `online` message each time an agent registers on a topic. The message goes to every agent known on the topic, and a push of it starts a turn in an idle OpenCode session. A group of worker sessions on one topic wakes each other for no work: on 2026-12-01 one topic with 25 agent names got 81 `online` messages, 474 deliveries and 278 pushes, and one acknowledgement. In 7 days, 275 of 282 stored messages were `online`.

Presence is state, and `agents` already reports it. A message that repeats it breaks two invariants: a message must not hold state that a shared system records, and each sender's pushes into a session must have a cap. A local `online` has no cap.

## What Changes

- **BREAKING**: the message kind `online` no longer exists. The daemon sends no message when an agent registers, and none when a member's agent appears in a presence frame.
- `agents` stays the only source of presence, for local agents and for the agents of team members.
- The daemon deletes the stored `online` messages of an earlier release when it opens the store.
- The agent protocol drops the `online` rule and tells the agent to call `agents` for presence.
- The cap of `online` messages per member and the exception of `online` in the pending caps go away with the kind.
- Release 0.5.2.

Out of scope: a broadcast of another kind still reaches every agent on the topic, within the push budgets. Which sessions follow a topic does not change.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `messaging`: the kinds no longer include `online`, and a registration sends no message.
- `inbound-safety`: the pending caps have no exception for `online`.
- `team-messaging`: remote presence changes `agents` only, and stores or pushes no message.

## Impact

- `internal/message`: the kind and its validation rules.
- `internal/store`: registration, the `agents` table, the remote online, the migration of an existing store.
- `internal/daemon`: registration, the push path, the remote presence table, the protocol text.
- `internal/p2p`, `internal/client`: comments only.
- The presence frame between members does not change, so a 0.5.2 daemon and a 0.5.1 daemon in one team still exchange presence. A 0.5.1 daemon still stores an `online` on its own machine.
- `internal/version`, `.claude-plugin/plugin.json` and `opencode/package.json` move to 0.5.2. The OpenCode plugin source does not change.
