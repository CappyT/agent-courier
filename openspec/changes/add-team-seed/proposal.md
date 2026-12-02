# Proposal

## Why

A team lives in the memory of its daemons, and a machine joins only with an invite code that works once, for 24 hours, while the inviter's daemon runs. A reboot ends the membership of a machine: a person must make a new code and send it, and the messages queued for that machine are dropped. A team of laptops loses its members every night.

The agent name of a session depends on the order of arrival. Two sessions in one repository are `<harness>-<repo>` and `<harness>-<repo>-2`. When the OpenCode service restarts, or a user reconnects the MCP server of a Claude Code session, the client process starts again and asks for no name. The sessions then get names in a new order, so a message for one worker reaches the other.

## What Changes

- **BREAKING**: a team has a team id, a random UUID that `team create` prints once. The team id is the membership: `agent-courier team join <id>` joins the team with no inviter, and a machine that restarts joins again with the same command.
- **BREAKING**: invite codes go away: `team invite`, the `/agent-courier:invite` command, the join protocol by code and the member list that members sync. A member is a peer that proved the team id on an authenticated connection.
- The daemon keeps the team id in memory only. It writes nothing of a team to disk. The CLI takes the team id as an argument, from a prompt without echo, or from standard input.
- Members find each other through a rendezvous on the relay, under a public value derived from the team id.
- A machine that joins takes the name and the topics of the team from a member. When no member runs, one machine declares the team again with `team create --id <id>`. A team has one name and one topic set while a member runs.
- A member keeps its label across restarts. The messages queued for a label go to the machine that next proves the team id with that label. A machine can take the label of a member that does not answer, and `team list` shows it. A daemon that exits does not leave its teams: only `team leave` does.
- **BREAKING**: the relay serves the rendezvous beside circuit relay v2. A 0.6.0 daemon needs a 0.6.0 relay.
- A client gives the daemon the id of its harness session as a session key. A session that registers again gets the agent name it had, when no other session took it.
- Release 0.6.0.

Out of scope: a defense against a member, a command that prints the team id of a running team, a change of the name or topics of a running team, a way to remove one member, discovery without a relay, and the upgrade of a machine with live sessions ([issue 50](https://github.com/CappyT/agent-courier/issues/50)).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `team-membership`: the team id replaces the invite code, a proof of the team id replaces the member list, and a restart no longer needs a person.
- `peer-identity`: a label names the same member across restarts.
- `p2p-transport`: the access rule reads the member proof, and members find each other through the rendezvous.
- `relay-node`: the relay serves a rendezvous with caps and holds its entries in memory.
- `team-messaging`: the send queue follows the label of a member, `team list` shows its count, and the sender label comes from the member proof.
- `messaging`: a session that registers again with its session key gets its agent name back.
- `claude-code-integration`: the join command takes a team id, the invite command goes away, and the client gives its session id.
- `opencode-integration`: the client gives its session id.

## Impact

- `internal/team`: the team id and its derived keys, the members by label, the send queue by label; the invites and the merge of member lists go away.
- `internal/p2p`: a member proof protocol in place of the join protocol, a rendezvous service on the relay and its client on the host, a `leave` frame in place of the `members` frame.
- `internal/daemon`, `cmd/agent-courier`: the team methods and the team CLI, the wiring of discovery, and the exit without a leave.
- `internal/store`, `internal/daemon`, `internal/client`, `internal/mcpserver`, `opencode/`: the session key and the table `session_names`.
- `skills/join`, `skills/invite`, `docs/`, `README.md`.
- The relay on the cluster moves to 0.6.0 before the daemons do. A 0.6.0 relay still serves the circuits of 0.5 daemons.
- Every member of a team moves to 0.6.0 together: a 0.5 daemon cannot pass the member proof.
- The store gets one new table. A 0.5.2 daemon does not read it and does not drop it.
