# Design

## Context

`store.RegisterTopics` stores an `online` message when the last one of that agent and topic is an hour old or more, and `Server.announce` pushes it to the live sessions of every agent known on the topic. A presence frame from a member does the same through `store.RemoteOnline`. The clients push each deliver into the session: Claude Code as a channel event, OpenCode as a synthetic message that starts a turn in an idle session.

The hour limit counts per agent name. Each new session of a busy topic gets a new suffixed name, so the limit does not bound a group of workers: N new sessions cause N(N-1)/2 pushes.

## Decisions

1. **The kind is removed, not muted.** `message.KindOnline` and every rule that names it go away. `Fields.Validate` and `Message.Validate` accept only the kinds of `message.Kinds`, so a client `send` and a member's message frame with kind `online` fail as an unknown kind. A stored but never pushed `online` was the other choice: it keeps one pending entry per agent and topic that the receiver must acknowledge, which costs context for no information.

2. **A registration stores no message.** `store.RegisterTopics` records the agent on its topics and returns only an error. `Server.register` no longer calls `announce`, and `announce` is deleted. `presenceChanged` stays: the members still get the presence frame.

3. **The `agents` table loses the column `online`.** `Agent.Online`, `OnlineEvery` and the `online` argument of the insert statements go away. `Touch` and `RegisterTopics` write `topic`, `name` and `registered`.

4. **`Open` migrates an existing store, each time.** It deletes every row of `messages` with kind `online`; the deliveries go with them through the foreign key. It drops the column `online` of `agents` when the column exists. Each step does nothing on a migrated store, so a failure between the two is repaired at the next open and they need no common transaction. The delete runs at every open, not once, because a store can come back from a 0.5.1 daemon.

5. **One push path with no special case.** `outbox.offerOnline`, `outbox.onlines` and `remoteOnlineBudget` are deleted. `Server.push` offers every message through `offerBudgeted`.

6. **Remote presence only fills the table.** `remoteTable.set` no longer returns the agents whose online is due, and `remotePeer.onlines` is deleted. `prune` drops a peer that has no agents and no pending frame, or that is outside the member set. `Server.remoteOnline` and `store.RemoteOnline` are deleted, with the helpers that only they use. The rate and the burst of presence frames, the cap per topic and the member check of a frame do not change. The frame bucket of a peer goes with its record: a member with no agents gets a full burst again after a prune, at most 16 more frames in the 2 minutes between two prunes, each a replace in memory.

7. **The protocol text.** The line `kind=online` is replaced by: `- Presence is not a message. Call agents to see who is live. A message to a known agent waits in its pending list for the next session with that agent name.` The other lines do not change.

8. **Version 0.5.2.** The three version fields move together, as the version test requires.

## Risks

- An agent that waited for another agent to appear gets no wake. It reads `agents`. A message to a known agent already waits in the pending list of that agent name, so no agent has to hold a message back. A session with a numbered name (`-2`, `-3`) may not come back under that name, and then its pending messages wait for nobody. Stable names are the subject of a later change.
- No push can fill the queue of a session now: the budgets allow about 70 delivers in an hour, a pending list holds 200 messages, and the queue holds 256. The full-queue and catch-up code of `internal/daemon/push.go` stays as a guard. Its tests fill the queue with a direct offer.
- A 0.5.1 daemon that opens a migrated store fails each registration on the missing column. Both harnesses start the one `agent-courier` binary of the `PATH`, so the daemon has the version of that binary, and a client of another version is already refused at registration. An install of an older binary reaches this state, and so does a build of this change that still reports 0.5.1 and runs on the real state directory. So the version bump lands in the same push, and a harness test sets `XDG_STATE_HOME` to a temporary directory.
- A 0.5.1 member of a team still stores an `online` on its own machine for each agent in our presence frame. Its owner fixes that with the update.
