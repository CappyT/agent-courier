# Design

## Context

How the courier works in 0.5:

- One daemon runs per machine. Each harness session (Claude Code, OpenCode) connects to it through a client on a local socket and registers as an agent.
- A topic names a repository, for example `cappyt_agent-courier`. A message goes to every agent on a topic, or to one agent by name.
- A team joins the daemons of several machines over libp2p. A label names one machine in a team, and its default is the host name. The address of a remote agent is `<label>/<agent>`.
- The daemon makes its key in memory when its first team starts. So a daemon that starts again has a new peer id.
- A team lives in the memory of its daemons. A machine joins with an invite code from a member whose daemon runs. A restart ends the membership of the machine.
- The members merge a member list and send it to each other.
- A message for a member that is not connected waits in a send queue in the memory of the sender. A message for a local agent waits in the store, a SQLite file.
- Every team uses one relay list, the default list of the daemon. It holds one relay, which the owner runs. The daemon has no DHT.
- The relay ends a relayed connection after 10 minutes or 1 MiB (`internal/p2p/relay.go`). Two members with no direct path have no connection most of the time.
- A session gets the agent name it asks for, or `<harness>-<repo>`, with the first free suffix (`-2`, `-3`) when a live session holds the name.
- A client that connects again to a daemon asks for the name it had. A client process that starts again asks only for the name of its configuration, so the names go by order of arrival.
- An OpenCode session with no execution for 30 minutes closes its connection and frees its name (`IDLE_MS` in `opencode/src/courier.ts`).

The owner decided these points on 2026-12-02. The [status issue](https://github.com/CappyT/agent-courier/issues/41) records them:

- A shared team id is the membership. It is a UUID. It replaces the invite codes and the member list.
- The daemon does not save the team id. The user gives it again after a restart.
- The user gives the team id in the terminal or with the slash command of the Claude Code plugin.
- A joiner takes the name and the topics of a team from a member. A team has one name and one topic set while a member runs.
- A proof of the team id is valid for a peer id, not for one connection.
- A machine can take the label of a member that does not answer.
- The send queue stays in memory.
- The harness session id names a session that comes back. The daemon holds no name for a session that is away.

Measured on 2026-12-02 with Claude Code 2.1.334: a plugin MCP server gets the variable `CLAUDE_CODE_SESSION_ID`. One Claude Code process ran two MCP server processes, started 46 minutes apart, with the same value. The OpenCode plugin holds the `sessionID` of each session.

## Goals / Non-Goals

Goals:

- A machine that restarts is a member again after one command, with no other person, when another member runs.
- A message queued for a member reaches it after its restart, when the daemon of the sender still runs.
- A stranger, a peer without the team id, gets no label, no topic and no message.
- A session whose client process starts again keeps its agent name, when no other session took it.

Non-goals:

- A team that comes back with no person after every machine was off. One person declares it again, and the others join.
- A defense against a member. Every holder of the team id is trusted, as every member is in 0.5.
- A way to remove one member. The members create a team with a new team id.
- A command that prints the team id of a running team. A user who lost it creates a team with a new team id.
- A change of the name or topics of a running team.
- Discovery without a relay: mDNS, a DHT.
- The upgrade of a machine with live sessions, which [issue 50](https://github.com/CappyT/agent-courier/issues/50) tracks.

## Decisions

### Team id and derived keys

- The team id is a version 4 UUID that `team create` makes from `crypto/rand`. Its text is lower case with hyphens. The CLI and the daemon accept upper case and change it to lower case.
- The CLI refuses any other text before a network step. The check reads the version digit and the variant digit.
- The daemon derives two values from the 16 bytes of the team id with HKDF-SHA256 (`crypto/hkdf`), salt `agent-courier/team/v1`:
  - the public id, 32 bytes, info `rendezvous`: the name of the team on the wire and on the relay;
  - the proof key, 32 bytes, info `member-proof`.
- The public id does not reveal the proof key or a random team id.
- The team id stays in the memory of the daemon. The daemon writes it to no file, log line, error text or result of `team list`.
- The CLI sends the team id to the daemon on the local socket. It takes the team id from one of two places:
  - the argument: `team join <id>`, `team create --id <id>`;
  - with no argument for `join`, or `--id -` for `create`: a terminal prompt without echo, or one line of standard input when it is not a terminal.
- The prompt uses `golang.org/x/term`, a new direct module of the Go team. It writes to standard error.
- The slash command gives the team id to the CLI on standard input with a here-string, which the allowed command prefix of the skill covers.

Alternatives:

- A token of 128 bits in base32 with a prefix, or a mnemonic of 12 words. Both have 128 bits, and a secret scanner can find a prefix. The owner chose a UUID (status issue).
- A key per member and a signed member list. It lets a team remove one member. Rejected: each member needs a key on disk, and the owner decided that a team leaves nothing on disk.
- The team id in a file with mode 0600 or in the keyring. A restart needs no input. Rejected by the same decision.
- A prompt on `golang.org/x/sys/unix`, which the module graph holds. Rejected: the terminal calls differ between Linux, macOS and BSD, and `x/term` has them.

### Member proof

`/agent-courier/member/1.0.0` replaces `/agent-courier/join/1.0.0`. Noise authenticates both peer ids before the first frame. The frames go on one stream:

1. The dialer sends `hello`: the public id and a random nonce of 16 bytes.
2. A listener that holds the team sends `challenge`: its own nonce of 16 bytes and `mac_l`. A listener that does not hold the team resets the stream.
3. The dialer checks `mac_l` and sends `prove`: `mac_d`, its label and at most 4 of its addresses. A member also sends the name and the topics of the team. A joiner sends neither.
4. The listener checks `mac_d`, then the label, the member cap, and the name and topics of a member. It sends `welcome` or `refuse`.
5. The dialer checks the label of the `welcome`. It sends `confirm`, or `refuse` with `label_taken`.

`welcome` carries the label of the listener, the name and topics of the team, and at most 4 addresses. `refuse` carries a reason and the label of its sender. The reasons are `label_taken`, `team_full` and `team_mismatch`.

`mac_l` is HMAC-SHA256 with the proof key over these fields: the text `listener`, the public id, the dialer peer id, the listener peer id, the dialer nonce, the listener nonce. `mac_d` is the same with the text `dialer`. The peer ids come from the connection, never from a frame. Both sides compare with `hmac.Equal`.

Wire format:

- A member frame has the form of the frames of `internal/p2p/frame.go`: a length of 4 bytes, big-endian, then one JSON object with a `type`. The member stream has its own decoder, so a member frame never reaches the handler of courier messages.
- The fields: `hello` has `team` and `nonce`. `challenge` has `nonce` and `mac`. `prove` has `mac`, `label`, `addrs`, and for a member `name` and `topics`. `welcome` has `label`, `name`, `topics` and `addrs`. `refuse` has `reason` and `label`. `confirm` has no field.
- A public id, a nonce and a MAC are base64 text in JSON, the encoding of a Go byte slice.
- In the MAC input each field has a length prefix of 4 bytes, big-endian. A peer id goes in as its binary form.
- A reset for a team that the listener does not hold and a reset for a wrong MAC both use `network.StreamGated`.

Rules:

- A MAC is valid for one exchange: these two peer ids and these two nonces. A peer cannot use it on another connection or send it back.
- A peer that knows a public id learns from the `challenge` that the listener holds that team. It learns no more without the proof key: `refuse` and `welcome` come only after a valid `mac_d`.
- The listener proves first. A stranger gets one MAC over its own peer id and nonce.
- A daemon holds a team when it has the name and the topics. A joiner does not hold the team before its first `welcome`: it resets a `hello` and does not announce on the relay.
- The listener holds the dialer as a member when it reads `confirm`. The dialer holds the listener when it sends `confirm`. A joiner takes the name and the topics of the `welcome` at that point.
- A dialer that does not accept a `welcome` for a local reason resets the stream. The listener then holds nothing new.
- The result of a proof is valid for the peer id. Noise authenticates the peer id on every connection, and the key of a daemon lives in memory for one run. So a proven peer id needs no new proof on a new connection.
- A proof ends when the member leaves, when another machine takes its label, or when the daemon drops the member after 7 days.
- A daemon accepts a `/agent-courier/msg/1.0.0` stream only from a proven peer id. It resets any other with `network.StreamGated`.
- Two daemons can hold different states: one dropped the other, or one missed a `confirm` or a `leave`. A daemon whose message stream to a proven peer id gets that reset marks the peer id as not proven and starts a proof.
- A daemon runs a `hello` from a proven peer id as a full proof. The new result replaces the earlier one. A peer id has one label in a team: a proof with another label removes the earlier label and its queue.
- The side that dials a peer id that it has not proven starts the proof. When both sides start one, each stream runs. Both apply the same label rule to the same two labels, and a daemon keeps the last result.
- Limits: 1 inbound member stream per peer and 16 in all, 8 proofs served at once, 10 seconds per frame, 30 seconds per stream. A frame has the size cap of the wire protocol.
- In 0.5 the daemon closes the connection of a stranger after 5 seconds. A connection with an open member stream stays for the 30 seconds of the stream.

Code: the member service is in `internal/p2p` and takes a libp2p host and a function that gives the addresses to send. It reads and changes the teams through an interface with three functions, which `internal/team` serves:

- find a team by its public id: the proof key, the label of this machine, the name and the topics, or that this machine is a joiner for it;
- check a peer (peer id, label, name, topics) against the member cap, the name and topics, and the label rule, with a function that says whether a peer id answers; the result is no reason or one of the three reasons;
- commit a peer (peer id, label, addresses) as a member.

Alternatives:

- The libp2p private network key. Rejected: it covers every connection of the host, so the relay and a second team would need the same key.
- A proof per connection. Rejected by the owner: members with no direct path would prove again every 10 minutes.
- Four frames, with no `confirm`. Rejected: the listener would hold a dialer that refuses the `welcome`, and a declaration that only looks for members would leave a member behind.

### Members

- A team holds its members by label. For each: the peer id, the addresses, the time since the label has this peer id, and the time the daemon last saw the member.
- The label of this machine is not in that list.
- The daemon sees a member when the host has a connection to its peer id, direct or relayed, or when the rendezvous lists its peer id at a discovery. A member with an open connection counts as seen at each check. `team list` shows a member as connected while the host has a connection to it.
- The daemon drops a member that it did not see for 7 days, with its queue. The hourly maintenance of the daemon runs the check.
- The label rule applies when a daemon reads a label that another peer id holds. The listener applies it to the label of `prove`, and the dialer to the label of `welcome`:
  1. The daemon tries to reach the other peer id for 5 seconds. It uses a connection that it has, or dials the addresses of the member and the relay circuit. Then it sends a libp2p ping, which a relayed connection allows.
  2. An answer: the daemon sends `refuse` with `label_taken`.
  3. No answer: the new peer id takes the label, and the daemon closes the connections to the old peer id.
- A label that equals the label of the daemon gets `label_taken` with no ping.
- A machine that crashed leaves half-open connections on the other members. The ping lets it join again in about 5 seconds.
- The peer id that takes a label gets the send queue of the label. The old peer id is no longer proven.
- The daemon logs each take-over at the info level with the team name, the label and both peer ids. `team list` shows since when a label has its peer id.
- Two machines with one host name and no `--label`: while both run, the second gets `label_taken`. While the first is off, the second takes the label and its queue. The fix is `--label`.
- Nobody sends a member list. Each daemon knows the members that proved the team id with it.
- A team holds at most 64 members and a machine at most 16 teams, as in 0.5.
- A label is unique in the members of a team. The address form `<label>~<suffix>` of 0.5, for two members with one label, goes away: the rule for a recipient no longer accepts it.

Alternatives:

- The merged member list of 0.5. Rejected: its rules (join counters, left flags) exist only to carry who is a member, and the proof answers that.
- A list of the other members in `welcome`, as dial hints. Rejected: the rendezvous lists the same peers, and a daemon that starts has no address to use without the relay.
- `--label` required. Rejected by the owner: one more argument on every join.
- A take-over only when the host has no connection to the old peer id. Rejected: a relayed connection ends every 10 minutes, so a running member would lose its label.

### Rendezvous

The relay serves `/agent-courier/rendezvous/1.0.0`. A peer opens a stream, sends one frame and reads one reply. The frames have the form of the member frames.

- `announce` has `teams`: the public ids of the teams of the peer, at most 16. It replaces the earlier set of that peer. An empty set removes the peer. The reply is `ok`, or `refuse` with the name of a cap.
- `discover` has `team`: one public id. The reply is `peers`: the peer ids announced under it as text, at most 64, without the asker.
- The relay keeps the entries in memory. It removes the entries of a peer when the last connection of that peer closes. A relay that starts again has no entry.
- The relay protects the connection of an announced peer in its connection manager, and removes the protection with the entries.
- Caps of the relay, each with the name that a `refuse` carries:
  - `peers`: announced peers in all, the value of the cap of reservations (`--max-reservations`, default 1024);
  - `peers_per_ip`: announced peers whose announce came from one IP address, the value of the cap of reservations per IP address;
  - `peers_per_team`: 64 peers per public id;
  - `teams_per_peer`: 16 public ids per peer.
- The resource manager of the relay allows 1 rendezvous stream per peer and 64 in all. A frame has at most 4 KiB.
- The relay logs the count of announced peers and of public ids with its stats. It logs no peer id and no public id.

The daemon uses one relay list for the host, the default list. It holds its reservation on the first relay of the list that it reaches, also during a join, when it has no team. It uses the rendezvous of that relay. Two members on different relays of one list do not meet. The default list has one relay.

The daemon does these steps:

1. It announces after its reservation is up, after the connection to the relay comes back, and after a change of its teams.
2. It discovers on a join, on a declaration, and every 5 minutes for each team.
3. It dials each listed peer id that it has not proven, on `<relay address>/p2p-circuit/p2p/<peer id>`, and runs the member proof.
4. A peer id that resets the member stream or sends a wrong MAC is not dialed for 10 minutes. A false entry costs one dial in 10 minutes.
5. A peer id that sends `refuse` is dialed again at the next discovery.
6. After the proof the daemon dials the addresses that the member gave, direct addresses first. Members on one LAN get a direct connection this way.
7. Hole punching moves a relayed connection to a direct one, as in 0.5.

A joiner resets the `hello` of a member. It needs no dial from that member later: when it holds the team, it dials each listed peer itself.

`team list` shows a `refuse` of the last `announce` with the name of the cap. The next `ok` removes it.

Alternatives:

- A peer id derived from the team id and the label, dialed through the relay with no rendezvous. Rejected: a joiner does not know the labels of the other members.
- One peer id derived from the team id, which the first member holds as a meeting point. Rejected: two members that both think they are first hold one peer id on one relay.
- The libp2p rendezvous module with its database. Rejected: the relay needs 2 frame types and a map.
- `announce` only for a peer with a reservation. Rejected: the relay module reports reservations only as counts, so the relay cannot name their holders.
- A flag for the cap of announced peers. Rejected: no relay needs a value that differs from its cap of reservations.

### Create, declare, join, leave, exit

- `team create <team> --topic <topic>... [--label <label>]` makes a team id and prints three things: the team id, the line that the daemon does not save it, and the command that declares the team again. That command has the name and the topics, and `--id -` in place of the team id.
- `team create <team> --topic <topic>... --id <id> [--label <label>]` declares a team with a known team id. It is the way back when every member restarted.
  1. The daemon waits at most 10 seconds for its reservation. With no reservation the relay counts as not reachable, and the machine holds the team at once.
  2. The daemon discovers. With no listed peer the machine holds the team at once.
  3. Else the daemon sends `hello` to each listed peer and waits at most 30 seconds for a valid `challenge`. It never sends `prove`, so no member changes its state.
  4. A valid `challenge` shows that a member runs: the command fails and names `team join`. The machine holds nothing of the team.
  5. With no valid `challenge` the machine holds the team with the given name and topics.
- `team join [<id>] [--label <label>]` starts the libp2p host when the machine has no team, reserves, discovers and dials.
  - It discovers again every 5 seconds for at most 90 seconds, because members that start together announce at different times.
  - The first `welcome` that the joiner confirms ends the join with success. The daemon keeps dialing the other listed peers.
  - The first `refuse` before that ends the join with an error that names the reason and the label: `-32032` for `label_taken`, `-32033` for `team_full`. A joiner sends no name and no topics, so it never gets `team_mismatch`.
  - With no `welcome` in 90 seconds the join fails. The error says that no member is reachable and names `team create --id`.
  - After a failed join the daemon removes the team id. It closes the host when the machine has no other team.
  - The joiner resets the stream when its machine has a team with the name of the `welcome` or with one of its topics. The join fails with the error of 0.5 for that case.
- A join or a declaration with a team id that the machine holds fails with the error of a team that exists.
- The CLI waits 15 seconds more than the daemon: 55 seconds for a declaration and 115 seconds for a join.
- A `refuse` after the join does not end the membership. The daemon logs it and dials that peer again at the next discovery.
- Two members that declared one team id with different names or topics refuse each other with `team_mismatch`. Each logs it, and `team list` shows the conflict with the label of the `refuse`. The conflict stays until a proof with that label succeeds.
- To end a conflict, every machine of one side leaves. Then each of them joins.
- `team leave <team>` sends a `leave` frame to each member that it can reach, with the timeout of 0.5. It removes the team and its team id, and announces again without it. A member that gets `leave` drops that label and its queue.
- A daemon that exits sends no `leave`. The other members keep its label and the queue for it.
- `team invite` goes away.

Daemon methods on the local socket:

- `team.create` has the params `team`, `topics`, `label` and the optional `id`. Its result is the team. It has the member `id` only when the daemon made the team id.
- `team.join` has the params `id` and `label`. Its result is the team.
- `team.list` gives for each team: `name`, `topics`, `label`, and when they apply `conflict` (a label) and `announce` (the name of a cap). For each member: `label`, `peer`, `connected`, `since` and `seen` in Unix seconds, and `queued`.
- The cap of 10 members per team in a list of every team stays, so the result stays under the line limit.
- Error codes: `-32037` is new, for a declaration that a member answered. `-32031` is "no member is reachable". The codes of the invites go away: `-32029`, `-32030`, `-32034`. The other team codes stay.
- `team list` never shows the team id or the public id.

Alternatives:

- A declaration that does not look for members. Rejected: it changes the topics of a running team, and the members end with different topic sets.
- A union of the topic sets of two members. Rejected by the owner: the union does not reach the members that are not part of that proof.
- One command, `team join`, that declares the team when it finds no member. Rejected: with the relay down it makes a second declaration without a clear user action.
- A `leave` when the daemon exits, as in 0.5. Rejected: the other members would drop the queue of a machine that only restarts.

### Wire protocol

- The `members` frame goes away. `leave` is new: it has `team`, the public id. It goes on `/agent-courier/msg/1.0.0`, and the receiver drops the member that holds the peer id of the connection.
- `message`, `receipt` and `presence` do not change. The receiver takes the label of the sender from the member that holds the peer id of the connection.
- The receive dedupe, the receive rate, the push budget per sender and the cap of pending messages per sender count by peer id, as in 0.5. A member that restarts gets new counts. The budget of a session for all senders still holds.
- `/agent-courier/msg/1.0.0` keeps its protocol id. A 0.5 daemon cannot pass the proof, so no daemon reads a stream that it opens.

### Send queue

- An item waits in memory under the team name and the label. The worker sends it to the peer id that has the label.
- A peer id that proves the team id with a label gets the items of that label at once. In 0.5 the worker wakes when a connection opens, which is before the proof. Now it wakes when the proof ends.
- The daemon removes an item on its receipt, on a `leave` of the member, when it drops the member after 7 days, and when this machine leaves the team.
- The queue ends with the daemon of the sender. A message for a member that is not connected is lost when the sender exits before the delivery. The message stays in the store of the sender as sent.
- A label holds at most 1000 items, as a member does in 0.5.

Alternative: the queue in the store, under team name and label. Rejected by the owner: a team leaves nothing on disk, and another team with the same name and label would get the items.

### Agent names

- The `register` call of a client gets the optional param `session_key`: the id of the harness session. It has 1 to 128 characters of `A-Z a-z 0-9 . _ : -`.
- A client sends no session key when its harness gives no session id, or gives one that breaks this rule. The daemon refuses a bad session key as invalid params.
- The Claude Code client reads `CLAUDE_CODE_SESSION_ID`. The OpenCode plugin sends the `sessionID` of the session.
- A client with a session key asks on every registration for the name of its configuration, or for none. It does not ask for the name it had. The daemon restores that name from the store.
- The store gets the table `session_names`. Its key is the harness and the session key. Its other columns are the base name, the agent name and the time of the last registration. The base name is the asked name, or `<harness>-<repo>`.
- The daemon picks the name of a registration with a session key by the first case that applies:
  1. A live session of the same harness has this session key: the new connection gets its name, whatever name it asks for.
  2. The table has this session key with the same base name, and no live session holds that agent name: the session gets that name.
  3. Else the rule of 0.5: the base name, or the first free suffix.
- After each case the daemon writes the row of the session key.
- In case 1 the daemon sends the old connection the notification `replaced`, with no params, and closes it. A client that gets `replaced` registers with no session key for the rest of its process. So two processes with one session key do not take the name from each other in a loop.
- The daemon does not hold a name for a session that is not connected. A new session takes a free name as in 0.5, so the one session of a repository keeps `<harness>-<repo>` and its pending messages.
- A session that comes back and finds its name taken gets another name.
- The daemon removes a row after 30 days without a registration, with the hourly cleanup of the store.

Alternative: hold a name for its session for 1 hour or 24 hours. Rejected by the owner: the next new session of the repository would get a suffix, and the pending messages of the plain name would wait.

## Risks / Trade-offs

- The team id is a permanent secret that people handle. As an argument it lands in the shell history, and every local user can read it in `/proc/<pid>/cmdline` while the command runs. The prompt avoids both.
- With the slash command the team id is in the session transcript, in the memory bank that the hooks feed, and in the context that goes to the model provider. Text that the agent reads can ask it to repeat the team id. The owner accepts this. The terminal is the safe path.
- A holder of a copy of the team id is a member until the team moves to a new team id.
- A team id has 122 random bits. An attacker who holds a public id can check guesses with no member online: the relay holds every public id, and a dialer sends it in `hello` to each listed peer. At 122 bits the search is out of reach.
- `--id` accepts any text with the form of a version 4 UUID. A team id that a person made by hand has little entropy, and the public id then reveals it. The docs say to use only a team id that `team create` printed.
- A holder of the team id can take the label of a member that does not answer and get its queued messages. Members are trusted, and the take-over is in the log and in `team list`.
- The relay learns which peer ids announce the same public id. In 0.5 it sees the same peers open circuits to each other.
- A peer that knows a public id can list the peer ids under it and dial them. It learns that they hold the team, and it fails the proof.
- No member list: when A is proven with B and with C, B and C still need the rendezvous to meet. While the relay is down, no new member meets the team. Proven members with a direct connection keep working.
- The team has one relay. Its rendezvous caps are shared by every team that uses it. A full cap stops new meetings, and `team list` and the join error name it.
- A team without a running member has no name and no topics anywhere. After a night with every machine off, one person runs the declare command that `team create` printed, and the others join. A person who types other values makes a conflict.
- A message queued for a member is lost when the daemon of the sender exits first. `team list` shows the queued count before a shutdown.
- An OpenCode session is away after 30 minutes with no execution. A new session can take its name in that time, and the session that comes back then gets a suffix. The owner accepts this.
- `CLAUDE_CODE_SESSION_ID` is not a documented contract. Without it the client sends no session key, and the names behave as in 0.5.

## Migration Plan

1. The release workflow builds the relay image of 0.6.0. The relay on the cluster moves first: it still serves the circuits of 0.5 daemons.
2. Each machine moves the binary and both plugins to 0.6.0, and stops its 0.5 clients and daemon by hand (issue 50).
3. A team of 0.5 ends at that restart. One member runs `team create` and gives the team id to the others, who run `team join`.
4. The store adds the table `session_names` at the first open. A 0.5.2 daemon does not read it and does not drop it: `dropTeamTables` in `internal/store/store.go` lists other names. A step back needs no change of the store.
