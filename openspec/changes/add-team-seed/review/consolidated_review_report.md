# Consolidated review report: add-team-seed

Review mode, 2026-12-02. Targets: `design.md` (feature stages 5 to 8) and `tasks.md` (implementation stage). Ten reviewer runs and one re-audit of `tasks.md`, each in a fresh context, Opus 5.5 at effort high.

## Deviations from the skill

- The elephant asked the owner about design decisions after stage 7 and after stage 8, not only at the end. The fixes of stage 7 changed the design, so stage 8 and the implementation stage reviewed the fixed text.
- Stage 8 is the one re-audit of the feature stages. `tasks.md` got one re-audit by `egm-codebase-details` after its rewrite. No stage got a second one.

## Findings

Ids: `zoom` stage 5 zoom-out, `inv` stage 5 inventive catalyst, `comp` stage 6, `design`, `struct`, `style` stage 7, `z8` stage 8, `ir`, `cb`, `st` implementation stage, `ra` re-audit of the tasks.

### Blocker

| # | Finding | Sources |
|---|---|---|
| B1 | The label rule covered only the listener. A running member that dials a machine that restarted had no rule for the label of `welcome`. | z8-1, ir-8 |
| B2 | The task groups did not build one at a time: groups 1 and 2 removed symbols that later groups still called. | ir-1, cb-B1, ra-B1, ra-B2 |

### Major

| # | Finding | Sources |
|---|---|---|
| M1 | The topic union did not spread, set no cap, and changed the topics of a running team, a non-goal. | zoom-1-1, inv-1-4, design-1-9, design-1-17, struct-1-6 |
| M2 | The agent name rule did not match how the clients reconnect: they ask for the name they had, so the base name changed. | zoom-1-2, cb-M16 |
| M3 | Membership depended on a connection, and a relayed connection ends every 10 minutes. Nothing triggered a new proof. | inv-1-1, design-1-5, z8-4 |
| M4 | The team id as an argument is in the shell history and in `/proc/<pid>/cmdline`, against "in no file". Model context exposure was not stated. | inv-1-3, design-1-4 |
| M5 | The send queue ends with the daemon of the sender, and the design did not say so. | inv-1-5 |
| M6 | The label is the identity, its default is the host name, and a take-over was silent. Half-open connections made a join again fail. | design-1-6, design-1-7, struct-1-5 |
| M7 | The state of a joiner was not defined: two joiners could welcome each other with no name and no topics. | design-1-8 |
| M8 | A declaration and a failed join left a member behind on the listener. | z8-5, ir-9 |
| M9 | No rule for a proof from a proven peer id, for two simultaneous proofs, or for two daemons with different states. | z8-2, z8-3 |
| M10 | The rendezvous was easy to fill, and its caps had no numbers per IP address. | design-1-10, inv-1-8 |
| M11 | Two processes with one session key took the name from each other in a loop. | design-1-11 |
| M12 | Owner decisions had no link, and the central choice had no alternatives. Three sections had none at all. | design-1-1, design-1-2, struct-1-1, struct-1-2 |
| M13 | The entropy of `--id` is not enforced, and the guessing model in the risks was wrong. | design-1-3, zoom-1-3, style-1-9 |
| M14 | No member list also means no meeting without the relay. | inv-1-2, struct-1-4 |
| M15 | The document did not state the architecture, the terms `topic` and `label`, the two queues, or the new peer id at each restart. | comp-1-1 to comp-1-6 |
| M16 | Terms and sentences: "id" for several things, "session key" against `session`, synonyms, sentences over 25 words, history in place of reasons. | style-1-1 to style-1-10, struct-1-3 |
| M17 | The dedupe change had a false reason and a memory cost. | z8-8 |
| M18 | The time that a session is away was understated: OpenCode closes after 30 minutes with no execution. | z8-9 |
| M19 | A night with every machine off was in no goal and no non-goal. | z8-7 |
| M20 | Conflict recovery covered only two machines. | z8-6 |
| M21 | `tasks.md` had no wire schema, no method surface, no file lists, CLI deadlines that end before the daemon, a prompt that is not portable, a measurement after the task that needs it, and checks that cannot pass. | ir-2 to ir-7, ir-10 to ir-16, cb-M1 to cb-M17, st-1 to st-9 |
| M22 | After the rewrite: file lists of groups 4 and 6 missed files, and tasks 3.7, 4.5, 4.7, 4.10, 4.11, 4.15, 1.3, 3.2, 4.4 and 2.6 were ambiguous or disagreed with the design. | ra-M1 to ra-M13 |

### Nit

About 90 nits across the runs. The stage reports hold them. The ones that changed the design: the param name `session_key`, no flag for the cap of announced peers, one term for a declaration, the life of an announce refusal, the label in `refuse`, `golang.org/x/term` for the prompt, the here-string of the skill, the table name that a 0.5.2 daemon does not drop.

## Traceability

| Stage | Report | Reviewers | Blocker | Major | Nit |
|---|---|---|---|---|---|
| 5 | `zoom_out_report.md` | zoom-out, inventive catalyst | 0 | 7 | 6 |
| 6 | `comprehension_report.md` | comprehension | 0 | 6 | 6 |
| 7 | `critic_report.md` | design, structural, style | 0 | 27 | 36 |
| 8 | `intermediate_zoom_out_report.md` | zoom-out | 1 | 8 | 17 |
| Implementation | `implementation_readiness_report.md` | implementation readiness, codebase details, style | 2 | 42 | 41 |
| Re-audit of tasks | this report, section Resolution | codebase details | 2 | 13 | 8 |

## Resolution

Categories: PROPOSE FIX (valid, fixed), CONTEST (wrong, with evidence), ESCALATE (owner decision), DECLINE (nit, recorded).

| # | Category | Fix or evidence | Owner decision |
|---|---|---|---|
| B1 | PROPOSE FIX | The label rule applies on both sides: the listener to `prove`, the dialer to `welcome`. The proof has a fifth frame, `confirm`, and a side commits a member only at `confirm`. | - |
| B2 | PROPOSE FIX | Groups 1 to 3 add code beside the 0.5 code. Group 4 moves the daemon and removes the 0.5 code in one step, with a write list of whole packages and the known files. Group 6 lists the daemon files it needs. | - |
| M1 | ESCALATE | A team has one name and one topic set while a member runs. A declaration looks for members first and fails when one answers. Two declarations refuse each other with `team_mismatch`. | "One set, conflict refused" |
| M2 | PROPOSE FIX | A client with a session key asks only for its configured name. The daemon restores the name from `session_names`. | - |
| M3 | ESCALATE | A proof is valid for the peer id. A daemon whose message stream gets `network.StreamGated` marks the peer id as not proven and proves again. | "Valid for the peer id" |
| M4 | ESCALATE | The CLI takes the team id as an argument, from a prompt without echo, or from standard input. The risks name each exposure. | "Argument and prompt" |
| M5 | ESCALATE | The queue stays in memory. The design states the loss, and `team list` shows the queued count. | "Stays in memory" |
| M6 | ESCALATE | Take-over with checks: the daemon tries to reach the old peer id for 5 seconds, logs each take-over, and `team list` shows since when a label has its peer id. The default label stays the host name. | "Take-over with checks" |
| M7 | PROPOSE FIX | A joiner holds no team before its first `welcome`: it resets a `hello` and does not announce. | - |
| M8 | PROPOSE FIX | A declaration sends `hello` and stops at a valid `challenge`. A dialer that does not accept a `welcome` resets the stream, and the listener commits nothing. | - |
| M9 | PROPOSE FIX | A `hello` from a proven peer id runs a full proof, and the new result replaces the old one. The stream limit is per direction. Both proofs apply one rule to the same two labels. | - |
| M10 | PROPOSE FIX | Announced peers in all and per IP address take the values of the reservation caps. A cap that refuses has a name. Rejected with a reason: announce only with a reservation. | - |
| M11 | PROPOSE FIX | The daemon sends `replaced` to the old connection. That client registers with no session key for the rest of its process. | - |
| M12 | PROPOSE FIX | The owner decisions link the status issue. Each decision section lists its alternatives with a reason. | - |
| M13 | PROPOSE FIX | The risks state the offline check of a guess and the weak hand-made team id. The docs say to use only a team id that `team create` printed. | UUID kept, 122 bits accepted earlier |
| M14 | CONTEST in part | Dial hints in `welcome` add nothing: the rendezvous lists the same peers, and a daemon that starts has no address without the relay. The risk of one relay is stated with its effect. | - |
| M15 | PROPOSE FIX | Context states the architecture, the terms, both queues and the new peer id at each start. | - |
| M16 | PROPOSE FIX | "team id", "session key", "joiner", "stranger", "announce" (the rendezvous) and "register" (a client) each have one meaning. Long sentences are split. | - |
| M17 | PROPOSE FIX | The dedupe keeps its key and its life of 0.5. | - |
| M18 | ESCALATE | The daemon holds no name for a session that is away. The risks state the 30 minutes of OpenCode. | "No hold" |
| M19 | PROPOSE FIX | A non-goal states it. `team create` prints the command that declares the team again. | - |
| M20 | PROPOSE FIX | Every machine of one side leaves, then each joins. | - |
| M21 | PROPOSE FIX | design.md has the wire format, the daemon methods and codes, and the CLI deadlines. tasks.md has file lists, named tests and helpers, and the measurement first in its group. The prompt uses `golang.org/x/term`. | - |
| M22 | PROPOSE FIX | Each named task is fixed: see the list below. | - |

Fixes after the re-audit of the tasks:

- ra-B1: task 3.1 moves only the helpers that use no join service. `node` and `newNode` stay and go with group 4.
- ra-B2, ra-M1, ra-M3, ra-N7: the file list of group 4 names `member.go`, `helpers_test.go`, `idle_test.go`, `internal/daemon/p2p_test.go`, `cmd/agent-courier/p2p_test.go` and the deleted test files.
- ra-M2: task 4.5 names every caller, and `team.Queued` keeps `PeerID` for the store.
- ra-M4, ra-N8: group 6 lists `server.go`, `push.go`, the OpenCode test fakes and design.md.
- ra-M5: the direct connection test uses the `lanIP` helper.
- ra-M6: the `leave` send is a new function with `leaveTimeout`.
- ra-M7: a member with an open connection counts as seen at each check, with a test.
- ra-M8, ra-M9: the dialer sends only `label_taken`. A joiner never gets `team_mismatch`. The join errors have their codes, and `joinHold` keeps 2 minutes.
- ra-M10: the team id type prints `redacted` everywhere and has `Text` for the CLI.
- ra-M11: design.md gives the interface of the member service under "Code".
- ra-M12: the rule for a recipient stops accepting `~<suffix>`.
- ra-M13: the relay protects the connection of an announced peer, with a test.
- ra-N1 to ra-N6: applied (`SetConnected` and `SecretSize` removed, the frame cap as an argument, the log test announces, the cap test on a type with an IP argument, the life of a conflict in design.md, scaled CLI deadlines).

Declined nits, recorded: a cap of queued items for the whole daemon (design-1-16); a hold of names during a reconnect burst (inv-1-9, covered by the owner decision on M18); the 90 seconds of a join with an empty rendezvous (inv-1-6: members that start together announce at different times); the order of parallel answers in a join (z8-24: the first answer decides).

Open after this review:

- The re-audit cap is reached. The fixes for ra-B1 to ra-N8 had no reviewer run. The wave review of the implementation is the next independent check.
- Task 6.1 measures `CLAUDE_CODE_SESSION_ID` across `/mcp` reconnect and `claude --resume` before the client work. Measured so far: one Claude Code process ran two MCP server processes with the same value.

`openspec validate add-team-seed --strict` and `openspec validate --all --strict` pass.
