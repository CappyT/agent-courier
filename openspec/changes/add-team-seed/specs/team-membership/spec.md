## ADDED Requirements

### Requirement: Team id
A team SHALL have a team id: a random version 4 UUID that `team create` makes. The team id SHALL be the membership: a machine that holds it can join, and nothing else lets a machine join. The CLI SHALL take the team id as an argument, from a terminal prompt without echo, or from standard input.

#### Scenario: Create prints the team id once
- **WHEN** a user creates the team `courier`
- **THEN** the command prints the team id, says that the daemon does not save it, and prints the command that declares the team again

#### Scenario: Bad team id
- **WHEN** a user joins with text that is not a version 4 UUID
- **THEN** the command fails before a network step, and the error does not quote the text

#### Scenario: Team id from the prompt
- **WHEN** a user runs `team join` with no team id in a terminal and types the team id at the prompt
- **THEN** the machine joins, and the team id is not in the argument list of the command

### Requirement: Team id in memory only
The daemon SHALL keep the team id only in memory. It SHALL never write the team id to disk, and SHALL never put it in a log line, in an error text or in the output of `team list`. Over the network the daemon SHALL send only values derived from the team id that do not reveal a random team id.

#### Scenario: No team id on disk
- **WHEN** a machine created or joined a team
- **THEN** no file of the daemon holds the team id or a value derived from it

#### Scenario: Team list
- **WHEN** a user lists the teams of a machine
- **THEN** the output holds no team id and no value derived from it

### Requirement: Team in memory
A team SHALL have a name, a set of topics, a team id and its members, each a label and a peer id. A team SHALL live only in the memory of the daemons of its members. A daemon that exits SHALL forget its teams. Its machine SHALL join again with the team id, with no code and no action of another person.

#### Scenario: Create a team
- **WHEN** a user creates the team `courier` with the topic `cappyt_agent-courier`
- **THEN** this machine is the only member, and the topic is a team topic

#### Scenario: Daemon restarts
- **WHEN** the daemon of member B exits and starts again
- **THEN** B belongs to no team, and the other members keep B's label as a member that is not connected

#### Scenario: Join again after a restart
- **WHEN** B joins again with the team id and its old label, while another member runs
- **THEN** B is a member again, with no action on any other machine

### Requirement: Member proof
Two daemons SHALL treat each other as members of a team only after each proved to the other, on an authenticated connection, that it holds the team id. The exchange SHALL be bound to the two peer ids of that connection: its messages SHALL NOT be valid between another pair or in a second exchange. The result SHALL stay valid for that peer id until the member leaves, loses its label or is dropped. A peer that fails the proof SHALL learn at most that the daemon holds a team with that public id.

#### Scenario: Stranger without the team id
- **WHEN** a peer that does not hold the team id starts a proof with a member
- **THEN** the member refuses it, and the peer learns no name, topic, label or address

#### Scenario: Proof of another connection
- **WHEN** a peer sends the messages of an exchange that it saw on another connection
- **THEN** the member refuses it

#### Scenario: Wrong proof
- **WHEN** a peer that knows the public id of a team sends a wrong proof to a member
- **THEN** the member refuses it as it refuses a proof for a team that it does not hold

#### Scenario: One side dropped the other
- **WHEN** A dropped B while B still holds A as a member, and B sends a message to A
- **THEN** B proves the team id to A again, and A receives the message

#### Scenario: Connection closes and comes back
- **WHEN** the connection between the members A and B closes and B connects again with the same peer id
- **THEN** A accepts messages from B with no new proof

### Requirement: Proven members
Every machine that proved the team id SHALL be a member, trusted for its identity and for its label. A daemon SHALL hold a peer as a member only after that peer passed the member proof with it, never because another peer names it.

#### Scenario: New member
- **WHEN** B joins while A and C are members
- **THEN** A holds B after B proved the team id to A, and C holds B after B proved the team id to C

#### Scenario: Peer named by a member
- **WHEN** a member tells A that a peer is a member, and that peer never proved the team id to A
- **THEN** A does not hold that peer as a member

### Requirement: Join with the team id
A machine SHALL join a team with the team id when it reaches a member, with no inviter. The joiner SHALL take the name and the topics of the team from that member. A join SHALL fail when no member is reachable, and the machine SHALL then hold nothing of the team.

#### Scenario: Successful join
- **WHEN** machine B joins with the team id while A and C are members
- **THEN** B holds the name and topics of the team, B holds A and C as members, and A and C hold B

#### Scenario: No member reachable
- **WHEN** machine B joins with the team id while no member runs
- **THEN** the join fails with an error that says no member is reachable and names `team create --id`, and B belongs to no team

#### Scenario: Two machines join with no member
- **WHEN** B and C join with the team id at the same time while no member runs
- **THEN** both joins fail, and neither machine holds the team

#### Scenario: Topic of another team
- **WHEN** a machine joins a team that has a topic of another team of that machine
- **THEN** the join fails with an error that names the topic

### Requirement: Declare a team again
A user SHALL be able to declare a team with a known team id, a name and topics when no member runs. The declaration SHALL fail when a member answers. A team SHALL have one name and one topic set while a member runs: two members that hold different names or topic sets for one team id SHALL refuse each other, and each SHALL show the conflict to its user.

#### Scenario: Every member restarted
- **WHEN** every daemon of a team restarted, A declares the team again with its team id and topics, and B joins with the team id
- **THEN** B holds the name and the topics that A declared

#### Scenario: A member runs
- **WHEN** A declares a team with a known team id while member B runs and is reachable
- **THEN** the command fails with an error that names `team join`, and A holds nothing of the team

#### Scenario: Two declarations
- **WHEN** A and B each declared the team with the same team id and different topics, and they meet
- **THEN** they refuse each other, and `team list` on each shows the conflict with the label of the other

### Requirement: Label of a member that does not answer
A machine that proves the team id with the label of another member SHALL take that label when the other member does not answer in 5 seconds. It SHALL be refused when the other member answers, and when the label is the label of the machine that it proves to. The rule SHALL be the same when a member starts the proof with the machine. A daemon SHALL log each take-over and SHALL show in `team list` since when a label has its machine.

#### Scenario: Label taken
- **WHEN** a machine joins with a label that a connected member holds, and that member answers the ping
- **THEN** the join fails with an error that names the label

#### Scenario: Join again after a crash
- **WHEN** the machine `bob` loses power, starts again and joins with the label `bob` while the other members still hold the old connection
- **THEN** the join succeeds within 5 seconds of the proof

#### Scenario: Member with no direct path
- **WHEN** `bob` runs and has only relayed connections to A, and a second machine proves the team id to A with the label `bob`
- **THEN** A refuses the second machine with an error that names the label

#### Scenario: Member dials a machine that restarted
- **WHEN** the machine `bob` restarted and holds the team again, and member A starts the proof with it
- **THEN** A gives the label `bob` to the new peer id, with the queued messages of `bob`

#### Scenario: Take-over is visible
- **WHEN** a second machine joins with the label `bob` while the first `bob` does not answer
- **THEN** the log of each member that it proved to holds the take-over, and `team list` shows the new time for `bob`

### Requirement: Leave and exit
A member SHALL be able to leave a team. The daemon SHALL forget the team and its team id at once and tell the members that it can reach. The other members SHALL drop the leaver. A daemon that exits without a leave SHALL NOT count as a leave. There SHALL be no command to remove another member: to exclude a machine, the members create a team with a new team id.

#### Scenario: Member leaves
- **WHEN** B leaves a team of A, B and C
- **THEN** A and C drop B, and B gets no more messages from that team

#### Scenario: Daemon exits
- **WHEN** B's daemon exits without a leave
- **THEN** A and C keep B as a member that is not connected

### Requirement: Member that stays away
A daemon SHALL drop a member that it did not see for 7 days. A member SHALL count as seen while a connection to it is open or the relay lists it.

#### Scenario: Member stays away
- **WHEN** A does not see B for 7 days
- **THEN** A drops B

#### Scenario: Quiet members
- **WHEN** A and B both run for 8 days with no direct path and send each other nothing
- **THEN** each still holds the other as a member

## REMOVED Requirements

### Requirement: Ephemeral team
**Reason**: A restart ended the membership of a machine and needed a new invite from a person. "Team in memory" replaces it: the team still lives in memory, and the team id brings a machine back.
**Migration**: A team of 0.5 ends when its daemons move to 0.6.0. One member creates the team again and gives the team id to the others.

### Requirement: Invite code
**Reason**: The team id is the membership. A code that works once protects little when the joiner needs the team id to come back after a restart.
**Migration**: Give the team id to the new member. `team join <id>` replaces `team join <code>`, and `team invite` no longer exists.

### Requirement: Trusted members
**Reason**: Members no longer send member lists to each other. "Proven members" replaces it: a member is a peer that passed the member proof.
**Migration**: None for a user. A daemon of 0.6.0 reads no member list.

### Requirement: Join
**Reason**: A join needed a code and an inviter that runs. "Join with the team id" and "Declare a team again" replace it.
**Migration**: Use `team join <id>`.

### Requirement: Leave
**Reason**: A daemon that exited left its teams, and a stale member list could bring a leaver back. "Leave and exit" replaces it: an exit is not a leave, and there is no list to merge.
**Migration**: None for a user. `team leave` works as before.
