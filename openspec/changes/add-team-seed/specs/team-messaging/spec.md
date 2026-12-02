## ADDED Requirements

### Requirement: Queued count
`team list` SHALL show the count of queued messages for each member, so a user sees what a shutdown of the daemon loses.

#### Scenario: Queued count
- **WHEN** A holds 3 queued messages for B
- **THEN** `team list` on A shows 3 for B

## MODIFIED Requirements

### Requirement: Team topic delivery
A message sent to a team topic SHALL go to the local sessions on that topic and to every other member of the team that this machine holds. The receiving daemon SHALL take the sender's label from the member proof of the connection's peer id, never from the message body.

#### Scenario: Sent to a team
- **WHEN** a session on A sends a message to a team topic of A, B and C
- **THEN** B and C each deliver it to their sessions on that topic, with the sender `<A's label>/<session name>`

#### Scenario: Topic outside the team
- **WHEN** a member sends a message on a topic that is not a topic of a team both members share
- **THEN** the receiving daemon drops it

### Requirement: Send queue
A message for a member that is not reachable SHALL wait in a queue in the sender's memory, under the label of that member. The daemon SHALL retry with backoff, and SHALL send the queue to the machine that next proves the team id with that label. It SHALL drop the queued messages for a member when that member leaves, when the member is dropped after 7 days without being seen, and when this machine leaves the team. The queue SHALL end with the daemon of the sender.

#### Scenario: Member briefly offline
- **WHEN** a session sends to a team while B's connection is down, and B reconnects 10 minutes later
- **THEN** B receives the message

#### Scenario: Member restarts
- **WHEN** a session on A sends to a team while B's daemon is down, and B's daemon starts again and joins with its old label
- **THEN** B receives the message under its new peer id

#### Scenario: Member left
- **WHEN** B leaves the team while A holds queued messages for B
- **THEN** A drops them

#### Scenario: Sender exits
- **WHEN** A holds a queued message for B and A's daemon exits before B connects
- **THEN** B does not receive the message, and the message stays in A's store as sent
