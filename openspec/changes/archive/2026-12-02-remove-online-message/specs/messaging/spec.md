# Spec Delta

## MODIFIED Requirements

### Requirement: Message kinds
A message SHALL have one kind: `handoff`, `done`, `blocked`, `ask`, `reply` or `note`. The daemon SHALL refuse a message of any other kind, from a client and from a member. A `reply` SHALL name the id of an `ask` on the same topic.

#### Scenario: Agent sends online
- **WHEN** a client sends a message of kind `online`
- **THEN** the daemon refuses it

#### Scenario: Member sends online
- **WHEN** a member's daemon sends a message frame of kind `online`
- **THEN** the daemon refuses the frame, stores no message and pushes nothing

#### Scenario: Reply without a valid ask
- **WHEN** a client sends a `reply` whose `re` names no `ask` on that topic
- **THEN** the daemon refuses it

### Requirement: Presence
An agent SHALL be able to list the agents known on its topics and whether each one has a live session. Presence is state, not a message: the daemon SHALL NOT store or push a message when an agent registers or when its session ends. The daemon SHALL delete the `online` messages that an earlier release stored.

#### Scenario: Agent comes online
- **WHEN** a session registers as B on a topic that A follows
- **THEN** A's session receives no push, A's pending list does not change, and `agents` on A lists B as live

#### Scenario: Session ends
- **WHEN** B's session closes
- **THEN** A's session receives no push, and `agents` on A lists B as known and not live

#### Scenario: Quick restart
- **WHEN** B's session closes and B registers again 10 minutes later
- **THEN** A's session receives no push at either step, and `agents` on A lists B as live

#### Scenario: Online not acknowledged
- **WHEN** the daemon starts on a store of an earlier release where A holds a pending `online` message
- **THEN** A's pending list does not show it, and no session receives a push of it
