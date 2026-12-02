## ADDED Requirements

### Requirement: Name of a returning session
A client SHALL be able to give a session key that names its harness session. A session that registers again with its key SHALL get the agent name it had, when it asks for the same name and no other live session holds it. A registration with the key of a live session SHALL take the place of that session. A name SHALL NOT be held for a session that is not connected.

#### Scenario: Sessions come back in another order
- **WHEN** the sessions `opencode-x` and `opencode-x-2` disconnect, and the second one registers again before the first, each with its session key
- **THEN** each session has the name it had before

#### Scenario: Name taken while away
- **WHEN** a session with the name `claude-x` disconnects, a new session takes `claude-x`, and the first session registers again with its key
- **THEN** the first session gets the next free suffix

#### Scenario: One session connects twice
- **WHEN** a client registers with the session key of a live session
- **THEN** the new connection has the name of that session, the daemon closes the old connection, and the old client does not take the name back

#### Scenario: No session key
- **WHEN** a client registers without a session key
- **THEN** the daemon gives it the asked name or the next free suffix
