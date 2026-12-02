## MODIFIED Requirements

### Requirement: Ephemeral key
The daemon SHALL create an ed25519 key in memory when its first team starts, and SHALL never write it to disk. The peer id SHALL stay the same while the daemon runs, and SHALL change when the daemon starts again.

#### Scenario: First team
- **WHEN** the user creates or joins the first team
- **THEN** the daemon creates a key in memory, and no key file exists on disk

#### Scenario: Restart
- **WHEN** the daemon exits and starts again
- **THEN** it has a new peer id, and it joins a team again with the team id

### Requirement: Member label
Each machine in a team SHALL have a label, unique among the members of that team that answer, that matches `^[a-z0-9][a-z0-9-]{0,31}$`. A person with two machines SHALL use two labels. A label SHALL name the same member across restarts: a machine that proves the team id with the label of a member that does not answer SHALL take the place of that member.

#### Scenario: Label shown on messages
- **WHEN** a member with the label `bob` sends a message from the agent `claude`
- **THEN** the other members show the sender as `bob/claude`

#### Scenario: Label after a restart
- **WHEN** the daemon of `bob` restarts and joins again with the label `bob`
- **THEN** the other members address the new peer id as `bob`
