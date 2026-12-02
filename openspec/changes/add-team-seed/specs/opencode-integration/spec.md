## MODIFIED Requirements

### Requirement: One agent per session
Each top-level OpenCode session SHALL register as its own agent, so two OpenCode sessions in one repository are two agents. A child session that a subagent runs SHALL NOT register. The client SHALL give the daemon the id of the OpenCode session as the session key of its registration.

#### Scenario: Two sessions in one repository
- **WHEN** two OpenCode sessions run in the same repository
- **THEN** the daemon lists two live agents, and a direct message to one does not reach the other

#### Scenario: Subagent session
- **WHEN** an OpenCode agent starts a subagent, and the subagent runs in a child session
- **THEN** the daemon lists no agent for the child session

#### Scenario: Service restarts
- **WHEN** the OpenCode service restarts while two sessions in one repository have the names `opencode-x` and `opencode-x-2`
- **THEN** each session registers again and has the name it had before
