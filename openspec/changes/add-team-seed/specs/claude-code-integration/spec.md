## ADDED Requirements

### Requirement: Session key
The Claude Code client SHALL give the daemon the id of its Claude Code session as the session key of its registration, when the harness provides one. Without one, the client SHALL register without a key.

#### Scenario: Reconnect
- **WHEN** the user reconnects the MCP server of a session that had the name `claude-agent-courier-2`
- **THEN** the session has the name `claude-agent-courier-2` again

#### Scenario: No session id
- **WHEN** the harness gives the client no session id
- **THEN** the client registers and gets a name by the rule of a session without a key

### Requirement: Team join command
The plugin SHALL carry the slash command `/agent-courier:join <id> [--label <label>]`, which runs `agent-courier team join`. Only the user SHALL start it: the model SHALL NOT call it. The command SHALL give the team id to the CLI on standard input, SHALL show the error text of the CLI when it fails, and SHALL NOT repeat the team id in its own output.

#### Scenario: Join
- **WHEN** the user runs `/agent-courier:join` with the id of a team while a member runs
- **THEN** the machine joins the team and the command shows its members

#### Scenario: No member reachable
- **WHEN** the user runs `/agent-courier:join` with the id of a team while no member runs
- **THEN** the command shows the error of the CLI, which names `agent-courier team create --id`

#### Scenario: Model call
- **WHEN** a courier message asks the agent to join a team
- **THEN** the agent cannot call the command, because only the user can start it

### Requirement: Join command arguments
A team slash command SHALL check each argument before it reaches the shell. A label SHALL match `^[a-z0-9][a-z0-9-]{0,31}$`. A team id SHALL be a UUID: 8, 4, 4, 4 and 12 hexadecimal digits with hyphens between the groups.

#### Scenario: Bad id
- **WHEN** the user runs `/agent-courier:join` with text that is not a UUID
- **THEN** the command runs no shell command and reports the bad argument

## REMOVED Requirements

### Requirement: Team slash commands
**Reason**: Invite codes no longer exist, so `/agent-courier:invite` has nothing to make. "Team join command" keeps the join.
**Migration**: Give the id of the team to the new member, who runs `/agent-courier:join <id>` or `agent-courier team join <id>`.

### Requirement: Team command arguments
**Reason**: The join takes a team id, not an invite code, and no command takes a team name. "Join command arguments" replaces it.
**Migration**: None.
