# Spec Delta

## MODIFIED Requirements

### Requirement: Remote presence
When two members connect, each daemon SHALL send the other the agents live on their shared team topics. `agents` SHALL list remote agents with their member label. A change of remote presence SHALL NOT store or push a message.

#### Scenario: Member comes online
- **WHEN** Bob's daemon connects to A with an OpenCode session open on a shared topic
- **THEN** `agents` on A lists `bob/opencode-agent-courier` as live, and no session on A receives a push or a pending message for it
