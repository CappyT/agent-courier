# Spec Delta

## MODIFIED Requirements

### Requirement: Pending caps
A recipient SHALL hold at most 20 pending messages from one sender and 200 in total. The daemon SHALL refuse a direct message that would pass a cap and SHALL tell the sender why. A broadcast SHALL skip each recipient whose cap it would pass, reach the others, and tell the sender which recipients it skipped. The check and the store of a message SHALL be atomic.

#### Scenario: Sender queue full
- **WHEN** B has 20 pending messages from A and A sends B another one
- **THEN** the daemon refuses it and A receives an error that says B's queue from A is full

#### Scenario: Broadcast with one full recipient
- **WHEN** A broadcasts on a topic that B and C follow, and B has 20 pending messages from A
- **THEN** C receives the message, B does not, and the result of A's send names B as skipped
