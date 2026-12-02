## MODIFIED Requirements

### Requirement: Authenticated connections
Daemons SHALL talk over libp2p connections secured with Noise. A daemon SHALL accept a stream on the courier protocol only from a peer id that passed the member proof of a team they share. Any peer SHALL be able to start the member proof, and a peer that fails it SHALL get nothing but a refusal.

#### Scenario: Member connects
- **WHEN** member B passed the member proof with A and opens a courier stream to A
- **THEN** A accepts it

#### Scenario: Stranger connects
- **WHEN** a peer that passed no member proof opens a courier stream to A
- **THEN** A resets the stream before it reads a message

### Requirement: Reachability
A daemon SHALL find the peer ids of the members of a team through the rendezvous of the relay where it holds its reservation, and SHALL need no address from a person. It SHALL reach a member first through a relay circuit, SHALL then try the direct addresses that the member gives it, and SHALL use hole punching behind NAT. A relayed connection SHALL stay when no direct path works.

#### Scenario: Both behind NAT
- **WHEN** A and B are behind NATs that defeat hole punching
- **THEN** they exchange messages through a relay from the list, and the relay sees only Noise traffic

#### Scenario: Members on one LAN
- **WHEN** A and B are on one LAN and meet through the relay
- **THEN** they move to a direct connection on their LAN addresses

#### Scenario: Members meet with no inviter
- **WHEN** B joins with the team id while A runs, and no person gave B an address of A
- **THEN** B finds A through the relay and connects to it
