## ADDED Requirements

### Requirement: Rendezvous
The relay SHALL let a connected peer announce the public ids of at most 16 teams, and SHALL answer a query for one public id with at most 64 peer ids announced under it. It SHALL keep the entries only in memory and SHALL drop the entries of a peer when its connection to the relay closes. A public id SHALL NOT let the relay or any peer find a random team id or pass the member proof.

#### Scenario: Two members announce
- **WHEN** A and B announce the same public id and B queries it
- **THEN** the relay answers with the peer id of A

#### Scenario: Peer disconnects
- **WHEN** A's connection to the relay closes
- **THEN** a query for A's public ids no longer lists A

#### Scenario: Relay restarts
- **WHEN** the relay restarts
- **THEN** it holds no entry, and each member announces again when its connection comes back

### Requirement: Rendezvous caps
The relay SHALL cap the announced peers in all with the value of its cap of reservations, and the announced peers from one IP address with the value of its cap of reservations per IP address. It SHALL refuse an announce over a cap with an answer that names the cap.

#### Scenario: Cap of announced peers
- **WHEN** the announced peers reach the cap
- **THEN** the relay refuses a new announce with an answer that names the cap, and keeps the existing entries

#### Scenario: Cap per IP address
- **WHEN** peers from one IP address announce up to the cap per IP address, and one more peer from that address announces
- **THEN** the relay refuses it, and a peer from another address can still announce

## MODIFIED Requirements

### Requirement: Relay mode
The binary SHALL have a `relay` subcommand that runs a libp2p circuit relay v2 and the rendezvous, and nothing else. It SHALL keep no messages, and no member data beyond the rendezvous entries in memory. It SHALL log only counts: connections, reservations, announced peers and public ids.

#### Scenario: Run the relay
- **WHEN** an operator runs `agent-courier relay`
- **THEN** it serves circuit relay reservations and the rendezvous, and its logs hold no peer ids and no public ids

### Requirement: What the relay sees
The relay SHALL see the peer ids and IP addresses of the peers it relays, the volume of traffic, and which peers announced the same public id. It SHALL NOT be able to read or change the courier messages, which are encrypted end to end with Noise, and SHALL NOT be able to join a team.

#### Scenario: Relayed message
- **WHEN** two members exchange a message through the relay
- **THEN** the relay forwards only Noise ciphertext

#### Scenario: Relay tries the member proof
- **WHEN** the relay starts a member proof with a peer that announced a public id
- **THEN** the peer refuses it
