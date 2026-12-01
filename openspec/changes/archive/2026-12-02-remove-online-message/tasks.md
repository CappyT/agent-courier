# Tasks

## 1. Remove the online message (#48)

- [x] 1.1 Remove the kind `online` from `internal/message`, and verify a test shows that `Fields.Validate` and `Message.Validate` refuse kind `online` as an unknown kind
- [x] 1.2 Make `store.RegisterTopics` store no message, drop the column `online` and `OnlineEvery`, delete `store.RemoteOnline`, and verify a test shows that a registration leaves the pending list of every other agent unchanged
- [x] 1.3 Migrate an existing store in `store.Open`: delete the `online` messages at every open and drop the column `online` when it exists, and verify a test opens a store built with the 0.5.1 schema and a pending `online`, twice, and finds no `online` message, no delivery of one and no column
- [x] 1.4 Remove `announce`, `offerOnline`, `outbox.onlines` and `remoteOnlineBudget` from `internal/daemon`, and verify a test shows that a second session that registers on a topic causes no deliver line on the first session
- [x] 1.5 Make remote presence fill only the table: remove `remotePeer.onlines`, the due list of `remoteTable.set` and `Server.remoteOnline`, and verify a test shows that a presence frame lists the remote agent in `agents` and stores no message
- [x] 1.6 Replace the `kind=online` line of the protocol text with the presence line of design.md, update the comments that name onlines in `internal/client` and `internal/p2p`, and verify the protocol test passes
- [x] 1.7 Bump the version to 0.5.2 in the three places, and verify `go test -race ./...` passes in the development container, `bun test` passes in `opencode/`, and `rg -i online` finds the word only as a state, in the migration and in tests of the migration and of the refused kind
