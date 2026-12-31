# Snapshot of socketio-live-lab

Input of `TestCorpus`: a part of
[socketio-live-lab](https://github.com/sshaplygin/socketio-live-lab) at commit
`59d7ddafbcba049a1fe4f3aae901c257c6d3f656`, a server and a Go client that use v1. The repository
has no license file at that commit. It belongs to the owner of this repository.

The files are those of the commit without the code that does not concern the library: the messages,
the identities, the history, the metrics, the check of the token in `cmd/bot` and two tests.
Everything else is unchanged. `cmd/server` is left out: its use of the result of `Serve` needs a
change by hand, which [the guide](../../../../../../../../docs/MIGRATION.md#socketio-live-lab) shows.
