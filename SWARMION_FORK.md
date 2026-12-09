# Swarmion-maintained Dolt module

This branch publishes the patched Dolt dependency under
`github.com/nustiueudinastea/dolt/go` and depends directly on
`github.com/nustiueudinastea/go-mysql-server`. The distinct module path is
deliberate: Go does not inherit a dependency module's `replace` directives, so
Swarmion's public module cannot depend on an unpublished fork that still
declares the upstream `github.com/dolthub/dolt/go` identity.

The branch is based on upstream commit `cccbe9c7a56e289b6e0d08a49c9493cf63612023`
and carries Swarmion's pure-Go Zstandard, WebAssembly, batch commit publication,
engine shutdown, prolly merge/chunker, constructor cleanup, and bounded oldgen
NBS conjoin/durability patches as clean commits ordered before the mechanical
module-identity rewrite.
