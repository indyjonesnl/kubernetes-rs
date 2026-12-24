# Image name oracle

Go: `pkg/util/parsers` `ParseImageName` (over `github.com/distribution/reference`
and `opencontainers/go-digest`).

Cases (`cases.json`, hand-written): familiar and canonical names, registry
host and port, IPv4 and IPv6 registries, tags, tag plus digest, digest
algorithms and encodings, uppercase and malformed repositories, empty
references and the length limits. Compared: success, error text, repository,
tag and digest.

Rust test: `crates/common/tests/it/oracle_imagename.rs`.
