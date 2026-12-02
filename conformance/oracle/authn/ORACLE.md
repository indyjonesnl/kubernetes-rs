# Oracle: service-account authentication

Upstream (`oracle.go`): the real `pkg/serviceaccount` `JWTTokenAuthenticator`
(`hasCorrectIssuer` -> `jwt.ParseSigned` -> signature over the static public
key getter -> issuer, audience intersection, `NewValidator(...).Validate`) over
in-memory ServiceAccount/Pod/Secret/Node getters that return NotFound for a
missing object. Tokens are minted by the real `JWTTokenGenerator` (RSA
PKCS1v15 is deterministic; an issuer override uses the jose builder directly,
because `GenerateToken` forces its own issuer) and committed in
`expected.json`, so Rust authenticates the very same strings. Claim times are
absolute (2000 = past, 2100 = future): nothing depends on the clock.

Rust: `crates/api-server/tests/it/oracle_authn.rs` runs
`TokenManager::authenticate_token_observed` and the middleware's
`validate_service_account_token` over a seeded `MemoryStorage`. Compared:
authenticated, error text, user name/uid, groups (minus the union's
`system:authenticated`), extra, matched audiences. A token that is not ours
(`hasCorrectIssuer` false) is `(nil, false, nil)` upstream; the test reads it
the way the filter does (`has_correct_issuer`).

Corpus (182 cases): valid shapes, audiences (legacy no-aud, implicit vs
requested, empty requested), exp/nbf/iat, wrong key/issuer, malformed and
forged tokens (alg none/HS256, bad kid), every bound-object failure
(ServiceAccount, Secret, Pod, Node: missing, UID mismatch, deleted,
terminating), warnafter, missing private claims, `sub` that disagrees with the
private claims, and 120 seeded random combinations.

Regenerate: `conformance/oracle/regen.sh authn`. `ORACLE_DUMP=/tmp/d.json`
(blank `known-divergences.json` first) lists mismatches.

Fixed with this oracle (test-first; first run: 139 mismatches, 0 after):
- the username came from the token's `sub`; upstream builds it from the
  `kubernetes.io` namespace and name (a forged `sub` no longer chooses the user);
- a token with `kubernetes.io` claims but an empty namespace or name skipped
  the ServiceAccount lookup and authenticated; it is now a NotFound;
- exp/nbf were checked by the JWT decoder before the audience check; upstream
  checks audience first, then not-before, expiry, issued-at, with the texts
  `service account token has expired` / `is not valid yet` / `is issued in the future`;
- an empty requested-audience list meant "use the API audiences"; upstream
  only does that when no list is in the context (the TokenReview handler now
  passes none for an empty `spec.audiences`, tokenreview/storage.go:83);
- audience error lists use Go's `%q` spacing; a signature failure reads
  go-jose's `error in cryptographic primitive`; a header without a known `alg`
  is a verification failure, not "not our token".

Not covered (issue): x509 / request-header / anonymous authenticators and the
union order, bootstrap and OIDC/JWT-config authenticators, the Node and Webhook
authorizers, SubjectAccessReview, escalation checks, audit annotations,
ES256/EdDSA keys, key rotation, external JWT signer.
