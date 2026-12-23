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

Corpus (235 cases; the first 182 are RSA-only and unchanged): valid shapes, audiences (legacy no-aud, implicit vs
requested, empty requested), exp/nbf/iat, wrong key/issuer, malformed and
forged tokens (alg none/HS256, bad kid), every bound-object failure
(ServiceAccount, Secret, Pod, Node: missing, UID mismatch, deleted,
terminating), warnafter, missing private claims, `sub` that disagrees with the
private claims, and 120 seeded random combinations.

Regenerate: `conformance/oracle/regen.sh authn`. `ORACLE_DUMP=/tmp/d.json` lists mismatches.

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

Added with the ES256 / key rotation / TokenReview round (44 cases):
- `verifyKeys` per case: the trusted public keys, one `--service-account-key-file`
  each (RSA `main`/`main2`, ECDSA P-256/384/521). Tokens signed by an ECDSA key
  (`JWTTokenGenerator` picks ES256/384/512 from the curve) or by the old/new RSA
  key; with the key id (picks the key) and without it (`noKid`: every trusted
  key is tried, go-jose's error text is deduplicated by `NewAggregate`).
  Covers rotation: new key trusted, old key retired, both orders, unknown key,
  a key listed twice, an ECDSA token against RSA-only keys and vice versa.
- `tokenReview` block: the same token through the real `tokenreview.REST.Create`
  over `bearertoken.New(JWTTokenAuthenticator)` with `--api-audiences` = the
  case's implicit audiences and `spec.audiences` = its requested audiences.
  Compared: authenticated, error, user/uid/groups/extra, status audiences (the
  authenticator's intersection), and the registry's own errors. A token that
  is not ours reads "invalid bearer token" (the bearer-token authenticator's
  `invalidToken`, `bearertoken.go:70-73`), not an empty error.
  Rust: `handlers::authentication::token_review_status`, used by the handler.

ES512 (#4833): a second P-521 key (`ec521b`) adds wrong-key cases, with and
without `kid`, in both orders, so the signature check itself decides.
`jsonwebtoken` has no ES512, so `sa_keys::VerificationKey::es512` carries a
`p521` verifying key and `sa_keys::verify_es512` follows go-jose's
`ecEncrypterVerifier.verifyPayload` (SHA-512, `r || s` of 66-byte halves); the
token manager verifies ES512 itself. 0 divergences. Mutation: an
accept-all `verify_es512` fails 15 cases. Signing with a P-521 private key is
still unsupported (`signing_key_from_pem` skips it).

The other direction (#5973, 10 cases, 245 in all): tokens signed by
`sa_keys::Signer::Es512` are committed in `cases.json` (`rustSigned`: the four
`r`/`s` top-byte combinations, and one without `kid`) and authenticated by
upstream, with the signing key trusted and with another P-521 key. ECDSA is
randomised, so the Rust test `es512_tokens_we_sign_are_the_ones_upstream_verified`
pins the current signer's `header.payload` to the committed bytes and verifies a
fresh signature. Re-sign with `ORACLE_SIGN_ES512=1` on that test, then regen.
Mutation: swapping `r` and `s` in the signer fails it.

Not covered (issues #4834, #4835): OIDC / webhook / JWT-config token authenticators,
audit annotations of the other authenticators, EdDSA, the external JWT signer.
