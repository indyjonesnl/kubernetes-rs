# Oracle: Go-internal JSON of `core.PodTemplateSpec`

Upstream: `Convert_v1_PodTemplateSpec_To_core_PodTemplateSpec`
(`pkg/apis/core/v1`) followed by `json.Marshal`, which is what
`field.Error` prints for `spec.template: field is immutable`.

`expected.json` holds two things, both produced by `oracle.go`:

- `schema`: the field table reflected from the internal and v1 types.
  `crates/validation/src/go_pod_template.json` is a copy of it; a test fails
  if they differ.
- `cases`: templates filled by reflection (every field set, every field zero,
  empty, the `serviceAccount` alias) with upstream's bytes.

`cases.json` is unused. Rust test:
`crates/validation/tests/it/validation_go_pod_template.rs`.

After regenerating, copy the table:

```bash
conformance/oracle/regen.sh gointernal
python3 -c 'import json; d="conformance/oracle/gointernal/expected.json"; open("crates/validation/src/go_pod_template.json","w").write(json.dumps(json.load(open(d))["schema"],separators=(",",":"))+"\n")'
```
