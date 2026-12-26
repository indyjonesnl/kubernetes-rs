//! `kustomize` output is go-yaml's: the expected stream is what
//! `kubectl kustomize` v1.35.6 prints for the same directory.

use kubernetes_rs_kubectl::commands::kustomize::build_yaml;

const CONFIG_MAPS: &str = r##"apiVersion: v1
kind: ConfigMap
metadata:
  name: c
  annotations:
    a: "true"
    b: "yes"
    c: "1_000"
    d: "1:30"
    e: "2001-01-01"
    f: "012"
    g: ""
    h: "null"
    i: "0x1F"
    j: "1e3"
    k: ".5"
    l: "-"
    m: "a: b"
    n: "# x"
    o: " lead"
    p: "*x"
    q: "héllo ☃"
    r: "o'k"
    s: "tab\there"
    t: "."
    u: "<<"
    v: "+.inf"
    w: "1.2.3"
    x: "100m"
    "y": "~"
data:
  multi: "line1\nline2\n"
  nonl: "line1\nline2"
  trail: "line1 \nline2\n"
  long: "this is a fairly long value that goes well beyond the eighty column limit of the go-yaml emitter so that it folds somewhere"
  longq: "true is not the case: this is a fairly long value that goes well beyond the eighty column limit of the go-yaml emitter so that it folds"
  cert: |
    -----BEGIN-----
    abc
    -----END-----
binaryData: {}
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: order
data:
  a10: x
  a2: x
  a02: x
  A: x
  a: x
  a.b: x
  a-b: x
  ab: x
  "10": x
  "9": x
  _z: x
"##;

const POD: &str = r##"apiVersion: v1
kind: Pod
metadata:
  name: p
spec:
  containers: []
  x: {}
  f: 1.5
  g: 2.0
  h: 1000000.5
  i: 0.00001
  j: null
  n: [[a, "on"], {k: -12}]
"##;

const EXPECTED: &str = r##"apiVersion: v1
binaryData: {}
data:
  cert: |
    -----BEGIN-----
    abc
    -----END-----
  long: this is a fairly long value that goes well beyond the eighty column limit
    of the go-yaml emitter so that it folds somewhere
  longq: 'true is not the case: this is a fairly long value that goes well beyond
    the eighty column limit of the go-yaml emitter so that it folds'
  multi: |
    line1
    line2
  nonl: |-
    line1
    line2
  trail: "line1 \nline2\n"
kind: ConfigMap
metadata:
  annotations:
    a: "true"
    b: "yes"
    c: "1_000"
    d: "1:30"
    e: "2001-01-01"
    f: "012"
    g: ""
    h: "null"
    i: "0x1F"
    j: "1e3"
    k: ".5"
    l: '-'
    m: 'a: b'
    "n": '# x'
    o: ' lead'
    p: '*x'
    q: héllo ☃
    r: o'k
    s: "tab\there"
    t: .
    u: <<
    v: "+.inf"
    w: 1.2.3
    x: 100m
    "y": "~"
  name: c
---
apiVersion: v1
data:
  _z: x
  "9": x
  "10": x
  A: x
  a: x
  a-b: x
  a.b: x
  a2: x
  a02: x
  a10: x
  ab: x
kind: ConfigMap
metadata:
  name: order
---
apiVersion: v1
kind: Pod
metadata:
  name: p
spec:
  containers: []
  f: 1.5
  g: 2
  h: 1.0000005e+06
  i: 1e-05
  j: null
  "n":
  - - a
    - "on"
  - k: -12
  x: {}
"##;

#[test]
fn scalars_and_keys_are_written_as_go_yaml_writes_them() {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, content: &str| std::fs::write(dir.path().join(name), content).unwrap();
    write("kustomization.yaml", "resources:\n- cm.yaml\n- d.yaml\n");
    write("cm.yaml", CONFIG_MAPS);
    write("d.yaml", POD);
    assert_eq!(build_yaml(dir.path()).unwrap(), EXPECTED);
}

/// Zone offsets `time.Parse` refuses, and numbers around the 64-bit limits.
#[test]
fn timestamps_and_big_numbers_read_back_as_go_reads_them() {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, content: &str| std::fs::write(dir.path().join(name), content).unwrap();
    write("kustomization.yaml", "resources:\n- r.yaml\n");
    write(
        "r.yaml",
        r#"apiVersion: v1
kind: Pod
metadata:
  name: p
  annotations:
    a: "2001-01-01T12:00:00+99:99"
    b: "2001-01-01T12:00:00+24:60"
    c: "2001-01-01T12:00:00+25:00"
    d: "2001-01-01T12:00:00+07:61"
    e: "2001-01-01T12:00:00Z"
spec:
  a: 1.0e20
  b: 10000000000000000000
  c: 1.0e18
  d: -1.0e19
  e: 1e21
  f: 1.8446744073709552e19
  g: 9223372036854775808
  h: -0.0
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: a
data:
  a: "-0x8000000000000000"
  b: "-0x8000000000000001"
  c: "+0x8000000000000000"
  d: "0xffffffffffffffff"
  e: "0x10000000000000000"
  f: "-0b1000000000000000000000000000000000000000000000000000000000000000"
  g: "-0b1000000000000000000000000000000000000000000000000000000000000001"
  h: "0b-1"
  i: "-0b-1"
  j: "0x-1"
  k: "010"
  l: "09"
  m: "-9223372036854775809"
  n: "18446744073709551616"
  o: "+0b11"
  p: "0b+1"
"#,
    );
    assert_eq!(
        build_yaml(dir.path()).unwrap(),
        r#"apiVersion: v1
data:
  a: "-0x8000000000000000"
  b: -0x8000000000000001
  c: +0x8000000000000000
  d: "0xffffffffffffffff"
  e: 0x10000000000000000
  f: "-0b1000000000000000000000000000000000000000000000000000000000000000"
  g: -0b1000000000000000000000000000000000000000000000000000000000000001
  h: "0b-1"
  i: -0b-1
  j: 0x-1
  k: "010"
  l: "09"
  m: "-9223372036854775809"
  "n": "18446744073709551616"
  o: "+0b11"
  p: "0b+1"
kind: ConfigMap
metadata:
  name: a
---
apiVersion: v1
kind: Pod
metadata:
  annotations:
    a: 2001-01-01T12:00:00+99:99
    b: "2001-01-01T12:00:00+24:60"
    c: 2001-01-01T12:00:00+25:00
    d: 2001-01-01T12:00:00+07:61
    e: "2001-01-01T12:00:00Z"
  name: p
spec:
  a: 1e+20
  b: 10000000000000000000
  c: 1000000000000000000
  d: -1e+19
  e: 1e+21
  f: 1.8446744073709552e+19
  g: 9223372036854775808
  h: 0
"#
    );
}
