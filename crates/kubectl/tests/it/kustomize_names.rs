//! The `namePrefix` and `nameSuffix` fields of a kustomization and the name
//! references that follow them (vendor/sigs.k8s.io/kustomize/api/:
//! internal/builtins/PrefixTransformer.go, filters/nameref/nameref.go,
//! internal/konfig/builtinpluginconsts/namereference.go). The expected streams
//! are the output of `kubectl kustomize` v1.35 for the same files.

use kubernetes_rs_kubectl::commands::kustomize::build_yaml;

/// Builds a root kustomization of `files`.
fn run(files: &[(&str, &str)]) -> anyhow::Result<String> {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    build_yaml(dir.path())
}

#[test]
fn names_and_the_references_to_them_are_changed() {
    let out = run(&[
        (
            "kustomization.yaml",
            r#"namePrefix: top-
nameSuffix: -v1
resources:
- base
replicas:
- name: web
  count: 4
"#,
        ),
        (
            "base/kustomization.yaml",
            r#"namePrefix: base-
resources:
- all.yaml
"#,
        ),
        (
            "base/all.yaml",
            r#"apiVersion: v1
kind: ConfigMap
metadata:
  name: cfg
---
apiVersion: v1
kind: Secret
metadata:
  name: sec
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: sa
---
apiVersion: v1
kind: Service
metadata:
  name: svc
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: data
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: web
spec:
  replicas: 1
  template:
    spec:
      serviceAccountName: sa
      imagePullSecrets:
      - name: sec
      containers:
      - name: c
        image: nginx
        env:
        - name: A
          valueFrom:
            configMapKeyRef:
              name: cfg
              key: a
        envFrom:
        - secretRef:
            name: sec
      volumes:
      - name: v
        configMap:
          name: cfg
      - name: w
        persistentVolumeClaim:
          claimName: data
      - name: x
        projected:
          sources:
          - secret:
              name: sec
      - name: y
        configMap:
          name: elsewhere
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: web
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: web
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: ing
spec:
  defaultBackend:
    service:
      name: svc
  tls:
  - secretName: sec
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: r
rules:
- apiGroups: [""]
  resources: ["configmaps"]
  resourceNames: ["cfg", "other"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: r
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: rb
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: r
subjects:
- kind: ServiceAccount
  name: sa
---
apiVersion: v1
kind: Namespace
metadata:
  name: ns
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: things.example.com
"#,
        ),
    ])
    .unwrap();
    assert_eq!(
        out,
        r#"apiVersion: v1
kind: Namespace
metadata:
  name: ns
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: things.example.com
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: top-base-sa-v1
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: top-base-r-v1
rules:
- apiGroups:
  - ""
  resourceNames:
  - top-base-cfg-v1
  - other
  resources:
  - configmaps
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: top-base-r-v1
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: top-base-rb-v1
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: top-base-r-v1
subjects:
- kind: ServiceAccount
  name: top-base-sa-v1
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: top-base-cfg-v1
---
apiVersion: v1
kind: Secret
metadata:
  name: top-base-sec-v1
---
apiVersion: v1
kind: Service
metadata:
  name: top-base-svc-v1
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: top-base-data-v1
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: top-base-web-v1
spec:
  replicas: 4
  template:
    spec:
      containers:
      - env:
        - name: A
          valueFrom:
            configMapKeyRef:
              key: a
              name: top-base-cfg-v1
        envFrom:
        - secretRef:
            name: top-base-sec-v1
        image: nginx
        name: c
      imagePullSecrets:
      - name: top-base-sec-v1
      serviceAccountName: top-base-sa-v1
      volumes:
      - configMap:
          name: top-base-cfg-v1
        name: v
      - name: w
        persistentVolumeClaim:
          claimName: top-base-data-v1
      - name: x
        projected:
          sources:
          - secret:
              name: top-base-sec-v1
      - configMap:
          name: elsewhere
        name: "y"
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: top-base-web-v1
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: top-base-web-v1
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: top-base-ing-v1
spec:
  defaultBackend:
    service:
      name: top-base-svc-v1
  tls:
  - secretName: top-base-sec-v1
"#
    );
}

#[test]
fn a_reference_takes_the_object_of_its_own_prefix() {
    let out = run(&[
        (
            "kustomization.yaml",
            r#"resources:
- a
- b
- ref.yaml
"#,
        ),
        (
            "a/kustomization.yaml",
            r#"namePrefix: a-
resources:
- all.yaml
"#,
        ),
        (
            "a/all.yaml",
            r#"apiVersion: v1
kind: ConfigMap
metadata:
  name: cfg
---
apiVersion: v1
kind: Pod
metadata:
  name: p
spec:
  containers:
  - name: c
    image: i
    envFrom:
    - configMapRef:
        name: cfg
"#,
        ),
        (
            "b/kustomization.yaml",
            r#"namePrefix: b-
resources:
- all.yaml
"#,
        ),
        (
            "b/all.yaml",
            r#"apiVersion: v1
kind: ConfigMap
metadata:
  name: cfg
---
apiVersion: v1
kind: Pod
metadata:
  name: p
spec:
  containers:
  - name: c
    image: i
    envFrom:
    - configMapRef:
        name: cfg
"#,
        ),
        (
            "ref.yaml",
            r#"apiVersion: v1
kind: Pod
metadata:
  name: outside
spec:
  containers:
  - name: c
    image: i
    envFrom:
    - configMapRef:
        name: cfg
"#,
        ),
    ])
    .unwrap();
    assert_eq!(
        out,
        r#"apiVersion: v1
kind: ConfigMap
metadata:
  name: a-cfg
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: b-cfg
---
apiVersion: v1
kind: Pod
metadata:
  name: a-p
spec:
  containers:
  - envFrom:
    - configMapRef:
        name: a-cfg
    image: i
    name: c
---
apiVersion: v1
kind: Pod
metadata:
  name: b-p
spec:
  containers:
  - envFrom:
    - configMapRef:
        name: b-cfg
    image: i
    name: c
---
apiVersion: v1
kind: Pod
metadata:
  name: outside
spec:
  containers:
  - envFrom:
    - configMapRef:
        name: cfg
    image: i
    name: c
"#
    );
}

#[test]
fn a_subject_of_the_old_namespace_follows_both_changes() {
    let out = run(&[
        (
            "kustomization.yaml",
            r#"namePrefix: p-
namespace: prod
resources:
- base
- rb.yaml
"#,
        ),
        (
            "base/kustomization.yaml",
            r#"resources:
- sa.yaml
"#,
        ),
        (
            "base/sa.yaml",
            r#"apiVersion: v1
kind: ServiceAccount
metadata:
  name: sa
  namespace: old
"#,
        ),
        (
            "rb.yaml",
            r#"apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: crb
subjects:
- kind: ServiceAccount
  name: sa
  namespace: old
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: view
"#,
        ),
    ])
    .unwrap();
    assert_eq!(
        out,
        r#"apiVersion: v1
kind: ServiceAccount
metadata:
  name: p-sa
  namespace: prod
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: p-crb
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: view
subjects:
- kind: ServiceAccount
  name: p-sa
  namespace: prod
"#
    );
}

#[test]
fn an_untransformed_object_is_not_a_referral_target() {
    let out = run(&[
        (
            "kustomization.yaml",
            r#"resources:
- all.yaml
"#,
        ),
        (
            "all.yaml",
            r#"apiVersion: v1
kind: ServiceAccount
metadata:
  name: sa
  namespace: x
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: crb
subjects:
- kind: ServiceAccount
  name: sa
"#,
        ),
    ])
    .unwrap();
    assert_eq!(
        out,
        r#"apiVersion: v1
kind: ServiceAccount
metadata:
  name: sa
  namespace: x
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: crb
subjects:
- kind: ServiceAccount
  name: sa
"#
    );
}

#[test]
fn a_name_prefix_alone_is_not_an_empty_kustomization() {
    assert_eq!(
        run(&[("kustomization.yaml", "namePrefix: x-\n")]).unwrap(),
        ""
    );
}

#[test]
fn a_name_suffix_must_be_a_string() {
    let err = run(&[("kustomization.yaml", "nameSuffix: [a]\n")]).unwrap_err();
    assert!(err.to_string().contains("nameSuffix"), "{err:#}");
}

/// `getNamespacesForRoleBinding` (resmap/reswrangler.go); the messages are
/// those of `kubectl kustomize` v1.35.
#[test]
fn a_service_account_subject_namespace_must_be_a_string() {
    for (metadata, value, id) in [
        ("name: b", "5", "b.[noNs]"),
        ("name: b", "null", "b.[noNs]"),
        ("name: b\\n  namespace: ns1", "[a]", "b.ns1"),
    ] {
        let binding = format!(
            "apiVersion: rbac.authorization.k8s.io/v1\nkind: RoleBinding\nmetadata:\n  {metadata}\n\
             subjects:\n- kind: ServiceAccount\n  name: app\n  namespace: {value}\n"
        )
        .replace("\\n", "\n");
        let err = run(&[
            ("kustomization.yaml", "resources:\n- all.yaml\n"),
            ("all.yaml", &binding),
        ])
        .unwrap_err();
        assert_eq!(
            format!("{err:#}"),
            format!(
                "Invalid Input: namespace is blank for resource \
                 \"RoleBinding.v1.rbac.authorization.k8s.io/{id}\""
            )
        );
    }
}
