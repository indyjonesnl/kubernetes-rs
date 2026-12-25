//! Unit tests moved from `src/controllers/bootstrap_signer.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    pub use base64::Engine;
    pub use chrono::{DateTime, Utc};
    pub use hmac::{Hmac, Mac};
    pub use kubernetes_rs_common::resources::{ConfigMap, Secret};
    pub use kubernetes_rs_storage::{build_key, build_prefix, Storage};
    pub use sha2::Sha256;
    pub use std::collections::HashMap;
    pub use std::sync::Arc;
    pub use std::time::Duration;
    pub use tracing::{debug, error, info};
}

mod tests {
    use super::__parent::*;
    use chrono::Duration as D;
    use kubernetes_rs_controller_certs::bootstrap_signer::*;
    use kubernetes_rs_storage::memory::MemoryStorage;

    const TEST_TOKEN_ID: &str = "abc123";
    const SIG: &str =
        "eyJhbGciOiJIUzI1NiIsImtpZCI6ImFiYzEyMyJ9..QSxpUG7Q542CirTI2ECPSZjvBOJURUW5a7XqFpNI958";

    fn cm_key() -> String {
        build_key("configmaps", Some("kube-public"), "cluster-info")
    }

    /// `newConfigMap` (bootstrapsigner_test.go).
    fn new_config_map(token_id: &str, signature: &str) -> ConfigMap {
        let mut cm = ConfigMap::new("cluster-info", "kube-public");
        let mut d = HashMap::new();
        d.insert("kubeconfig".to_string(), "payload".to_string());
        if !token_id.is_empty() {
            d.insert(format!("jws-kubeconfig-{token_id}"), signature.to_string());
        }
        cm.data = Some(d);
        cm
    }

    /// `newTokenSecret` (common_test.go).
    fn new_token_secret(id: &str, secret: &str) -> Secret {
        let mut s = Secret::new(format!("bootstrap-token-{id}"), "kube-system");
        s.metadata.uid = format!("uid{id}");
        s.secret_type = Some(SECRET_TYPE_BOOTSTRAP_TOKEN.into());
        let mut d = HashMap::new();
        d.insert("token-id".to_string(), id.as_bytes().to_vec().into());
        d.insert(
            "token-secret".to_string(),
            secret.as_bytes().to_vec().into(),
        );
        s.data = Some(d);
        s
    }

    /// `addSecretSigningUsage`.
    fn add_signing_usage(s: &mut Secret, v: &str) {
        s.data.as_mut().unwrap().insert(
            "usage-bootstrap-signing".into(),
            v.as_bytes().to_vec().into(),
        );
    }

    async fn setup(
        cm: Option<ConfigMap>,
        secrets: &[Secret],
    ) -> (Signer<MemoryStorage>, Arc<MemoryStorage>) {
        let st = Arc::new(MemoryStorage::new());
        if let Some(cm) = cm {
            st.create(&cm_key(), &cm).await.unwrap();
        }
        for s in secrets {
            let key = build_key("secrets", Some("kube-system"), &s.metadata.name);
            st.create(&key, s).await.unwrap();
        }
        (Signer::new(st.clone()), st)
    }

    async fn stored_data(st: &MemoryStorage) -> HashMap<String, String> {
        st.get::<ConfigMap>(&cm_key()).await.unwrap().data.unwrap()
    }

    // TestNoConfigMap
    #[tokio::test]
    async fn no_config_map() {
        let (signer, st) = setup(None, &[]).await;
        assert!(!signer.sign_config_map(Utc::now()).await);
        assert!(st.get::<ConfigMap>(&cm_key()).await.is_err());
    }

    // TestSimpleSign
    #[tokio::test]
    async fn simple_sign() {
        let mut s = new_token_secret(TEST_TOKEN_ID, "tokenSecret");
        add_signing_usage(&mut s, "true");
        let (signer, st) = setup(Some(new_config_map("", "")), &[s]).await;
        assert!(signer.sign_config_map(Utc::now()).await);
        assert_eq!(
            stored_data(&st).await,
            new_config_map(TEST_TOKEN_ID, SIG).data.unwrap()
        );
    }

    // TestNoSignNeeded
    #[tokio::test]
    async fn no_sign_needed() {
        let mut s = new_token_secret(TEST_TOKEN_ID, "tokenSecret");
        add_signing_usage(&mut s, "true");
        let (signer, _st) = setup(Some(new_config_map(TEST_TOKEN_ID, SIG)), &[s]).await;
        assert!(!signer.sign_config_map(Utc::now()).await);
    }

    // TestUpdateSignature
    #[tokio::test]
    async fn update_signature() {
        let mut s = new_token_secret(TEST_TOKEN_ID, "tokenSecret");
        add_signing_usage(&mut s, "true");
        let (signer, st) = setup(Some(new_config_map(TEST_TOKEN_ID, "old signature")), &[s]).await;
        assert!(signer.sign_config_map(Utc::now()).await);
        assert_eq!(
            stored_data(&st).await,
            new_config_map(TEST_TOKEN_ID, SIG).data.unwrap()
        );
    }

    // TestRemoveSignature
    #[tokio::test]
    async fn remove_signature() {
        let (signer, st) = setup(Some(new_config_map(TEST_TOKEN_ID, "old signature")), &[]).await;
        assert!(signer.sign_config_map(Utc::now()).await);
        assert_eq!(stored_data(&st).await, new_config_map("", "").data.unwrap());
    }

    // validateSecretForSigning (util.go) gates: each makes the token unusable.
    #[tokio::test]
    async fn secrets_not_valid_for_signing_are_skipped() {
        let now = Utc::now();
        let mut no_usage = new_token_secret("aaaaaa", "x");
        add_signing_usage(&mut no_usage, "false");
        let mut expired = new_token_secret("bbbbbb", "x");
        add_signing_usage(&mut expired, "true");
        expired.data.as_mut().unwrap().insert(
            "expiration".into(),
            (now - D::hours(1))
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                .into_bytes()
                .into(),
        );
        let mut name_mismatch = new_token_secret("cccccc", "x");
        add_signing_usage(&mut name_mismatch, "true");
        name_mismatch
            .data
            .as_mut()
            .unwrap()
            .insert("token-id".into(), b"dddddd".to_vec().into());
        let mut wrong_type = new_token_secret("eeeeee", "x");
        add_signing_usage(&mut wrong_type, "true");
        wrong_type.secret_type = Some("Opaque".into());
        let mut ok = new_token_secret("ffffff", "x");
        add_signing_usage(&mut ok, "true");
        let (signer, st) = setup(
            Some(new_config_map("", "")),
            &[no_usage, expired, name_mismatch, wrong_type, ok],
        )
        .await;
        assert!(signer.sign_config_map(now).await);
        let data = stored_data(&st).await;
        let mut keys: Vec<_> = data.keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, vec!["jws-kubeconfig-ffffff", "kubeconfig"]);
    }

    // No `kubeconfig` key: nothing is signed.
    #[tokio::test]
    async fn no_kubeconfig_key_is_noop() {
        let mut cm = new_config_map("", "");
        cm.data.as_mut().unwrap().clear();
        let mut s = new_token_secret(TEST_TOKEN_ID, "tokenSecret");
        add_signing_usage(&mut s, "true");
        let (signer, _st) = setup(Some(cm), &[s]).await;
        assert!(!signer.sign_config_map(Utc::now()).await);
    }

    // The expected signature in bootstrapsigner_test.go, computed directly.
    #[test]
    fn detached_signature_vector() {
        assert_eq!(
            compute_detached_signature("payload", TEST_TOKEN_ID, "tokenSecret").unwrap(),
            SIG
        );
    }

    /// `configMapKey` (bootstrapsigner.go `NewSigner`): `<namespace>/<name>`.
    #[tokio::test]
    async fn queue_key_is_the_config_map_key() {
        let (signer, _st) = setup(None, &[]).await;
        assert_eq!(signer.config_map_key(), "kube-public/cluster-info");
        assert_eq!(QUEUE_NAME, "bootstrap_signer_queue");
    }

    /// `serviceConfigMapQueue`: one Get, `signConfigMap`, Done per item; the
    /// queue has nothing left afterwards and a re-poke collapses into one.
    #[tokio::test]
    async fn service_queue_signs_then_marks_the_key_done() {
        let mut s = new_token_secret(TEST_TOKEN_ID, "tokenSecret");
        add_signing_usage(&mut s, "true");
        let (signer, st) = setup(Some(new_config_map("", "")), &[s]).await;
        let queue = kubernetes_rs_storage::WorkQueue::named(QUEUE_NAME);
        queue.add(signer.config_map_key()).await;
        queue.add(signer.config_map_key()).await; // collapsed
        assert!(signer.service_config_map_queue(&queue).await);
        assert_eq!(
            stored_data(&st).await,
            new_config_map(TEST_TOKEN_ID, SIG).data.unwrap()
        );
        assert_eq!(queue.len().await, 0);
    }

    /// `serviceConfigMapQueue` returns on `quit`.
    #[tokio::test]
    async fn service_queue_stops_when_the_queue_shuts_down() {
        let (signer, _st) = setup(None, &[]).await;
        let queue = kubernetes_rs_storage::WorkQueue::new();
        queue.shutdown().await;
        assert!(!signer.service_config_map_queue(&queue).await);
    }

    async fn data_becomes(st: &MemoryStorage, want: &ConfigMap) -> bool {
        for _ in 0..40 {
            if Some(stored_data(st).await) == want.data {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    /// `NewSigner`'s handlers: a token Secret being added and deleted pokes the
    /// queue, so the signature follows without a poll.
    #[tokio::test]
    async fn run_signs_on_secret_events() {
        let (signer, st) = setup(Some(new_config_map("", "")), &[]).await;
        let run = tokio::spawn(Arc::new(signer).run());
        tokio::time::sleep(Duration::from_millis(200)).await;

        let mut s = new_token_secret(TEST_TOKEN_ID, "tokenSecret");
        add_signing_usage(&mut s, "true");
        let key = build_key("secrets", Some("kube-system"), &s.metadata.name);
        st.create(&key, &s).await.unwrap();
        assert!(data_becomes(&st, &new_config_map(TEST_TOKEN_ID, SIG)).await);

        st.delete(&key).await.unwrap();
        assert!(data_becomes(&st, &new_config_map("", "")).await);
        run.abort();
    }

    /// The ConfigMap's `AddFunc`.
    #[tokio::test]
    async fn run_signs_a_config_map_created_later() {
        let mut s = new_token_secret(TEST_TOKEN_ID, "tokenSecret");
        add_signing_usage(&mut s, "true");
        let (signer, st) = setup(None, &[s]).await;
        let run = tokio::spawn(Arc::new(signer).run());
        tokio::time::sleep(Duration::from_millis(200)).await;

        st.create(&cm_key(), &new_config_map("", "")).await.unwrap();
        assert!(data_becomes(&st, &new_config_map(TEST_TOKEN_ID, SIG)).await);
        run.abort();
    }

    /// The memory store, except that lists fail.
    struct FailingList(MemoryStorage);

    #[async_trait::async_trait]
    impl Storage for FailingList {
        async fn create<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
        where
            T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        {
            self.0.create(key, value).await
        }
        async fn get<T>(&self, key: &str) -> kubernetes_rs_common::Result<T>
        where
            T: serde::de::DeserializeOwned + Send + Sync,
        {
            self.0.get(key).await
        }
        async fn update<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
        where
            T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        {
            self.0.update(key, value).await
        }
        async fn update_raw(
            &self,
            key: &str,
            value: &serde_json::Value,
        ) -> kubernetes_rs_common::Result<()> {
            self.0.update_raw(key, value).await
        }
        async fn delete(&self, key: &str) -> kubernetes_rs_common::Result<()> {
            self.0.delete(key).await
        }
        async fn list<T>(&self, _prefix: &str) -> kubernetes_rs_common::Result<Vec<T>>
        where
            T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
        {
            Err(kubernetes_rs_common::Error::Internal(
                "connection refused".to_string(),
            ))
        }
        async fn watch(
            &self,
            prefix: &str,
        ) -> kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream> {
            self.0.watch(prefix).await
        }
        async fn watch_from_revision(
            &self,
            prefix: &str,
            revision: i64,
        ) -> kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream> {
            self.0.watch_from_revision(prefix, revision).await
        }
        async fn current_revision(&self) -> kubernetes_rs_common::Result<i64> {
            self.0.current_revision().await
        }
        async fn is_revision_compacted(&self, revision: i64) -> kubernetes_rs_common::Result<bool> {
            self.0.is_revision_compacted(revision).await
        }
    }

    /// A failed Secret list is not "no tokens": the signatures stay.
    #[tokio::test]
    async fn a_failed_secret_list_keeps_the_signatures() {
        let st = Arc::new(FailingList(MemoryStorage::new()));
        let signed = new_config_map(TEST_TOKEN_ID, SIG);
        st.create(&cm_key(), &signed).await.unwrap();
        assert!(!Signer::new(st.clone()).sign_config_map(Utc::now()).await);
        let stored: ConfigMap = st.get(&cm_key()).await.unwrap();
        assert_eq!(stored.data, signed.data);
    }
}
