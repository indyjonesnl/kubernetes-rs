//! The corrupt object errors and LIST error aggregators of the etcd3 store
//! (`staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go:131-146`,
//! `corrupt_obj_deleter.go`, release-1.35).

use kubernetes_rs_common::api_errors::new_internal_error;
use kubernetes_rs_common::feature_gates::gate_enabled;
use kubernetes_rs_common::types::{Status, StatusCause, StatusDetails};
use kubernetes_rs_common::Error;

/// `corruptObjErrAggregatorFactory(100)` (store.go:167-169).
const MAX_CORRUPT_OBJECT_ERRORS: usize = 100;

/// The `AllowUnsafeMalformedObjectDeletion` gate.
pub fn unsafe_deletion_enabled() -> bool {
    gate_enabled("AllowUnsafeMalformedObjectDeletion").unwrap_or(false)
}

tokio::task_local! {
    static IGNORE_STORE_READ_ERROR: ();
}

/// `storage.DeleteOptions{IgnoreStoreReadError: true}`: every delete `delete`
/// makes skips reading the stored value, as `store.Delete`'s
/// `skipTransformDecode` does (etcd3/store.go:354-358). Only the unsafe delete
/// of a corrupt object (`corrupt_obj_deleter.go`) sets it; any other delete
/// of an unreadable value fails and leaves it in place.
pub async fn ignoring_store_read_error<F: std::future::Future>(delete: F) -> F::Output {
    IGNORE_STORE_READ_ERROR.scope((), delete).await
}

/// Whether the current delete runs under [`ignoring_store_read_error`].
#[cfg(any(feature = "sqlite", feature = "redis"))]
pub(crate) fn store_read_error_ignored() -> bool {
    IGNORE_STORE_READ_ERROR.try_with(|()| ()).is_ok()
}

/// `StorageError.Error()` of `NewCorruptObjError` (storage/errors.go).
fn corrupt_message(key: &str, corruption: Corruption, err: &Error) -> String {
    let inner = match corruption {
        Corruption::Untransformable => {
            format!("data from the storage is not transformable revision=0: {err}")
        }
        Corruption::Undecodable(revision) => {
            format!("object not decodable revision={revision}: {err}")
        }
    };
    format!(
        "StorageError: corrupt object, Code: 7, Key: {key}, ResourceVersion: 0, \
         AdditionalErrorMsg: {inner}"
    )
}

/// The error of a GET that cannot read the value at `key`. With the gate on it
/// is a corrupt object error (`corruptObjectDeleter.Get`), rendered as the
/// internal error `InterpretGetError` makes of it
/// (storage/errors/storage.go); otherwise `err` itself.
pub fn get_error(key: &str, corruption: Corruption, err: Error) -> Error {
    if !unsafe_deletion_enabled() {
        return err;
    }
    new_internal_error(&corrupt_message(key, corruption, &err))
}

/// `storage.IsCorruptObject` (storage/errors.go:158-171).
pub fn is_corrupt_object(err: &Error) -> bool {
    matches!(err, Error::Status(s)
        if s.message.as_deref().is_some_and(|m| m.contains("StorageError: corrupt object")))
}

/// `ListErrorAggregator`: what a LIST does with a value it cannot read.
#[doc(hidden)]
pub struct ListErrorAggregator {
    /// `None` is `abortOnFirstError`.
    max_count: Option<usize>,
    causes: Vec<StatusCause>,
}

/// The two `corruptObjectError` types (corrupt_obj_deleter.go).
#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum Corruption {
    /// `TransformFromStorage` failed; carries no revision.
    Untransformable,
    /// The value at this `mod_revision` is not a decodable object.
    Undecodable(i64),
}

impl ListErrorAggregator {
    pub fn abort_on_first_error() -> Self {
        Self {
            max_count: None,
            causes: Vec::new(),
        }
    }

    pub fn corrupt_objects(max_count: usize) -> Self {
        Self {
            max_count: Some(max_count),
            causes: Vec::new(),
        }
    }

    /// `listErrAggrFactory` as `New` picks it (store.go:166-169).
    pub fn from_feature_gates() -> Self {
        if unsafe_deletion_enabled() {
            Self::corrupt_objects(MAX_CORRUPT_OBJECT_ERRORS)
        } else {
            Self::abort_on_first_error()
        }
    }

    /// `Aggregate`: `Err` aborts the LIST with that error, `Ok` goes on with
    /// the next value. `resource_key` is the `/registry/...` key prefix the
    /// group and resource of the Status come from.
    pub fn aggregate(
        &mut self,
        resource_key: &str,
        key: &str,
        corruption: Corruption,
        err: Error,
    ) -> Result<(), Error> {
        let Some(max_count) = self.max_count else {
            return Err(err);
        };
        if self.causes.len() >= max_count {
            // The `errTooMany` sentinel: there are more.
            self.causes.push(StatusCause {
                reason: Some("FieldValueTooMany".to_string()),
                message: Some("too many errors, the list is truncated".to_string()),
                field: None,
            });
            return Err(self.status_error(resource_key));
        }
        self.causes.push(StatusCause {
            reason: Some("UnexpectedServerResponse".to_string()),
            message: Some(corrupt_message(key, corruption, &err)),
            field: Some(key.to_string()),
        });
        Ok(())
    }

    pub fn has_errors(&self) -> bool {
        !self.causes.is_empty()
    }

    /// `Err()` once every value has been read.
    pub fn finish(&self, resource_key: &str) -> Result<(), Error> {
        if self.has_errors() {
            return Err(self.status_error(resource_key));
        }
        Ok(())
    }

    /// `aggregatedStorageError.NewAPIStatusError`.
    fn status_error(&self, resource_key: &str) -> Error {
        let (group, resource) =
            crate::transform::group_resource_of_key(resource_key).unwrap_or_default();
        // "?" marks a key of no API group resource.
        let group = if group == "?" { String::new() } else { group };
        let qualified = if group.is_empty() {
            resource.clone()
        } else {
            format!("{resource}.{group}")
        };
        Error::Status(Box::new(Status::failure_with_details(
            format!("failed to read one or more {qualified} from the storage"),
            "StorageReadError",
            500,
            StatusDetails {
                name: Some("list".to_string()),
                group: Some(group).filter(|g| !g.is_empty()),
                kind: Some(resource),
                uid: None,
                causes: Some(self.causes.clone()),
                retry_after_seconds: None,
            },
        )))
    }
}
