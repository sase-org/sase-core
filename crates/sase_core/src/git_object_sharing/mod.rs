//! Git object-sharing policy for managed SASE workspaces.
//!
//! Python observes filesystems, Git, and host settings. This module decides
//! clone admission, mirror identity and eviction, and alternate ownership
//! and mutation for existing object sharing.

mod admission;
mod eviction;
mod identity;
mod plan;
mod policy_wire;

pub use admission::decide_clone_admission;
pub use eviction::decide_git_mirror_eviction;
pub use identity::git_object_store_key;
pub use plan::{
    plan_git_object_sharing, GitObjectSharingError,
    GitObjectSharingPlanRequestWire, GitObjectSharingPlanWire,
    GIT_OBJECT_SHARING_ACTION_DELETE, GIT_OBJECT_SHARING_ACTION_FAIL,
    GIT_OBJECT_SHARING_ACTION_NONE, GIT_OBJECT_SHARING_ACTION_WRITE,
    GIT_OBJECT_SHARING_CONTEXT_EXISTING_REUSE,
    GIT_OBJECT_SHARING_CONTEXT_MAINTENANCE_COMPACT,
    GIT_OBJECT_SHARING_CONTEXT_MAINTENANCE_DISSOCIATE,
    GIT_OBJECT_SHARING_CONTEXT_MAINTENANCE_REPAIR,
    GIT_OBJECT_SHARING_CONTEXT_NEW_CHECKOUT,
    GIT_OBJECT_SHARING_WIRE_SCHEMA_VERSION,
};
pub use policy_wire::{
    CloneAdmissionDecisionWire, CloneAdmissionFilesystemWire,
    CloneAdmissionRequestWire, GitMirrorEntryWire,
    GitMirrorEvictionDecisionWire, GitMirrorEvictionRequestWire,
    GitMirrorEvictionResultWire, GitObjectSharingPolicyError,
    GitObjectStoreKeyDecisionWire, GitObjectStoreKeyRequestWire,
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
};
