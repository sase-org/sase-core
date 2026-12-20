//! Git object-sharing policy for managed SASE workspaces.
//!
//! Python observes filesystems, Git, and host settings. This module decides
//! clone admission, lender eligibility, protected-store identity, and
//! whole-store retirement, and reuses [`plan_git_object_sharing`] for
//! alternate ownership and mutation.

mod admission;
mod identity;
mod lender;
mod paths;
mod plan;
mod policy_wire;
mod retirement;

pub use admission::decide_clone_admission;
pub use identity::git_object_store_key;
pub use lender::decide_git_object_lender;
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
    CloneAdmissionRequestWire, GitObjectLenderCandidateWire,
    GitObjectLenderDecisionWire, GitObjectLenderRequestWire,
    GitObjectSharingPolicyError, GitObjectStoreKeyDecisionWire,
    GitObjectStoreKeyRequestWire, GitObjectStoreRetirementDecisionWire,
    GitObjectStoreRetirementRequestWire,
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
    GIT_OBJECT_STORE_RETIREMENT_IDLE_DAYS,
};
pub use retirement::decide_git_object_store_retirement;
