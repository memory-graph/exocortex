//! R18-11: `hint_visible` decides whether a ring entry's title may surface
//! to a submitting producer (R12). The narrowing is pinned here, at the
//! function that owns it, because the integration suite cannot produce the
//! one row the old grouping section described: a scope-less Project row
//! cannot be written through any validator-backed path since R-T11b (the
//! label is refused without its scope), and the ring is filled only from
//! validated commits — a row seeded straight into storage never enters it.

use super::*;
use exocortex_kernel::{Embedding, EmbeddingModel, MemoryContext, Visibility};

fn entry(
    visibility: Visibility,
    project: Option<&str>,
    team: Option<&str>,
    user: Option<&str>,
) -> RecentEmbedding {
    RecentEmbedding {
        org: "org".into(),
        id: exocortex_kernel::MemoryId::new_v7(),
        memory_type: 3,
        title: "Fixed the connection pool in src/pool.rs".into(),
        content_exact: String::new(),
        visibility,
        project_id: project.map(Into::into),
        team_id: team.map(Into::into),
        user_id: user.map(Into::into),
        embedding: Embedding {
            model: EmbeddingModel {
                name: "fake-deterministic".into(),
                version: "1".into(),
            },
            vector: vec![0.0],
        },
    }
}

/// The submitting producer's scope, as the draft carries it.
fn submitter(project: Option<&str>, team: Option<&str>, user: Option<&str>) -> MemoryContext {
    MemoryContext {
        timestamp: chrono::Utc::now(),
        project_id: project.map(Into::into),
        project_path: None,
        team_id: team.map(Into::into),
        tenant_id: Some("org".into()),
        session_id: None,
        user_id: user.map(Into::into),
        created_by: None,
        files_involved: Default::default(),
        languages: Default::default(),
        frameworks: Default::default(),
        technologies: Default::default(),
        git_commit: None,
        git_branch: None,
        working_directory: None,
        entities: Default::default(),
        additional_metadata: serde_json::Value::Null,
    }
}

/// A scope-less Project row — a legacy row written before R-T11b — is
/// unreadable by every principal, so its title hints nobody: not a
/// producer in "any" project, not one with no project, not even an
/// administrator-shaped submitter. The same holds for a scope-less Team
/// row and an author-less Private row.
#[test]
fn a_scope_less_scoped_row_hints_nobody() {
    for (visibility, scope) in [
        (Visibility::Project, "project"),
        (Visibility::Team, "team"),
        (Visibility::Private, "author"),
    ] {
        let legacy = entry(visibility, None, None, None);
        for draft in [
            submitter(Some("p"), Some("t"), Some("alice")),
            submitter(None, None, None),
            submitter(Some(""), Some(""), Some("")),
        ] {
            assert!(
                !hint_visible(&legacy, &draft),
                "a {visibility:?} row with no {scope} must not hint {:?}",
                draft.user_id
            );
        }
    }
}

/// A scoped row hints inside its scope only — the narrowing the deleted
/// grouping section meant to pin, read from the submitting draft's own
/// scope (the submitter's scope proxy).
#[test]
fn a_scoped_row_hints_inside_its_scope_only() {
    let project_row = entry(Visibility::Project, Some("pa"), None, None);
    assert!(hint_visible(
        &project_row,
        &submitter(Some("pa"), None, None)
    ));
    assert!(!hint_visible(
        &project_row,
        &submitter(Some("pb"), None, None)
    ));
    assert!(!hint_visible(&project_row, &submitter(None, None, None)));

    let team_row = entry(Visibility::Team, None, Some("ta"), None);
    assert!(hint_visible(&team_row, &submitter(None, Some("ta"), None)));
    assert!(!hint_visible(&team_row, &submitter(None, Some("tb"), None)));

    let private_row = entry(Visibility::Private, None, None, Some("alice"));
    assert!(hint_visible(
        &private_row,
        &submitter(None, None, Some("alice"))
    ));
    assert!(!hint_visible(
        &private_row,
        &submitter(None, None, Some("bob"))
    ));

    assert!(hint_visible(
        &entry(Visibility::Org, None, None, None),
        &submitter(None, None, None)
    ));
}
