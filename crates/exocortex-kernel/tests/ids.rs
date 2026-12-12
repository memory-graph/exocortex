//! R-T18a identity derivation from external coordinates (B8): raw
//! `table_uuid` bytes, never a lossy string.

use exocortex_kernel::MemoryId;

/// Two distinct 16-byte UUIDs that are BOTH invalid UTF-8 and normalize to
/// the identical `from_utf8_lossy` string MUST derive distinct ids. On the
/// pre-B8 implementation both hashed the same replacement-char string and
/// collided — silently overwriting one table's memory with another's.
#[test]
fn lossy_colliding_uuids_derive_distinct_ids() {
    // 0xff runs are invalid UTF-8; both lossy-convert to the same
    // "\u{FFFD}\u{FFFD}..." string of equal length.
    let a = [
        0xffu8, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff,
        0xfe,
    ];
    let b = [
        0xfeu8, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe, 0xff, 0xfe,
        0xff,
    ];

    // Guard the fixture: the two UUIDs must be distinct raw bytes but
    // identical under from_utf8_lossy (the B8 collision shape).
    assert_ne!(a, b);
    assert_eq!(
        String::from_utf8_lossy(&a),
        String::from_utf8_lossy(&b),
        "fixture must exhibit the lossy-collision shape"
    );

    let id_a = MemoryId::from_external("org", "iceberg://cat/db/t1", &a, b"row-1", 1);
    let id_b = MemoryId::from_external("org", "iceberg://cat/db/t1", &b, b"row-1", 1);
    assert_ne!(id_a, id_b, "distinct UUIDs must never collide (B8)");
}

/// Determinism and fork axes survive the raw-bytes change.
#[test]
fn external_identity_determinism_and_forks() {
    let uuid = [7u8; 16];
    let a1 = MemoryId::from_external("org", "s://x", &uuid, b"pk", 1);
    let a2 = MemoryId::from_external("org", "s://x", &uuid, b"pk", 1);
    assert_eq!(a1, a2, "same coordinates -> same id");

    assert_ne!(
        MemoryId::from_external("org", "s://x", &uuid, b"pk", 2),
        a1,
        "mapping_version bump forks identity"
    );
    assert_ne!(
        MemoryId::from_external("org", "s://x", &uuid, b"pk2", 1),
        a1,
        "logical_pk forks identity"
    );
    assert_ne!(
        MemoryId::from_external("org2", "s://x", &uuid, b"pk", 1),
        a1,
        "org forks identity"
    );
}

#[test]
fn external_identity_length_framing_blocks_cross_org_separator_collisions() {
    let uuid = [3u8; 16];
    let first = MemoryId::from_external("a", "b\u{1e}c", &uuid, b"pk", 1);
    let second = MemoryId::from_external("a\u{1e}b", "c", &uuid, b"pk", 1);
    assert_ne!(
        first, second,
        "distinct org/source coordinates must not share a hash preimage"
    );
}

/// §23.29 property sweep: layout coordinates are deliberately absent from
/// the identity API. Varying path/offset/timestamp-shaped distractors cannot
/// affect an id, while the one schema-evolution coordinate does.
#[test]
fn external_identity_is_layout_immune_property() {
    for seed in 0u16..512 {
        let mut uuid = [0u8; 16];
        uuid[..2].copy_from_slice(&seed.to_be_bytes());
        uuid[2..].copy_from_slice(&blake3::hash(&seed.to_be_bytes()).as_bytes()[..14]);
        let logical_pk = blake3::hash(&[seed as u8, (seed >> 8) as u8]);

        let baseline = MemoryId::from_external(
            "org",
            "iceberg://catalog/db/table",
            &uuid,
            logical_pk.as_bytes(),
            7,
        );
        for (_path, _offset, _timestamp) in [
            (format!("data/{seed}.parquet"), seed as u64, seed as i64),
            (
                format!("compacted/{seed}/part-0"),
                u64::MAX - seed as u64,
                -(seed as i64),
            ),
        ] {
            assert_eq!(
                baseline,
                MemoryId::from_external(
                    "org",
                    "iceberg://catalog/db/table",
                    &uuid,
                    logical_pk.as_bytes(),
                    7,
                ),
                "layout-only values must not enter external identity"
            );
        }
        assert_ne!(
            baseline,
            MemoryId::from_external(
                "org",
                "iceberg://catalog/db/table",
                &uuid,
                logical_pk.as_bytes(),
                8,
            ),
            "mapping-version changes deliberately fork identity"
        );
    }
}

#[test]
fn hex_identity_roundtrip_rejects_non_canonical_forms() {
    let id = MemoryId::new_v7();
    let hex = id.to_hex();
    assert_eq!(hex.len(), 32);
    assert_eq!(MemoryId::parse_hex(&hex), Some(id));
    assert_eq!(MemoryId::parse_hex(&hex.to_uppercase()), Some(id));
    assert_eq!(MemoryId::parse_hex(""), None);
    assert_eq!(MemoryId::parse_hex(&hex[..31]), None);
    assert_eq!(MemoryId::parse_hex(&format!("{hex}00")), None);
    let mut corrupted = hex.clone().into_bytes();
    corrupted[0] = b'z';
    assert_eq!(
        MemoryId::parse_hex(std::str::from_utf8(&corrupted).unwrap()),
        None
    );
}

/// D13: external-identity entity ids are deterministic, source- and
/// name-independent, and cannot collide with the name-based space.
#[test]
fn external_entity_identity_is_deterministic_and_domain_separated() {
    use exocortex_kernel::EntityId;
    let a = EntityId::from_external("org", b"table-hex", b"row-1");
    let b = EntityId::from_external("org", b"table-hex", b"row-1");
    assert_eq!(a, b, "same external coordinates converge");
    assert_ne!(
        a,
        EntityId::from_external("org", b"table-hex", b"row-2"),
        "a different row diverges"
    );
    assert_ne!(
        a,
        EntityId::from_external("org", b"other-table", b"row-1"),
        "a different table diverges"
    );
    assert_ne!(
        a,
        EntityId::from_external("other-org", b"table-hex", b"row-1"),
        "org scoping holds"
    );
    // Length-prefixed preimage: (t, p) pairs cannot blur across the
    // boundary the way plain concatenation would.
    assert_ne!(
        EntityId::from_external("org", b"ab", b"c"),
        EntityId::from_external("org", b"a", b"bc")
    );
    // Domain separation from the name-based space.
    assert_ne!(a, EntityId::from_parts("org", 0, "row-1"));
    // mapping_version deliberately does NOT fork the join point — the
    // row is the same row (documented contract; callers never pass it).
}

/// D82: a write-back commit's at-most-once key is its content. The same
/// rows in the same order converge; another row, count or order diverges;
/// and a run never shares an identity with one of its own rows.
#[test]
fn relationship_run_identity_is_content_and_order_sensitive() {
    use exocortex_kernel::{kinds, MemoryId, RelationshipId};
    let a = RelationshipId::derive(MemoryId([1; 16]), kinds::SOLVES, MemoryId([2; 16]), None);
    let b = RelationshipId::derive(MemoryId([3; 16]), kinds::SOLVES, MemoryId([4; 16]), None);

    assert_eq!(
        RelationshipId::derive_run(&[a, b]),
        RelationshipId::derive_run(&[a, b]),
        "the same rows converge"
    );
    assert_ne!(
        RelationshipId::derive_run(&[a, b]),
        RelationshipId::derive_run(&[b, a]),
        "order forks identity"
    );
    assert_ne!(
        RelationshipId::derive_run(&[a, b]),
        RelationshipId::derive_run(&[a]),
        "count forks identity"
    );
    assert_ne!(
        RelationshipId::derive_run(&[a, b]),
        RelationshipId::derive_run(&[a, a]),
        "content forks identity"
    );
    assert_ne!(
        RelationshipId::derive_run(&[a]),
        a,
        "a one-row run is not the row's own id"
    );
    assert_eq!(a.to_hex().len(), 32);
    assert_eq!(a.to_hex(), RelationshipId(a.0).to_hex());
}
