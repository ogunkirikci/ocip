use ocip_core::authorization::{
    AuthorizationError, AuthorizationRegistry, Direction, PolicyGrant, PrincipalConfig,
    RegistryError,
};

const CLIENT_A: &str = "urn:ocip:test:a";
const CLIENT_B: &str = "urn:ocip:test:b";

fn principal(uri_san: &str, tenant: &str, grants: Vec<PolicyGrant>) -> PrincipalConfig {
    PrincipalConfig {
        uri_san: uri_san.into(),
        principal_ref: format!("principal-{tenant}"),
        tenant_ref: tenant.into(),
        grants,
    }
}

fn grant(policy_ref: &str, version: &str, direction: Direction) -> PolicyGrant {
    PolicyGrant {
        policy_ref: policy_ref.into(),
        policy_version: version.into(),
        direction,
    }
}

fn registry() -> AuthorizationRegistry {
    AuthorizationRegistry::new([
        principal(
            CLIENT_A,
            "a",
            vec![
                grant("shared", "a-1", Direction::Request),
                grant("shared", "a-2", Direction::Response),
            ],
        ),
        principal(
            CLIENT_B,
            "b",
            vec![
                grant("shared", "b-1", Direction::Request),
                grant("private-b", "b-2", Direction::Response),
            ],
        ),
    ])
    .unwrap()
}

#[test]
fn selects_tenant_and_policy_version_from_registry() {
    let registry = registry();
    let a = registry.authenticate_verified_peer(&[CLIENT_A]).unwrap();
    let b = registry.authenticate_verified_peer(&[CLIENT_B]).unwrap();

    let a_policy = a.authorize("shared", Direction::Request).unwrap();
    assert_eq!(a_policy.principal_ref(), "principal-a");
    assert_eq!(a_policy.tenant_ref(), "a");
    assert_eq!(a_policy.policy_ref(), "shared");
    assert_eq!(a_policy.policy_version(), "a-1");
    assert_eq!(a_policy.direction(), Direction::Request);

    let b_policy = b.authorize("shared", Direction::Request).unwrap();
    assert_eq!(b_policy.tenant_ref(), "b");
    assert_eq!(b_policy.policy_version(), "b-1");
}

#[test]
fn denies_other_tenants_and_ungranted_directions() {
    let registry = registry();
    let a = registry.authenticate_verified_peer(&[CLIENT_A]).unwrap();
    let b = registry.authenticate_verified_peer(&[CLIENT_B]).unwrap();

    assert_eq!(
        a.authorize("private-b", Direction::Response).err(),
        Some(AuthorizationError::PermissionDenied)
    );
    assert_eq!(
        b.authorize("private-b", Direction::Request).err(),
        Some(AuthorizationError::PermissionDenied)
    );
    assert_eq!(
        a.authorize("shared", Direction::Response)
            .unwrap()
            .policy_version(),
        "a-2"
    );
}

#[test]
fn rejects_missing_ambiguous_or_unknown_uri_san() {
    let registry = registry();
    let candidates: [&[&str]; 7] = [
        &[],
        &[CLIENT_A, CLIENT_B],
        &[CLIENT_A, CLIENT_A],
        &[CLIENT_A, "urn:ocip:test:unknown"],
        &["urn:ocip:test:unknown"],
        &["URN:ocip:test:a"],
        &[""],
    ];
    for sans in candidates {
        assert_eq!(
            registry.authenticate_verified_peer(sans).err(),
            Some(AuthorizationError::Unauthenticated)
        );
    }
}

#[test]
fn exact_policy_matching_has_no_fallback() {
    let registry = registry();
    let a = registry.authenticate_verified_peer(&[CLIENT_A]).unwrap();
    for policy in ["", "SHARED", "shared ", "*"] {
        assert_eq!(
            a.authorize(policy, Direction::Request).err(),
            Some(AuthorizationError::PermissionDenied)
        );
    }
}

#[test]
fn rejects_duplicate_identities_and_duplicate_grants() {
    assert_eq!(
        AuthorizationRegistry::new([
            principal(CLIENT_A, "a", vec![]),
            principal(CLIENT_A, "b", vec![]),
        ])
        .err(),
        Some(RegistryError::DuplicateIdentity)
    );
    assert_eq!(
        AuthorizationRegistry::new([principal(
            CLIENT_A,
            "a",
            vec![
                grant("shared", "a-1", Direction::Request),
                grant("shared", "a-2", Direction::Request),
            ],
        )])
        .err(),
        Some(RegistryError::DuplicatePolicyGrant)
    );
}

#[test]
fn rejects_incomplete_registry_configuration() {
    for entry in [
        principal("", "a", vec![]),
        principal("urn:ocip:test:a\n", "a", vec![]),
        principal(CLIENT_A, "", vec![]),
    ] {
        assert_eq!(
            AuthorizationRegistry::new([entry]).err(),
            Some(RegistryError::InvalidPrincipal)
        );
    }
    assert_eq!(
        AuthorizationRegistry::new([principal(
            CLIENT_A,
            "a",
            vec![grant("shared", "", Direction::Request)],
        )])
        .err(),
        Some(RegistryError::InvalidPolicy)
    );
}
