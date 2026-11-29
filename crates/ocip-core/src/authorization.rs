//! Tenant and policy authorization for certificate identities verified by the transport.

use std::collections::HashMap;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Direction {
    Request,
    Response,
}

pub struct PrincipalConfig {
    pub uri_san: String,
    pub principal_ref: String,
    pub tenant_ref: String,
    pub grants: Vec<PolicyGrant>,
}

pub struct PolicyGrant {
    pub policy_ref: String,
    pub policy_version: String,
    pub direction: Direction,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryError {
    InvalidPrincipal,
    InvalidPolicy,
    DuplicateIdentity,
    DuplicatePolicyGrant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthorizationError {
    Unauthenticated,
    PermissionDenied,
}

struct Principal {
    principal_ref: String,
    tenant_ref: String,
    grants: HashMap<Direction, HashMap<String, String>>,
}

/// Immutable mapping from a configured URI SAN to one tenant and its grants.
pub struct AuthorizationRegistry {
    principals: HashMap<String, Principal>,
}

impl AuthorizationRegistry {
    pub fn new(entries: impl IntoIterator<Item = PrincipalConfig>) -> Result<Self, RegistryError> {
        let mut principals = HashMap::new();
        for entry in entries {
            if entry.uri_san.is_empty()
                || !entry.uri_san.bytes().all(|byte| byte.is_ascii_graphic())
                || entry.principal_ref.is_empty()
                || entry.tenant_ref.is_empty()
            {
                return Err(RegistryError::InvalidPrincipal);
            }

            let mut grants: HashMap<Direction, HashMap<String, String>> = HashMap::new();
            for grant in entry.grants {
                if grant.policy_ref.is_empty() || grant.policy_version.is_empty() {
                    return Err(RegistryError::InvalidPolicy);
                }

                let policies = grants.entry(grant.direction).or_default();
                if policies
                    .insert(grant.policy_ref, grant.policy_version)
                    .is_some()
                {
                    return Err(RegistryError::DuplicatePolicyGrant);
                }
            }

            let principal = Principal {
                principal_ref: entry.principal_ref,
                tenant_ref: entry.tenant_ref,
                grants,
            };
            if principals.insert(entry.uri_san, principal).is_some() {
                return Err(RegistryError::DuplicateIdentity);
            }
        }
        Ok(Self { principals })
    }

    /// The transport supplies all URI SANs from the verified leaf certificate.
    /// A missing certificate, a parse failure or an unverified peer must be rejected
    /// by the transport before calling this function.
    pub fn authenticate_verified_peer(
        &self,
        uri_sans: &[&str],
    ) -> Result<AuthenticatedPrincipal<'_>, AuthorizationError> {
        let [uri_san] = uri_sans else {
            return Err(AuthorizationError::Unauthenticated);
        };

        let principal = self
            .principals
            .get(*uri_san)
            .ok_or(AuthorizationError::Unauthenticated)?;
        Ok(AuthenticatedPrincipal { principal })
    }
}

pub struct AuthenticatedPrincipal<'a> {
    principal: &'a Principal,
}

impl<'a> AuthenticatedPrincipal<'a> {
    pub fn authorize(
        &self,
        policy_ref: &str,
        direction: Direction,
    ) -> Result<AuthorizedPolicy<'a>, AuthorizationError> {
        let principal = self.principal;
        let (policy_ref, policy_version) = principal
            .grants
            .get(&direction)
            .and_then(|policies| policies.get_key_value(policy_ref))
            .ok_or(AuthorizationError::PermissionDenied)?;

        Ok(AuthorizedPolicy {
            principal_ref: &principal.principal_ref,
            tenant_ref: &principal.tenant_ref,
            policy_ref,
            policy_version,
            direction,
        })
    }
}

/// Server-selected identifiers from the same immutable authorization snapshot.
#[derive(Clone, Copy)]
pub struct AuthorizedPolicy<'a> {
    principal_ref: &'a str,
    tenant_ref: &'a str,
    policy_ref: &'a str,
    policy_version: &'a str,
    direction: Direction,
}

impl<'a> AuthorizedPolicy<'a> {
    pub fn principal_ref(self) -> &'a str {
        self.principal_ref
    }

    pub fn tenant_ref(self) -> &'a str {
        self.tenant_ref
    }

    pub fn policy_ref(self) -> &'a str {
        self.policy_ref
    }

    pub fn policy_version(self) -> &'a str {
        self.policy_version
    }

    pub fn direction(self) -> Direction {
        self.direction
    }
}
