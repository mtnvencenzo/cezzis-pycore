"""Provider specific URLs and claim handling for the supported OAuth providers."""

from typing import Any, Literal

OAuthProvider = Literal["auth0", "zitadel"]

PROVIDER_AUTH0: OAuthProvider = "auth0"
PROVIDER_ZITADEL: OAuthProvider = "zitadel"
SUPPORTED_PROVIDERS = (PROVIDER_AUTH0, PROVIDER_ZITADEL)

# Zitadel has no `audience` request parameter. The audience is requested with a scope that carries the project id.
ZITADEL_AUDIENCE_SCOPE = "urn:zitadel:iam:org:project:id:{project_id}:aud"
# Asks Zitadel to put the role claim(s) for every requested audience project into the token.
ZITADEL_ROLES_SCOPE = "urn:zitadel:iam:org:projects:roles"

_ZITADEL_ROLES_CLAIM = "urn:zitadel:iam:org:project:roles"
_ZITADEL_PROJECT_CLAIM_PREFIX = "urn:zitadel:iam:org:project:"
_ZITADEL_ROLES_CLAIM_SUFFIX = ":roles"


def normalize_provider(provider: str | None) -> OAuthProvider:
    """Return a supported provider name, defaulting to auth0 when none is given."""
    value = (provider or PROVIDER_AUTH0).strip().lower()
    if value == PROVIDER_AUTH0:
        return PROVIDER_AUTH0
    if value == PROVIDER_ZITADEL:
        return PROVIDER_ZITADEL
    raise ValueError(f"Unsupported OAuth provider '{provider}'. Supported providers: {', '.join(SUPPORTED_PROVIDERS)}")


def base_url(domain: str) -> str:
    """Build the base URL for an OAuth domain.

    A bare host (``login.example.com``) is assumed to be https. A value that already has a scheme
    (``http://localhost:8080``) is used as is, which allows a plain http identity provider for local development.
    """
    value = domain.strip().rstrip("/")
    if value.startswith(("http://", "https://")):
        return value
    return f"https://{value}"


def jwks_url(domain: str, provider: str | None = PROVIDER_AUTH0) -> str:
    """URL of the JSON Web Key Set used to verify token signatures."""
    if normalize_provider(provider) == PROVIDER_ZITADEL:
        return f"{base_url(domain)}/oauth/v2/keys"
    return f"{base_url(domain)}/.well-known/jwks.json"


def token_url(domain: str, provider: str | None = PROVIDER_AUTH0) -> str:
    """URL of the token endpoint."""
    if normalize_provider(provider) == PROVIDER_ZITADEL:
        return f"{base_url(domain)}/oauth/v2/token"
    return f"{base_url(domain)}/oauth/token"


def authorization_url(domain: str, audience: str, provider: str | None = PROVIDER_AUTH0) -> str:
    """URL of the authorization endpoint."""
    if normalize_provider(provider) == PROVIDER_ZITADEL:
        return f"{base_url(domain)}/oauth/v2/authorize"
    return f"{base_url(domain)}/authorize?audience={audience}"


def zitadel_audience_scope(project_id: str) -> str:
    """The scope that adds a Zitadel project id to a token's audience."""
    return ZITADEL_AUDIENCE_SCOPE.format(project_id=project_id)


def extract_permissions(payload: dict[str, Any]) -> set[str]:
    """Collect everything in a token that grants a permission.

    This is the union of:
    - the ``scope`` claim (space separated string or a list) and ``scp``,
    - the ``permissions`` array (Auth0 RBAC),
    - the role keys of Zitadel's role claims, ``urn:zitadel:iam:org:project:roles`` and
      ``urn:zitadel:iam:org:project:{projectId}:roles``. Each is an object keyed by role key.

    Zitadel role keys can keep the names of the Auth0 scopes they replace, so callers can keep checking the same names.
    """
    permissions: set[str] = set()

    for claim in ("scope", "scp"):
        value = payload.get(claim)
        if isinstance(value, str):
            permissions.update(value.split())
        elif isinstance(value, list):
            permissions.update(str(item) for item in value)

    declared = payload.get("permissions")
    if isinstance(declared, list):
        permissions.update(str(item) for item in declared)

    for name, value in payload.items():
        if not isinstance(name, str):
            continue
        is_roles_claim = name == _ZITADEL_ROLES_CLAIM or (
            name.startswith(_ZITADEL_PROJECT_CLAIM_PREFIX) and name.endswith(_ZITADEL_ROLES_CLAIM_SUFFIX)
        )
        if not is_roles_claim:
            continue
        if isinstance(value, dict):
            permissions.update(str(role) for role in value)
        elif isinstance(value, list):
            permissions.update(str(role) for role in value)

    return permissions
