from typing import Any, Literal

from cezzis_oauth.oauth_provider import (
    PROVIDER_AUTH0,
    PROVIDER_ZITADEL,
    ZITADEL_ROLES_SCOPE,
    authorization_url,
    normalize_provider,
    token_url,
    zitadel_audience_scope,
)


def generate_openapi_oauth2_scheme(
    name: str,
    client_id: str,
    domain: str,
    audience: str,
    scopes: dict[str, str] | None = None,
    pkce: str | None = None,
    credentials_location: Literal["header", "body"] | None = None,
    provider: str | None = PROVIDER_AUTH0,
) -> dict[str, dict[str, Any]]:
    """
    Generate OpenAPI OAuth2 scheme definition.

    ``provider`` defaults to ``auth0``. For ``zitadel`` the audience is the target API's project id and is requested
    through a scope, so the audience and roles scopes are added to the scopes the docs UI asks for.

    Returns:
        A dictionary representing the OpenAPI OAuth2 scheme.
    """
    provider = normalize_provider(provider)
    scopes = dict(scopes) if scopes else {}

    if provider == PROVIDER_ZITADEL:
        scopes.setdefault("openid", "Sign in")
        if audience:
            scopes.setdefault(zitadel_audience_scope(audience), "Access this API")
        scopes.setdefault(ZITADEL_ROLES_SCOPE, "Include roles in the token")

    return {
        name: {
            "type": "oauth2",
            "flows": {
                "authorizationCode": {
                    "authorizationUrl": authorization_url(domain, audience, provider),
                    "tokenUrl": token_url(domain, provider),
                    "scopes": scopes,
                    "x-usePkce": pkce,
                    "x-scalar-client-id": client_id or "",
                    "x-scalar-credentials-location": credentials_location or "body",
                    "x-defaultClientId": client_id or "",
                }
            },
        }
    }
