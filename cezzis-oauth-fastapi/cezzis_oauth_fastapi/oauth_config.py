from typing import Protocol


class OAuthConfig(Protocol):
    """Protocol defining required OAuth configuration properties.

    A config may also have a ``provider`` attribute (``auth0`` or ``zitadel``). Configs without one use ``auth0``.
    """

    domain: str
    audience: str
    algorithms: list[str]
    issuer: str
