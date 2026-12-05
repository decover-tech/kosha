"""Hosted ``kosha-mcp``: an OAuth 2.1 protected resource (#624).

``kosha-mcp --transport http --auth oauth`` serves many tenants from one
stateless process, so any replica can answer any request:

- ``/.well-known/oauth-protected-resource`` (RFC 9728) names the
  authorization server (``https://app.getkosha.dev``); a request without a
  valid token gets ``401`` with ``WWW-Authenticate`` pointing at it.
- Access tokens are JWTs, verified against the issuer's JWKS: signature,
  ``iss``, ``aud``, ``exp`` and a ``grant`` claim. Scopes come from
  ``scope`` (space-separated) or ``scp``.
- The ``grant`` is swapped for that grant's tenant API key at the account
  service (``POST <grant-exchange-url>`` ``{"grant": ...}`` with
  ``Authorization: Bearer $KOSHA_MCP_INTERNAL_TOKEN``, answering
  ``{"api_key": ..., "tenant": ...}``, or 404/410 for an unknown or revoked
  grant). Keys are cached in memory only, for five minutes.
- Each tool call builds its own Kosha client from that key.
- Verification is async end to end: the JWKS and the grant exchange are
  fetched with ``httpx`` on the event loop (both cached for five minutes),
  and the signature check itself is microseconds of CPU, so no request
  waits on a worker thread.

Needs the ``hosted`` extra: ``pip install 'kosha-client[hosted]'``.
"""

from __future__ import annotations

import inspect
import logging
import os
import time
import urllib.parse
from typing import Any, Awaitable, Callable

from mcp.server.auth.provider import AccessToken
from pydantic import Field

logger = logging.getLogger(__name__)

DEFAULT_ISSUER = "https://app.getkosha.dev"
DEFAULT_RESOURCE_URL = "https://mcp.getkosha.dev"
INTERNAL_TOKEN_ENV = "KOSHA_MCP_INTERNAL_TOKEN"
GRANT_CACHE_TTL_SECONDS = 300.0
# Asymmetric only: an HMAC or `none` token would need no private key to forge.
ALGORITHMS = ("RS256", "ES256", "EdDSA")


class TenantAccessToken(AccessToken):
    """A verified token plus the tenant key its grant stands for."""

    grant: str
    tenant: str | None = None
    api_key: str = Field(repr=False, exclude=True)


class GrantRevoked(Exception):
    """The account service does not know the grant (revoked or never issued)."""


def _http_client(timeout: float) -> Any:
    import httpx

    return httpx.AsyncClient(timeout=timeout)


class GrantExchange:
    """Swaps a grant id for its tenant API key, caching each answer for
    ``ttl`` seconds in this process's memory. Async: the account service
    is called with ``httpx`` on the event loop."""

    def __init__(
        self,
        url: str,
        internal_token: str,
        ttl: float = GRANT_CACHE_TTL_SECONDS,
        timeout: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.url = url
        self._token = internal_token
        self.ttl = ttl
        self.timeout = timeout
        self._clock = clock
        self._cache: dict[str, tuple[float, dict]] = {}
        self._http: Any = None

    async def key_for(self, grant: str) -> dict:
        """``{"api_key", "tenant"?}`` for ``grant``; raises ``GrantRevoked``."""
        now = self._clock()
        # No lock: there is no await between reading and writing the cache.
        hit = self._cache.get(grant)
        if hit and hit[0] > now:
            return hit[1]
        entry = await self._fetch(grant)
        self._cache[grant] = (now + self.ttl, entry)
        if len(self._cache) > 10_000:
            self._cache = {g: v for g, v in self._cache.items() if v[0] > now}
        return entry

    async def _fetch(self, grant: str) -> dict:
        if self._http is None:
            self._http = _http_client(self.timeout)
        resp = await self._http.post(
            self.url,
            json={"grant": grant},
            headers={
                "authorization": f"Bearer {self._token}",
                "accept": "application/json",
            },
        )
        if resp.status_code in (404, 410):
            raise GrantRevoked(grant)
        if resp.status_code >= 400:
            raise RuntimeError(f"grant exchange failed: HTTP {resp.status_code}")
        body = resp.json() if resp.content else {}
        key = body.get("api_key")
        if not isinstance(key, str) or not key:
            raise RuntimeError("grant exchange answered without an api_key")
        return {"api_key": key, "tenant": body.get("tenant")}


class AsyncJwks:
    """The issuer's JWK set, fetched with ``httpx`` and cached for
    ``lifespan`` seconds as a whole (per-key caching would keep trusting a
    removed key). A ``kid`` missing from the cached set refetches it once,
    as ``jwt.PyJWKClient`` does, so a rotated-in key works at once."""

    def __init__(
        self,
        url: str,
        lifespan: float = 300.0,
        timeout: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.url = url
        self.lifespan = lifespan
        self.timeout = timeout
        self._clock = clock
        self._keys: dict[str, Any] | None = None
        self._expires = 0.0
        self._http: Any = None

    async def key_for(self, token: str) -> Any:
        """The verification key for ``token``'s ``kid``."""
        import jwt

        kid = jwt.get_unverified_header(token).get("kid")
        if not kid:
            raise jwt.PyJWKClientError("token has no `kid` header")
        keys = await self._signing_keys()
        if kid not in keys:
            keys = await self._signing_keys(refresh=True)
        if kid not in keys:
            raise jwt.PyJWKClientError(f"unknown signing key {kid!r}")
        return keys[kid]

    async def _signing_keys(self, refresh: bool = False) -> dict[str, Any]:
        import jwt

        now = self._clock()
        if refresh or self._keys is None or now >= self._expires:
            if self._http is None:
                self._http = _http_client(self.timeout)
            try:
                resp = await self._http.get(self.url)
                resp.raise_for_status()
                jwk_set = jwt.PyJWKSet.from_dict(resp.json())
            except Exception as e:  # noqa: BLE001 - surfaces as a refused token
                raise jwt.PyJWKClientError(f"could not fetch the JWKS: {e}") from None
            # Signing keys only, as jwt.PyJWKClient selects them.
            self._keys = {
                k.key_id: k.key
                for k in jwk_set.keys
                if k.key_id and k.public_key_use in ("sig", None)
            }
            self._expires = now + self.lifespan
        return self._keys


class JwtGrantVerifier:
    """The MCP SDK ``TokenVerifier`` for hosted mode. ``key_resolver`` maps a
    token to its verification key and may be sync or async (default: the
    issuer's JWKS via ``AsyncJwks``)."""

    def __init__(
        self,
        issuer: str,
        audiences: list[str],
        exchange: GrantExchange,
        jwks_url: str | None = None,
        key_resolver: Callable[[str], Any | Awaitable[Any]] | None = None,
        leeway: float = 30.0,
    ) -> None:
        if key_resolver is None:
            key_resolver = AsyncJwks(jwks_url or _jwks_url(issuer)).key_for
        self.issuer = issuer
        self.audiences = list(audiences)
        self.exchange = exchange
        self._key = key_resolver
        self.leeway = leeway

    async def decode(self, token: str) -> dict:
        import jwt

        key = self._key(token)
        if inspect.isawaitable(key):
            key = await key
        # The signature check is CPU only, and microseconds for RS256/ES256.
        return jwt.decode(
            token,
            key,
            algorithms=list(ALGORITHMS),
            audience=self.audiences,
            # The metadata advertises the issuer with a trailing slash
            # (pydantic URL normalization); accept either form.
            issuer=[self.issuer.rstrip("/"), self.issuer.rstrip("/") + "/"],
            leeway=self.leeway,
            options={"require": ["exp", "iss", "aud", "grant"]},
        )

    async def verify_token(self, token: str) -> TenantAccessToken | None:
        """The token's access, or ``None`` (a 401) when it is invalid,
        expired, for another audience, or its grant is revoked."""
        import jwt

        try:
            claims = await self.decode(token)
        except (jwt.PyJWTError, ValueError) as e:
            logger.info("kosha-mcp: token refused: %s", e)
            return None
        grant = claims.get("grant")
        if not isinstance(grant, str) or not grant:
            return None
        try:
            entry = self.exchange.key_for(grant)
            if inspect.isawaitable(entry):
                entry = await entry
        except GrantRevoked:
            logger.info("kosha-mcp: grant %s is revoked", grant)
            return None
        scope = claims.get("scope")
        scopes = scope.split() if isinstance(scope, str) else list(claims.get("scp") or [])
        aud = claims.get("aud")
        return TenantAccessToken(
            token=token,
            client_id=str(claims.get("client_id") or claims.get("azp") or ""),
            scopes=scopes,
            expires_at=int(claims["exp"]),
            resource=aud if isinstance(aud, str) else next(iter(aud or []), None),
            subject=claims.get("sub"),
            claims={k: claims[k] for k in ("iss", "sub", "grant") if k in claims},
            grant=grant,
            tenant=entry.get("tenant"),
            api_key=entry["api_key"],
        )


def _jwks_url(issuer: str) -> str:
    return issuer.rstrip("/") + "/.well-known/jwks.json"


def default_audiences(resource_url: str) -> list[str]:
    """The resource URL, with and without a trailing slash, and its host."""
    base = resource_url.rstrip("/")
    host = urllib.parse.urlparse(base).netloc
    return [a for a in dict.fromkeys([base, base + "/", host]) if a]


def hosted_settings(
    issuer: str = DEFAULT_ISSUER,
    resource_url: str = DEFAULT_RESOURCE_URL,
    audiences: list[str] | None = None,
    jwks_url: str | None = None,
    grant_exchange_url: str | None = None,
    internal_token: str | None = None,
    verifier: JwtGrantVerifier | None = None,
) -> dict:
    """``FastMCP`` settings for hosted mode: auth, verifier, stateless HTTP."""
    from mcp.server.auth.settings import AuthSettings

    if verifier is None:
        internal_token = internal_token or os.environ.get(INTERNAL_TOKEN_ENV)
        if not internal_token:
            raise ValueError(f"--auth oauth needs {INTERNAL_TOKEN_ENV} for the grant exchange")
        exchange = GrantExchange(
            grant_exchange_url or issuer.rstrip("/") + "/internal/mcp/grant-key", internal_token
        )
        verifier = JwtGrantVerifier(
            issuer, audiences or default_audiences(resource_url), exchange, jwks_url
        )
    return {
        "auth": AuthSettings(
            issuer_url=issuer,
            resource_server_url=resource_url,
            required_scopes=None,
            # The verifier checks `aud` itself, against `audiences`.
            validate_token_resource=False,
        ),
        "token_verifier": verifier,
        "stateless_http": True,
        "json_response": True,
    }
