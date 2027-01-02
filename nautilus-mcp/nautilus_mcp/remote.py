# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Run Streamable HTTP over TLS with an external OAuth authorization server.
"""

import argparse
import tomllib
from pathlib import Path
from urllib.parse import urlsplit

import jwt
import uvicorn
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key
from mcp.server.auth.provider import AccessToken
from mcp.server.auth.settings import AuthSettings
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import AnyHttpUrl
from pydantic import BaseModel
from pydantic import ConfigDict

from nautilus_mcp.discovery import INSTRUCTIONS
from nautilus_mcp.jobs import Queue
from nautilus_mcp.server import Catalog
from nautilus_mcp.server import ServerSources
from nautilus_mcp.server import register
from nautilus_mcp.snapshots import sandbox_data


class Settings(BaseModel):
    """
    Configure HTTPS and a fixed reader allowlist.
    """

    model_config = ConfigDict(extra="forbid")
    issuer: str
    resource: str
    public_key: Path
    certificate: Path
    private_key: Path
    catalog: Path
    parquet: Path | None = None
    reference_catalog: Path | None = None
    catalog_writers: set[str] = set()
    catalog_staging: Path | None = None
    repair_delay_ns: int | None = None
    sandbox_data_token_file: Path | None = None
    sandbox_accounts: Path | None = None
    sandbox_admin: Path | None = None
    archives: Path | None = None
    recovery: Path | None = None
    settlements: Path | None = None
    order_logs: Path | None = None
    trade_cache: Path | None = None
    broker_reports: Path | None = None
    production_accounts: Path | None = None
    bind: str = "127.0.0.1"
    readers: set[str]
    researchers: set[str] = set()
    paper_control: Path | None = None
    paper_operators: set[str] = set()
    jobs: Path | None = None
    job_archives: dict[str, Path] = {}
    native_image: str | None = None
    replay_images: frozenset[str] = frozenset()
    dataset: str | None = None


class Verifier:
    """
    Verify signed access tokens against a locally pinned issuer key.
    """

    def __init__(self, settings: Settings) -> None:
        """
        Load the operator-selected verification key.
        """
        self.settings = settings
        key = load_pem_public_key(settings.public_key.read_bytes())
        if not isinstance(key, RSAPublicKey):
            raise TypeError("Expected RSA verification key")
        self.key = key

    async def verify_token(self, token: str) -> AccessToken | None:
        """
        Accept only scoped, audience-bound access tokens for configured readers.
        """
        try:
            claims = jwt.decode(
                token,
                self.key,
                algorithms=["RS256"],
                issuer=self.settings.issuer,
                audience=self.settings.resource,
                options={"require": ["exp", "iat", "sub", "client_id", "scope"]},
            )

            if jwt.get_unverified_header(token).get("typ") != "at+jwt":
                return None

            if not all(
                isinstance(claims[k], str) and claims[k] for k in ("scope", "client_id", "sub")
            ):
                return None

            if claims["sub"] not in self.settings.readers or "read" not in claims["scope"].split():
                return None

            scopes = ["read"]
            if claims["sub"] in self.settings.researchers and "research" in claims["scope"].split():
                scopes.append("research")

            if (
                claims["sub"] in self.settings.catalog_writers
                and "catalog_write" in claims["scope"].split()
            ):
                scopes.append("catalog_write")

            for scope, source in [
                ("production_accounts", self.settings.production_accounts),
                ("reports", self.settings.broker_reports),
                ("archive", self.settings.archives),
                ("recovery", self.settings.recovery),
                ("accounts", self.settings.sandbox_accounts),
                ("sandbox_admin", self.settings.sandbox_admin),
            ]:
                if source and scope in claims["scope"].split():
                    scopes.append(scope)

            if (
                self.settings.paper_control
                and claims["sub"] in self.settings.paper_operators
                and {"strategy", "paper"} <= set(claims["scope"].split())
            ):
                scopes.extend(["strategy", "paper"])

            return AccessToken(
                token=token,
                client_id=claims["client_id"],
                subject=claims["sub"],
                scopes=scopes,
                expires_at=claims["exp"],
                resource=self.settings.resource,
                claims={"iss": self.settings.issuer},
            )
        except (jwt.InvalidTokenError, ValueError, TypeError, OverflowError):
            return None


def build_server(settings: Settings) -> FastMCP:
    """
    Configure a stateless MCP transport with optional persistent research jobs.
    """
    resource = urlsplit(settings.resource)
    for url in (resource, urlsplit(settings.issuer)):
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
        ):
            raise ValueError("Expected HTTPS issuer and resource URLs")

    if resource.path != "/mcp":
        raise ValueError("Resource path must be /mcp")

    server = FastMCP(
        "nautilus-mcp",
        instructions=INSTRUCTIONS,
        stateless_http=True,
        json_response=True,
        token_verifier=Verifier(settings),
        auth=AuthSettings(
            issuer_url=AnyHttpUrl(settings.issuer),
            resource_server_url=AnyHttpUrl(settings.resource),
            validate_token_resource=True,
            required_scopes=["read"],
        ),
        transport_security=TransportSecuritySettings(
            allowed_hosts=[resource.netloc],
            allowed_origins=[f"https://{resource.netloc}"],
        ),
    )

    if not settings.catalog_writers <= settings.readers:
        raise ValueError("Catalog writers must be configured readers")

    if (settings.paper_control or settings.paper_operators) and not (
        settings.paper_control
        and settings.paper_operators
        and settings.paper_operators <= settings.readers
    ):
        raise ValueError("Expected paper_control and paper_operators included in readers")

    queue = None

    if (
        settings.jobs
        or settings.job_archives
        or settings.native_image
        or settings.replay_images
        or settings.dataset
        or settings.researchers
        or settings.reference_catalog
    ):
        if not (
            settings.jobs
            and settings.dataset
            and settings.researchers
            and settings.researchers <= settings.readers
        ):
            raise ValueError("Expected jobs, dataset and researchers included in readers")

        queue = Queue(
            settings.jobs,
            settings.dataset,
            native_image=settings.native_image,
            replay_images=settings.replay_images,
            reference_catalog=settings.reference_catalog,
            job_archives=settings.job_archives,
        )
    register(
        server,
        Catalog(settings.catalog),
        settings.parquet,
        queue=queue,
        sandbox=ServerSources(
            sandbox_data(settings.sandbox_data_token_file),
            settings.sandbox_accounts,
            settings.paper_control,
            settings.archives,
            stream_token_file=settings.sandbox_data_token_file,
            settlements=settings.settlements,
            order_logs=settings.order_logs,
            trade_cache=settings.trade_cache,
            broker_reports=settings.broker_reports,
            production_accounts=settings.production_accounts,
            sandbox_admin=settings.sandbox_admin,
            recovery=settings.recovery,
            catalog_write=bool(settings.catalog_writers),
            catalog_staging=settings.catalog_staging,
            repair_delay_ns=settings.repair_delay_ns,
        ),
    )
    return server


def main() -> None:
    """
    Start TLS with the operator-selected server configuration.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("settings", type=Path)
    settings = Settings.model_validate(tomllib.loads(parser.parse_args().settings.read_text()))
    server = build_server(settings)
    uvicorn.run(
        server.streamable_http_app(),
        host=settings.bind,
        port=urlsplit(settings.resource).port or 443,
        ssl_certfile=str(settings.certificate),
        ssl_keyfile=str(settings.private_key),
        proxy_headers=False,
        access_log=False,
    )


if __name__ == "__main__":
    main()
