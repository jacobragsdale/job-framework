"""What a run reads from where it runs: the `JOB_FRAMEWORK_*` settings, the environments file's section
(`FI_ENVIRONMENTS` names the file, else the repo's `environments.toml`, else a registered bundled default;
`FI_ENVIRONMENT` names the section), and the snapshot root, in this order: given, `JOB_FRAMEWORK_SNAPSHOT_ROOT`, the
section's `snapshot_root`, then the repo's `snapshots/`."""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated

from fi_core import environments
from fi_core.meta import SnapshotMode
from fi_core.storage import Root
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

ENVIRONMENTS_FILE = "environments.toml"
DEV = "dev"
"""The section a `--fixture` run reads when `FI_ENVIRONMENT` names none."""


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="JOB_FRAMEWORK_", extra="ignore", frozen=True)

    snapshot_root: str | None = None
    """Where runs save their snapshots, and where `replay`, `show` and `regress` find them: a path or a URL."""
    snapshot_mode: SnapshotMode | None = None
    """When a run keeps its Parquet frames, unless `--snapshot-mode` says: `on_failure` when unset."""
    git_sha: str | None = None
    """The job repo's commit, which the image sets and every run records."""
    image: str | None = None
    """The container image reference, which CI or deployment sets and every run records."""
    load_deadline_s: Annotated[float, Field(gt=0)] | None = None
    """Maximum wall-clock seconds a whole input load may take; past it, the run fails as unavailable (exit 4)."""


def read_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """`Settings` read from `environ` when supplied, else from `os.environ`; blank values count as unset."""
    upper = {key.upper(): value for key, value in (os.environ if environ is None else environ).items()}
    values = {name: raw if (raw := upper.get(f"JOB_FRAMEWORK_{name.upper()}")) is not None and raw.strip() else None for name in Settings.model_fields}
    return Settings.model_validate(values)


def load_env(repo: Path, *, env_file: str | Path | None = None, environ: Mapping[str, str] | None = None, required: bool = False) -> dict[str, str]:
    """Load `.env` (or `env_file`) under `environ` (default `os.environ`, which always wins) without mutating `os.environ`."""
    merged, _ = environments.load_env_file(env_file, base_dir=repo, environ=environ, required=required)
    return merged


def read_environment(repo: Path, *, default: str | None = None, environ: Mapping[str, str] | None = None) -> environments.Environment | None:
    """The environments file's section the process names, else `default`; None where no file or no section is named."""
    location, section = environments.resolve_environment_selector(environ=environ)
    if location is None:
        location = str(repo / ENVIRONMENTS_FILE) if (repo / ENVIRONMENTS_FILE).exists() else environments.discover_default_location()
    if section is None and location is None:
        return None  # a --fixture run in a repo without an environments file: it reads files alone
    section = section or default
    if section is None:
        return None
    if location is None:
        msg = f"FI_ENVIRONMENT is {section!r}, and there is no environments file: add {repo / ENVIRONMENTS_FILE}, or set FI_ENVIRONMENTS"
        raise LookupError(msg)
    return environments.read(location, section, relative_to=repo, environ=environ)


def snapshot_root(repo: Path, environment: environments.Environment | None, *, explicit: str | None = None, environ: Mapping[str, str] | None = None) -> Root:
    """Where the run saves its snapshot; a relative path is the repo's."""
    configured = read_settings(environ).snapshot_root
    fallback = str(repo / "snapshots")
    if environment is not None:
        found = environment.resolved_snapshot_root(explicit=explicit, env_var_value=configured, fallback=fallback, environ=environ) or fallback
    else:
        found = next((value for value in (explicit, configured) if value is not None and value.strip()), fallback)
    return Root.at(found if "://" in found or Path(found).is_absolute() else repo / found)
