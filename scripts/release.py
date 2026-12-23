"""The rules of a release: which tags publish, what `latest` follows, what is refused,
and the files a release page carries. Standard library only, run by the release workflow.

    python scripts/release.py plan v2.1.0
    python scripts/release.py files v2.1.0 --previous v2.0.0 --out release/
    python scripts/release.py check-compose 2.1.0 < compose-config.json

`plan` prints (and appends to GITHUB_OUTPUT) what the tag makes: `version` (the image
tag), `prerelease`, `latest` and `previous` (the release the notes compare with). It
reads the published releases with `gh` and asks the registry whether the version's
image exists, and exits 1 with the reason when the tag may not be published.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

REPOSITORY = "jwolf34/rocketstocks"
IMAGE = f"ghcr.io/{REPOSITORY}"
PROJECT = "rocketstocks-v2"
MAIN = "origin/main"
# What docker-compose.yml calls the image it builds, and the one service that does not run it.
LOCAL_IMAGE = "rocketstocks-v2"
DATABASE_SERVICE = "timescaledb"
MIGRATIONS = "libs/persistence/src/rs_persistence/migrations/versions"

_NUMBER = r"(0|[1-9][0-9]*)"
_TAG = re.compile(rf"v{_NUMBER}\.{_NUMBER}\.{_NUMBER}(?:-rc\.{_NUMBER})?")


class Refused(Exception):
    """The tag may not be published; the message says why."""


@dataclass(frozen=True)
class Version:
    major: int
    minor: int
    patch: int
    rc: int | None

    @property
    def order(self) -> tuple[int, int, int, bool, int]:
        """A release candidate comes before the full release of the same number."""
        return (self.major, self.minor, self.patch, self.rc is None, self.rc or 0)


def parse(tag: str) -> Version | None:
    """The version a tag names, or None for a tag that makes no release."""
    match = _TAG.fullmatch(tag)
    if match is None:
        return None
    major, minor, patch, rc = match.groups()
    return Version(int(major), int(minor), int(patch), None if rc is None else int(rc))


@dataclass(frozen=True)
class Plan:
    version: str
    prerelease: bool
    latest: bool
    previous: str | None


def plan(tag: str, *, on_main: bool, released: Iterable[str], image_exists: bool) -> Plan:
    """What publishing `tag` makes, given the tags that already have a published release."""
    version = parse(tag)
    if version is None:
        raise Refused(f"{tag} is not vMAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH-rc.N")
    prerelease = version.rc is not None
    if not prerelease and not on_main:
        raise Refused(
            f"{tag} is a full release, but its commit is not on main; "
            f"tag a commit of main, or make a pre-release ({tag}-rc.1)"
        )
    others = {name: parsed for name in released if (parsed := parse(name)) is not None}
    if tag in others or image_exists:
        found = "a release page" if tag in others else "an image"
        raise Refused(
            f"{tag[1:]} is already published ({found} exists) and a published version is "
            "never replaced; release the next version instead"
        )
    full = [parsed for parsed in others.values() if parsed.rc is None]
    # A full release follows the full release before it (the first one, its pre-releases); a
    # pre-release, any release before it.
    earlier = [name for name, parsed in others.items() if parsed.order < version.order]
    if not prerelease:
        earlier = [name for name in earlier if others[name].rc is None] or earlier
    return Plan(
        version=tag[1:],
        prerelease=prerelease,
        latest=not prerelease and all(version.order > parsed.order for parsed in full),
        previous=max(earlier, key=lambda name: others[name].order, default=None),
    )


def release_compose(compose: str, version: str) -> str:
    """docker-compose.yml as a release ships it: the image by version and nothing to build."""
    lines = [
        f"# RocketStocks {version}. Made from the repo's docker-compose.yml when it was released.",
        "",
    ]
    build_indent: int | None = None
    for line in compose.splitlines():
        indent = len(line) - len(line.lstrip(" "))
        if build_indent is not None:
            if not line.strip() or indent > build_indent:
                continue
            build_indent = None
        if line.strip() == "build:":
            build_indent = indent
            continue
        if line.strip() == f"image: {LOCAL_IMAGE}":
            line = f"{' ' * indent}image: {IMAGE}:{version}"
        lines.append(line)
    return "\n".join(lines) + "\n"


def compose_problems(config: dict, version: str) -> list[str]:
    """What is wrong with a release's compose file, read by `docker compose config`."""
    problems = []
    if config.get("name") != PROJECT:
        problems.append(f"the project name is {config.get('name')!r}, not {PROJECT!r}")
    for key in ("configs", "secrets"):
        if config.get(key):
            problems.append(f"it has top-level {key}, which are read from files")
    for name, service in config["services"].items():
        if "build" in service:
            problems.append(f"{name} has a build step")
        if name != DATABASE_SERVICE and service.get("image") != f"{IMAGE}:{version}":
            problems.append(f"{name} runs {service.get('image')!r}, not {IMAGE}:{version}")
        for volume in service.get("volumes", []):
            if volume.get("type") != "volume":
                problems.append(f"{name} mounts {volume.get('source')!r} from the host")
    return problems


def release_notes(version: str, previous: str | None, schema_changed: bool) -> str:
    """The part of the release page written here; GitHub's generated notes follow it."""
    if previous is None:
        schema = (
            "**Database schema: no earlier release to compare with.** Treat it as changed: "
            "back up before deploying."
        )
    elif schema_changed:
        schema = (
            f"**Database schema: changed since {previous}.** Back up before deploying; "
            "rolling back means restoring that backup first."
        )
    else:
        schema = f"**Database schema: unchanged since {previous}.**"
    return (
        f"{schema}\n\n"
        f"Image: `{IMAGE}:{version}` (`linux/amd64`)\n\n"
        "Deploy `docker-compose.yml` below as a stack named "
        f"`{PROJECT}`; any other name starts with an empty database. `env.example` is the "
        "repo's `.env.example` (GitHub does not keep a leading dot) and lists the variables.\n"
    )


def image_published(version: str, opener: Callable = urllib.request.urlopen) -> bool:
    """Whether the registry already holds the version's image. The package is public, so this
    needs no credential; any answer but yes or no raises, so that nothing is replaced."""
    url = f"https://ghcr.io/token?scope=repository:{REPOSITORY}:pull"
    with opener(url, timeout=30) as response:
        token = json.load(response)["token"]
    request = urllib.request.Request(
        f"https://ghcr.io/v2/{REPOSITORY}/manifests/{version}",
        method="HEAD",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.oci.image.index.v1+json, "
            "application/vnd.oci.image.manifest.v1+json, "
            "application/vnd.docker.distribution.manifest.list.v2+json, "
            "application/vnd.docker.distribution.manifest.v2+json",
        },
    )
    try:
        with opener(request, timeout=30):
            return True
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return False
        raise


def _git_says(*args: str) -> bool:
    """The yes (0) or no (1) a git question answers with; anything else is a failure."""
    status = subprocess.run(["git", *args], stdout=subprocess.DEVNULL).returncode
    if status not in (0, 1):
        raise RuntimeError(f"git {' '.join(args)} failed with status {status}")
    return status == 0


def is_on_main(tag: str) -> bool:
    return _git_says("merge-base", "--is-ancestor", f"{tag}^{{commit}}", MAIN)


def schema_changed(previous: str, tag: str) -> bool:
    return not _git_says("diff", "--quiet", previous, tag, "--", MIGRATIONS)


def published_releases() -> list[str]:
    out = subprocess.run(
        ["gh", "release", "list", "--limit", "1000", "--json", "tagName,isDraft"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [release["tagName"] for release in json.loads(out) if not release["isDraft"]]


def _plan_command(tag: str) -> None:
    # Nothing is looked up for a tag that names no version: plan refuses it on the name.
    named = parse(tag) is not None
    made = plan(
        tag,
        on_main=named and is_on_main(tag),
        released=published_releases() if named else [],
        image_exists=named and image_published(tag[1:]),
    )
    outputs = (
        f"version={made.version}\n"
        f"prerelease={str(made.prerelease).lower()}\n"
        f"latest={str(made.latest).lower()}\n"
        f"previous={made.previous or ''}\n"
    )
    print(outputs, end="")
    if output_file := os.environ.get("GITHUB_OUTPUT"):
        with open(output_file, "a", encoding="utf-8") as handle:
            handle.write(outputs)


def _files_command(tag: str, previous: str | None, out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    version = tag[1:]
    compose = release_compose(Path("docker-compose.yml").read_text(encoding="utf-8"), version)
    (out / "docker-compose.yml").write_text(compose, encoding="utf-8", newline="\n")
    shutil.copyfile(".env.example", out / "env.example")
    changed = previous is not None and schema_changed(previous, tag)
    (out / "notes.md").write_text(
        release_notes(version, previous, changed), encoding="utf-8", newline="\n"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("plan").add_argument("tag")
    files = commands.add_parser("files")
    files.add_argument("tag")
    files.add_argument("--previous", default="")
    files.add_argument("--out", type=Path, required=True)
    commands.add_parser("check-compose").add_argument("version")
    args = parser.parse_args(argv)

    if args.command == "plan":
        try:
            _plan_command(args.tag)
        except Refused as refused:
            print(f"::error::{refused}", file=sys.stderr)
            return 1
    elif args.command == "files":
        _files_command(args.tag, args.previous or None, args.out)
    else:
        problems = compose_problems(json.load(sys.stdin), args.version)
        for problem in problems:
            print(f"::error::release compose file: {problem}", file=sys.stderr)
        return 1 if problems else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
