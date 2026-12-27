"""scripts/release.py: which tags publish, which move `latest`, which are refused, and
the files a release page carries."""

import importlib.util
import io
import json
import re
import subprocess
import sys
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("release", ROOT / "scripts" / "release.py")
assert spec is not None and spec.loader is not None
release = importlib.util.module_from_spec(spec)
sys.modules["release"] = release  # dataclasses looks its module up here
spec.loader.exec_module(release)


def plan(tag, *, on_main=True, released=(), image_exists=False):
    return release.plan(tag, on_main=on_main, released=released, image_exists=image_exists)


@pytest.mark.parametrize(
    "tag",
    [
        "v1-final",
        "v2-plan-archive-2026-10",
        "v2.0",
        "v2.0.0.1",
        "2.0.0",
        "v2.0.0-rc",
        "v2.0.0-rc1",
        "v2.0.0-beta.1",
        "v2.0.0-rc.1-hotfix",
        "v02.0.0",
        "v2.0.0\n",
    ],
)
def test_other_tags_make_no_release(tag):
    assert release.parse(tag) is None
    with pytest.raises(release.Refused):
        plan(tag)


def test_a_full_release_from_main_moves_latest():
    made = plan("v2.0.0")
    assert (made.version, made.prerelease, made.latest, made.previous) == (
        "2.0.0",
        False,
        True,
        None,
    )


def test_a_full_release_off_main_is_refused():
    with pytest.raises(release.Refused, match="not on main"):
        plan("v2.0.0", on_main=False)


@pytest.mark.parametrize("on_main", [True, False])
def test_a_pre_release_is_made_from_any_branch_and_never_moves_latest(on_main):
    made = plan("v2.0.0-rc.1", on_main=on_main)
    assert (made.version, made.prerelease, made.latest) == ("2.0.0-rc.1", True, False)


def test_latest_stays_with_the_newest_full_release():
    released = ["v2.0.0", "v2.1.0", "v3.0.0-rc.1"]
    assert plan("v2.0.1", released=released).latest is False
    assert plan("v2.2.0", released=released).latest is True
    assert plan("v2.10.0", released=["v2.9.0"]).latest is True


@pytest.mark.parametrize(
    ("released", "image_exists"), [(["v2.0.0"], False), ([], True), (["v2.0.0"], True)]
)
def test_a_published_version_is_never_replaced(released, image_exists):
    with pytest.raises(release.Refused, match="already published"):
        plan("v2.0.0", released=released, image_exists=image_exists)


def test_the_release_before_is_full_for_a_full_release_and_any_for_a_pre_release():
    released = ["v2.0.0-rc.1", "v2.0.0", "v2.1.0-rc.2", "v2.1.0-rc.10", "v3.0.0", "v1-final"]
    assert plan("v2.1.0", released=released).previous == "v2.0.0"
    assert plan("v2.1.0-rc.11", released=released).previous == "v2.1.0-rc.10"
    assert plan("v2.0.0-rc.2", released=released).previous == "v2.0.0-rc.1"


def test_the_first_full_release_follows_its_last_pre_release():
    assert plan("v2.0.0", released=["v2.0.0-rc.2", "v2.0.0-rc.1"]).previous == "v2.0.0-rc.2"


def test_the_registry_answers_yes_or_no_and_anything_else_raises():
    def opener(status):
        def open_url(request, timeout):
            if isinstance(request, str):
                return io.BytesIO(json.dumps({"token": "anonymous"}).encode())
            assert request.full_url.endswith("/manifests/2.0.0")
            if status != 200:
                raise urllib.error.HTTPError(request.full_url, status, "", {}, None)
            return io.BytesIO()

        return open_url

    assert release.image_published("2.0.0", opener(200)) is True
    assert release.image_published("2.0.0", opener(404)) is False
    with pytest.raises(urllib.error.HTTPError):
        release.image_published("2.0.0", opener(500))


@pytest.fixture
def repository(tmp_path, monkeypatch):
    """main with one commit and a branch one commit ahead of it, which adds a migration."""
    monkeypatch.chdir(tmp_path)

    def git(*args):
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args], check=True
        )

    git("init", "-q", "-b", "main")
    git("commit", "-q", "--allow-empty", "-m", "first")
    git("tag", "-a", "v2.0.0", "-m", "on main")
    git("update-ref", "refs/remotes/origin/main", "HEAD")
    git("checkout", "-q", "-b", "feature")
    git("commit", "-q", "--allow-empty", "-m", "no schema change")
    git("tag", "v2.0.1")
    versions = tmp_path / release.MIGRATIONS
    versions.mkdir(parents=True)
    (versions / "0001_new.py").write_text("")
    git("add", ".")
    git("commit", "-q", "-m", "migration")
    git("tag", "v2.0.2")
    return tmp_path


def test_a_commit_is_on_main_only_when_main_contains_it(repository):
    assert release.is_on_main("v2.0.0") is True
    assert release.is_on_main("v2.0.1") is False


def test_the_schema_changed_when_a_migration_did(repository):
    assert release.schema_changed("v2.0.0", "v2.0.1") is False
    assert release.schema_changed("v2.0.1", "v2.0.2") is True


def test_the_plan_command_refuses_with_the_reason_and_writes_no_output(
    repository, monkeypatch, capsys
):
    output = repository / "output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setattr(release, "published_releases", lambda: [])
    monkeypatch.setattr(release, "image_published", lambda version: False)
    assert release.main(["plan", "v2.0.1"]) == 1
    assert "not on main" in capsys.readouterr().err
    assert not output.exists()
    assert release.main(["plan", "v2.0.0"]) == 0
    assert output.read_text() == "version=2.0.0\nprerelease=false\nlatest=true\nprevious=\n"


def test_the_release_compose_file_is_the_repos_without_the_build():
    source = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    made = release.release_compose(source, "2.1.0")
    assert "build:" not in made
    assert "dockerfile:" not in made
    assert "name: rocketstocks-v2\n" in made
    images = re.findall(r"^ +image: (\S+)", made, re.MULTILINE)
    assert images.count("ghcr.io/jwolf34/rocketstocks:2.1.0") == 2  # x-app and migrate
    assert "rocketstocks-v2" not in images
    # Every line but the two header ones is a line of the repo's file, image lines aside.
    kept = [line for line in made.splitlines()[2:] if "ghcr.io/" not in line]
    assert set(kept) <= set(source.splitlines())
    # Only the build blocks and the local image name are gone.
    gone = {line.strip() for line in set(source.splitlines()) - set(made.splitlines())}
    assert gone == {"build:", "context: .", "dockerfile: Dockerfile", "image: rocketstocks-v2"}


def config(**service):
    app = {"image": "ghcr.io/jwolf34/rocketstocks:2.1.0", **service}
    database = {"image": "timescale/timescaledb:x", "volumes": [{"type": "volume"}]}
    return {"name": "rocketstocks-v2", "services": {"timescaledb": database, "bot": app}}


def test_a_compose_file_that_needs_nothing_from_the_repo_passes():
    assert release.compose_problems(config(), "2.1.0") == []


@pytest.mark.parametrize(
    ("changed", "problem"),
    [
        (config(build={"context": "."}), "build step"),
        (config(image="rocketstocks-v2"), "bot runs"),
        (config(volumes=[{"type": "bind", "source": "/repo/x"}]), "from the host"),
        ({**config(), "name": "other"}, "project name"),
        ({**config(), "secrets": {"key": {}}}, "secrets"),
    ],
)
def test_a_compose_file_that_needs_the_repo_is_refused(changed, problem):
    (found,) = release.compose_problems(changed, "2.1.0")
    assert problem in found


@pytest.mark.parametrize(
    ("previous", "changed", "statement"),
    [
        (None, False, "no earlier release to compare with"),
        ("v2.0.0", True, "changed since v2.0.0.**"),
        ("v2.0.0", False, "unchanged since v2.0.0"),
    ],
)
def test_the_notes_say_whether_the_schema_changed(previous, changed, statement):
    assert statement in release.release_notes("2.1.0", previous, changed)
