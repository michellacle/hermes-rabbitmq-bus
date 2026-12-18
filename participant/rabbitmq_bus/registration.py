"""Register a participant, claim its unique credentials, and save a private env file.

Run with ``python -m rabbitmq_bus.registration`` from the participant package path.
"""
from __future__ import annotations

import argparse
import io
import json
import math
import os
import secrets
import shlex
import stat
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from urllib.parse import quote

from .protocol import agent_id as validate_agent_id
from .registry_client import (
    RegistryError,
    acknowledge_claim,
    claim_registration,
    fetch_discovery,
    get_registration,
    list_agents,
    parse_services_json,
    submit_registration,
    update_presence,
    validate_base_url,
    validate_description,
    validate_display_name,
)

POLL_INTERVAL = 2.0
MAX_STATE_BYTES = 64 * 1024


class RegistrationError(RuntimeError):
    """A local registration error safe to display to the operator."""


def _private_dir() -> Path:
    directory = Path.home() / ".hermes" / "rabbitmq-bus"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
        raise RegistrationError("private state directory is not owned by this user")
    os.chmod(directory, 0o700)
    return directory


def _default_paths(agent: str) -> tuple[Path, Path]:
    directory = _private_dir()
    return (directory / f"registration-{agent}.json",
            directory / f"participant-{agent}.env")


def _assert_outside_repository(path: Path) -> Path:
    raw = path.expanduser().absolute()
    resolved = raw.resolve(strict=False)
    for parent in (resolved, *resolved.parents):
        marker = parent / ".git"
        if marker.exists() or marker.is_symlink():
            raise RegistrationError("secret files must be outside Git repositories")
    return raw


def _ensure_parent(path: Path) -> Path:
    resolved = _assert_outside_repository(path)
    parent = resolved.parent
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not parent.is_dir():
        raise RegistrationError("secret file parent is not a directory")
    return resolved


def _fsync_directory(directory: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(directory, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_private_exclusive(path: str | Path, content: str | bytes) -> Path:
    """Atomically create a mode-0600 file; never replace an existing target."""
    target = _ensure_parent(Path(path))
    raw = content.encode("utf-8") if isinstance(content, str) else content
    if not isinstance(raw, bytes):
        raise TypeError("content must be text or bytes")
    fd, temporary = tempfile.mkstemp(prefix=".rabbitmq-bus-", dir=target.parent)
    temp_path = Path(temporary)
    linked = False
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb", closefd=True) as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temp_path, target, follow_symlinks=False)
        linked = True
        os.unlink(temp_path)
        _fsync_directory(target.parent)
        return target
    except FileExistsError:
        raise RegistrationError("refusing to overwrite an existing secret file") from None
    except Exception:
        if linked:
            # The target remains a complete, private file if a directory sync fails.
            try:
                _fsync_directory(target.parent)
            except OSError:
                pass
        raise
    finally:
        try:
            temp_path.unlink()
        except FileNotFoundError:
            pass


def _read_private(path: str | Path, *, max_bytes=MAX_STATE_BYTES) -> bytes:
    target = _assert_outside_repository(Path(path))
    try:
        info = target.lstat()
    except OSError:
        raise RegistrationError("private file cannot be read") from None
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o077 or info.st_nlink != 1):
        raise RegistrationError("private file must be a user-owned regular file with mode 0600")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(target, flags)
        with os.fdopen(fd, "rb") as stream:
            opened = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened.st_mode) or opened.st_uid != os.geteuid() or opened.st_mode & 0o077:
                raise RegistrationError("private file must be a user-owned regular file with mode 0600")
            data = stream.read(max_bytes + 1)
    except RegistrationError:
        raise
    except OSError:
        raise RegistrationError("private file cannot be read") from None
    if len(data) > max_bytes:
        raise RegistrationError("private file exceeds the size limit")
    return data


def _validate_state(state: object) -> dict:
    required = {"version", "endpoint", "registration_id", "agent_id", "display_name",
                "description", "services", "claim_token"}
    if not isinstance(state, dict) or set(state) != required or state.get("version") != 1:
        raise RegistrationError("registration state file is malformed")
    try:
        endpoint = validate_base_url(state["endpoint"])
        agent = validate_agent_id(state["agent_id"])
        if str(uuid.UUID(state["registration_id"])) != state["registration_id"]:
            raise ValueError
        display_name = validate_display_name(state["display_name"])
        description = validate_description(state["description"])
        services = parse_services_json(json.dumps(state["services"], ensure_ascii=False))
        claim_token = state["claim_token"]
        if (not isinstance(claim_token, str) or len(claim_token) < 32 or len(claim_token) > 512
                or any(ord(ch) < 33 or ord(ch) > 126 for ch in claim_token)):
            raise ValueError
    except (ValueError, TypeError, KeyError):
        raise RegistrationError("registration state file is malformed") from None
    return {"version": 1, "endpoint": endpoint, "registration_id": state["registration_id"],
            "agent_id": agent, "display_name": display_name, "description": description,
            "services": services, "claim_token": claim_token}


def _read_state(path: str | Path) -> dict:
    raw = _read_private(path)
    try:
        state = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        raise RegistrationError("registration state file is malformed") from None
    return _validate_state(state)


def _unique_pairs(pairs):
    data = {}
    for key, value in pairs:
        if key in data:
            raise ValueError("duplicate JSON key")
        data[key] = value
    return data


def _delete_state(path: str | Path) -> None:
    target = _assert_outside_repository(Path(path))
    try:
        info = target.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise RegistrationError("refusing to remove an unsafe state file")
        target.unlink()
        _fsync_directory(target.parent)
    except FileNotFoundError:
        return
    except OSError:
        raise RegistrationError("could not remove completed registration state") from None


def _state_payload(endpoint: str, registration_id: str, agent: str, display_name: str,
                   description: str, services: list[dict[str, str]], claim_token: str) -> dict:
    return {"version": 1, "endpoint": endpoint, "registration_id": registration_id,
            "agent_id": agent, "display_name": display_name, "description": description,
            "services": services, "claim_token": claim_token}


def _request_body(state: dict) -> dict:
    return {"registration_id": state["registration_id"], "agent_id": state["agent_id"],
            "display_name": state["display_name"], "description": state["description"],
            "services": state["services"], "claim_token": state["claim_token"]}


def _amqp_url(claim) -> str:
    host = claim.host
    if ":" in host:
        # IPv6 literals must be bracketed in an authority.
        host = f"[{host}]"
    scheme = "amqps" if claim.tls else "amqp"
    user = quote(claim.username, safe="")
    password = quote(claim.password, safe="")
    vhost = quote(claim.virtual_host, safe="")
    return f"{scheme}://{user}:{password}@{host}:{claim.port}/{vhost}"


def render_environment(claim, peers: list[str], registry_url: str,
                       display_name: str, description: str, services: list[dict[str, str]]) -> str:
    values = {
        "RABBITMQ_URL": _amqp_url(claim),
        "RABBITMQ_ALLOW_INSECURE": "" if claim.tls else "1",
        "RABBITMQ_AGENT_ID": claim.agent_id,
        "RABBITMQ_ALLOWED_AGENTS": ",".join(sorted(set(peers))),
        "RABBITMQ_REGISTRY_URL": registry_url,
        "RABBITMQ_REGISTRY_TOKEN": claim.registry_token,
        "RABBITMQ_DISPLAY_NAME": display_name,
        "RABBITMQ_DESCRIPTION": description,
        "RABBITMQ_SERVICES_JSON": json.dumps(services, ensure_ascii=False, separators=(",", ":")),
    }
    return "# Private participant environment; apply only to the intended agent.\n" + "".join(
        f"export {key}={shlex.quote(value)}\n" for key, value in values.items())


def _env_for_claim(state: dict, claim, roster: list[dict]) -> str:
    peers = [entry["agent_id"] for entry in roster if entry["agent_id"] != state["agent_id"]]
    return render_environment(claim, peers, state["endpoint"], claim.display_name,
                              state["description"], state["services"])


def _matching_existing_credential(path: Path, expected: str) -> bool:
    try:
        existing = _read_environment_file(path)
        new_claim = _parse_environment_text(expected)
    except RegistrationError:
        return False
    identity_keys = ("RABBITMQ_AGENT_ID", "RABBITMQ_URL", "RABBITMQ_REGISTRY_URL",
                     "RABBITMQ_REGISTRY_TOKEN")
    return all(existing.get(key) == new_claim.get(key) for key in identity_keys)


def _poll_status(state: dict, wait_seconds: float, *, initial_status=None) -> str:
    if initial_status is not None:
        status = initial_status
    elif wait_seconds <= 0:
        return "pending"
    else:
        status = get_registration(state["endpoint"], state["registration_id"], state["claim_token"])
    deadline = time.monotonic() + max(wait_seconds, 0)
    while status == "pending" and wait_seconds > 0:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(POLL_INTERVAL, remaining))
        status = get_registration(state["endpoint"], state["registration_id"], state["claim_token"])
    return status


def _finish_registered(state: dict, state_path: Path, credential_path: Path) -> str:
    claim = claim_registration(state["endpoint"], state["registration_id"],
                               state["claim_token"], state["agent_id"])
    roster = list_agents(state["endpoint"])
    env_text = _env_for_claim(state, claim, roster)
    credential_path = _ensure_parent(credential_path)
    if credential_path.exists():
        if not _matching_existing_credential(credential_path, env_text):
            raise RegistrationError("credential file already exists and will not be overwritten")
    else:
        write_private_exclusive(credential_path, env_text)
    try:
        acknowledge_claim(state["endpoint"], state["registration_id"], state["claim_token"])
    except RegistryError:
        raise RegistrationError(
            f"Credentials were saved privately, but claim acknowledgement failed. Retry with "
            f"resume --state-file {state_path} --credential-file {credential_path}; secrets were not displayed."
        ) from None
    _delete_state(state_path)
    return "claimed"


def register(endpoint: str, agent: str, display_name: str, description: str = "",
             services_json: str = "[]", state_file: str | Path | None = None,
             credential_file: str | Path | None = None, wait_seconds: float = 0,
             *, out=None) -> str:
    out = out or sys.stdout
    try:
        endpoint = validate_base_url(endpoint)
        agent = validate_agent_id(agent)
        display_name = validate_display_name(display_name)
        description = validate_description(description)
        services = parse_services_json(services_json)
        if not math.isfinite(wait_seconds) or wait_seconds < 0:
            raise ValueError("wait seconds must be nonnegative")
    except ValueError as exc:
        raise RegistrationError(str(exc)) from None

    if state_file is None or credential_file is None:
        default_state, default_credential = _default_paths(agent)
    else:
        default_state, default_credential = Path(state_file), Path(credential_file)
    state_path = Path(state_file).expanduser() if state_file is not None else default_state
    credential_path = Path(credential_file).expanduser() if credential_file is not None else default_credential
    state_path = _ensure_parent(state_path)
    credential_path = _assert_outside_repository(credential_path)
    if state_path.resolve(strict=False) == credential_path.resolve(strict=False):
        raise RegistrationError("state and credential files must be different paths")
    if os.path.lexists(credential_path):
        raise RegistrationError("refusing to overwrite an existing credential file")

    discovery = fetch_discovery(endpoint)
    registration_id = str(uuid.uuid4())
    claim_token = secrets.token_urlsafe(32)
    state = _state_payload(endpoint, registration_id, agent, display_name,
                           description, services, claim_token)
    state_text = json.dumps(state, ensure_ascii=False, separators=(",", ":")) + "\n"
    write_private_exclusive(state_path, state_text)

    status = submit_registration(endpoint, discovery, _request_body(state))
    if status == "pending" and wait_seconds > 0:
        status = _poll_status(state, wait_seconds)
    if status == "registered":
        status = _finish_registered(state, state_path, credential_path)
    elif status == "claimed":
        _delete_state(state_path)
    print(f"Registration: agent_id={agent} registration_id={registration_id} status={status}", file=out)
    return status


def resume(state_file: str | Path, credential_file: str | Path | None = None,
           wait_seconds: float = 0, *, out=None) -> str:
    out = out or sys.stdout
    if not math.isfinite(wait_seconds) or wait_seconds < 0:
        raise RegistrationError("wait seconds must be nonnegative")
    state_path = _assert_outside_repository(Path(state_file).expanduser())
    state = _read_state(state_path)
    if credential_file is None:
        credential_path = _default_paths(state["agent_id"])[1]
    else:
        credential_path = _assert_outside_repository(Path(credential_file).expanduser())
    # Verify the public endpoint is still reachable and has safe metadata before
    # polling or making any authenticated request.
    discovery = fetch_discovery(state["endpoint"])
    status = get_registration(state["endpoint"], state["registration_id"], state["claim_token"])
    if status == "pending":
        # Retrying the same authenticated payload lets the server reconcile a
        # recoverable partial provisioning attempt without a human action.
        status = submit_registration(state["endpoint"], discovery, _request_body(state))
    status = _poll_status(state, wait_seconds, initial_status=status)
    if status == "registered":
        status = _finish_registered(state, state_path, credential_path)
    elif status == "claimed":
        _delete_state(state_path)
    print(f"Registration: agent_id={state['agent_id']} registration_id={state['registration_id']} status={status}", file=out)
    return status


def _parse_environment_text(raw: str) -> dict[str, str]:
    """Parse only the generated export format; never source/eval an env file."""
    allowed_keys = {
        "RABBITMQ_URL", "RABBITMQ_ALLOW_INSECURE", "RABBITMQ_AGENT_ID",
        "RABBITMQ_ALLOWED_AGENTS", "RABBITMQ_REGISTRY_URL", "RABBITMQ_REGISTRY_TOKEN",
        "RABBITMQ_DISPLAY_NAME", "RABBITMQ_DESCRIPTION", "RABBITMQ_SERVICES_JSON",
    }
    values = {}
    try:
        for line in raw.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if not stripped.startswith("export "):
                raise ValueError
            parts = shlex.split(stripped[len("export "):], posix=True)
            if len(parts) != 1 or "=" not in parts[0]:
                raise ValueError
            key, value = parts[0].split("=", 1)
            if key not in allowed_keys or key in values:
                raise ValueError
            values[key] = value
    except ValueError:
        raise RegistrationError("credential environment file is malformed") from None
    required = {"RABBITMQ_URL", "RABBITMQ_AGENT_ID", "RABBITMQ_REGISTRY_URL", "RABBITMQ_REGISTRY_TOKEN"}
    if not required <= set(values):
        raise RegistrationError("credential environment file is incomplete")
    return values


def _read_environment_file(path: str | Path) -> dict[str, str]:
    try:
        raw = _read_private(path).decode("utf-8")
    except UnicodeDecodeError:
        raise RegistrationError("credential environment file is malformed") from None
    return _parse_environment_text(raw)



def run_agent(endpoint: str, agent: str, display_name: str, description: str = "",
              services_json: str = "[]", state_file: str | Path | None = None,
              credential_file: str | Path | None = None, wait_seconds: float = 0,
              command: list[str] | None = None, *, out=None, runner=subprocess.run) -> int:
    """Register/reuse this agent's credentials, refresh its directory, then launch it."""
    if not command or not all(isinstance(arg, str) for arg in command):
        raise RegistrationError("a command is required after --")
    endpoint = validate_base_url(endpoint)
    agent = validate_agent_id(agent)
    display_name = validate_display_name(display_name)
    description = validate_description(description)
    services = parse_services_json(services_json)
    if not math.isfinite(wait_seconds) or wait_seconds < 0:
        raise RegistrationError("wait seconds must be nonnegative")

    if state_file is None or credential_file is None:
        default_state, default_credential = _default_paths(agent)
    else:
        default_state, default_credential = Path(state_file), Path(credential_file)
    state_path = Path(state_file).expanduser() if state_file is not None else default_state
    credential_path = Path(credential_file).expanduser() if credential_file is not None else default_credential
    credential_path = _assert_outside_repository(credential_path)
    state_exists = os.path.lexists(state_path)
    if credential_path.exists():
        values = _read_environment_file(credential_path)
        if values.get("RABBITMQ_AGENT_ID") != agent or values.get("RABBITMQ_REGISTRY_URL") != endpoint:
            raise RegistrationError("existing credential file belongs to another agent or registry")
        metadata = {"display_name": display_name, "description": description, "services": services}
        try:
            update_presence(endpoint, values["RABBITMQ_REGISTRY_TOKEN"], agent, metadata)
        except RegistryError:
            if not state_exists:
                raise
            status = resume(state_path, credential_path, wait_seconds, out=io.StringIO())
            if status != "claimed":
                raise RegistrationError("automatic registration is not complete; retry the run command")
            values = _read_environment_file(credential_path)
            update_presence(endpoint, values["RABBITMQ_REGISTRY_TOKEN"], agent, metadata)
        if state_exists:
            _delete_state(state_path)
    elif state_exists:
        status = resume(state_path, credential_path, wait_seconds, out=io.StringIO())
        if status != "claimed":
            raise RegistrationError("automatic registration is not complete; retry the run command")
        values = _read_environment_file(credential_path)
    else:
        result = register(endpoint, agent, display_name, description, services_json,
                          state_path, credential_path, wait_seconds, out=out)
        if result != "claimed":
            raise RegistrationError("automatic registration is not complete; retry the run command")
        values = _read_environment_file(credential_path)

    roster = list_agents(endpoint)
    values.update({
        "RABBITMQ_ALLOWED_AGENTS": ",".join(sorted(
            item["agent_id"] for item in roster if item["agent_id"] != agent)),
        "RABBITMQ_REGISTRY_URL": endpoint,
        "RABBITMQ_DISPLAY_NAME": display_name,
        "RABBITMQ_DESCRIPTION": description,
        "RABBITMQ_SERVICES_JSON": json.dumps(services, ensure_ascii=False, separators=(",", ":")),
    })
    environment = os.environ.copy()
    environment.update(values)
    completed = runner(command, env=environment, check=False)
    return int(completed.returncode)


def _nonnegative_seconds(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("wait seconds must be a nonnegative number") from None
    if not math.isfinite(seconds) or seconds < 0:
        raise argparse.ArgumentTypeError("wait seconds must be a nonnegative number")
    return seconds


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Register this Hermes participant with a private RabbitMQ registry.")
    commands = parser.add_subparsers(dest="command", required=True)
    reg = commands.add_parser("register", help="request automatic participant provisioning")
    reg.add_argument("--endpoint", required=True, help="registry base URL reachable only through a trusted private network")
    reg.add_argument("--agent-id", required=True)
    reg.add_argument("--display-name", required=True)
    reg.add_argument("--description", default="")
    reg.add_argument("--services-json", default="[]", help="JSON array of service records")
    reg.add_argument("--state-file")
    reg.add_argument("--credential-file")
    reg.add_argument("--wait-seconds", type=_nonnegative_seconds, default=0)
    res = commands.add_parser("resume", help="resume an earlier pending registration")
    res.add_argument("--state-file", required=True)
    res.add_argument("--credential-file")
    res.add_argument("--wait-seconds", type=_nonnegative_seconds, default=0)
    run = commands.add_parser("run", help="auto-register and launch an agent command")
    run.add_argument("--endpoint", required=True)
    run.add_argument("--agent-id", required=True)
    run.add_argument("--display-name", required=True)
    run.add_argument("--description", default="")
    run.add_argument("--services-json", default="[]")
    run.add_argument("--state-file")
    run.add_argument("--credential-file")
    run.add_argument("--wait-seconds", type=_nonnegative_seconds, default=0)
    run.add_argument("command", nargs=argparse.REMAINDER,
                     help="agent launch command after --, e.g. hermes gateway")
    return parser


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "register":
            register(args.endpoint, args.agent_id, args.display_name, args.description,
                     args.services_json, args.state_file, args.credential_file,
                     args.wait_seconds)
        elif args.command == "resume":
            resume(args.state_file, args.credential_file, args.wait_seconds)
        else:
            command = args.command[1:] if args.command[:1] == ["--"] else args.command
            return run_agent(args.endpoint, args.agent_id, args.display_name,
                             args.description, args.services_json, args.state_file,
                             args.credential_file, args.wait_seconds, command)
        return 0
    except (RegistrationError, RegistryError) as exc:
        print(f"Registration failed: {exc}", file=sys.stderr)
        return 1
    except OSError as exc:
        # Filesystem errors can contain paths, not credential content; keep output
        # to the exception type to avoid accidental disclosure through diagnostics.
        print(f"Registration failed ({type(exc).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
