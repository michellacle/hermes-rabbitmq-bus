#!/usr/bin/env python3
"""Opt-in destructive integration probe for a DISPOSABLE LOOPBACK broker only.

Requires the installed Hermes Python runtime, pika on PYTHONPATH, the RabbitMQ
management plugin, and administrator access. This creates a UUID-named vhost,
three UUID-named users, queues and bindings, then deletes only those resources.
It temporarily grants the existing admin permissions on the new vhost. The
loopback restriction alone cannot establish that the broker is disposable: NEVER
run this against production, a shared broker, or a port forwarded to one.

From the repo root (replace paths/ports with your *scratch* fixtures):

  HERMES_RABBITMQ_COMBINED_DISPOSABLE=YES \
  HERMES_RABBITMQ_COMBINED_MANAGEMENT_PORT=25672 \
  HERMES_RABBITMQ_COMBINED_AMQP_PORT=25679 \
  HERMES_RABBITMQ_COMBINED_ADMIN_USER=... \
  HERMES_RABBITMQ_COMBINED_ADMIN_PASSWORD_FILE=/private/mode-0600-file \
  PYTHONPATH=/path/to/pika/site-packages /path/to/hermes/python \
  participant/tests/live_combined_probe.py

The password file must be outside the repository. Generated passwords stay in
memory, and temporary audit logs contain only synthetic test messages. A private
throwaway HOME is used for actual Hermes plugin discovery, with no profile edits.
Both real adapters run in one process, with configuration switched between their
constructions; only the destination model handler is simulated. The tool is
called through the actual Hermes registry. This is not a full gateway runner or
model/provider test. Normal failures clean up; an uncatchable kill may leave the
printed UUID resources to be reviewed and removed manually by an administrator.
"""
from __future__ import annotations

import asyncio
import importlib
import json
import logging
import os
from pathlib import Path
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from urllib.parse import quote
import uuid

ROOT = Path(__file__).resolve().parents[2]
PREFIX = "HERMES_RABBITMQ_COMBINED_"


class ProbeFailure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise ProbeFailure(message)


def settings():
    require(os.environ.get(PREFIX + "DISPOSABLE") == "YES",
            "refusing to run without explicit disposable-broker opt-in")
    def port(name):
        value = os.environ.get(PREFIX + name, "")
        require(value.isdecimal() and 1 <= int(value) <= 65535, "invalid or missing " + name)
        return int(value)
    management, amqp = port("MANAGEMENT_PORT"), port("AMQP_PORT")
    user = os.environ.get(PREFIX + "ADMIN_USER", "")
    password_path = os.environ.get(PREFIX + "ADMIN_PASSWORD_FILE", "")
    require(bool(user) and bool(password_path), "missing administrator user or password file")
    path = Path(password_path)
    require(path.is_absolute() and not path.resolve().is_relative_to(ROOT.resolve()),
            "administrator password file must be absolute and outside the repository")
    info = path.stat(follow_symlinks=False)
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
            "administrator password file must be an owner-only regular file")
    sys.path.insert(0, str(ROOT))
    from server import bus
    return bus, management, amqp, user, bus.read_secret(str(path))


def url(amqp_port, vhost, user, password):
    return "amqp://{}:{}@127.0.0.1:{}/{}".format(
        quote(user, safe=""), quote(password, safe=""), amqp_port, quote(vhost, safe=""))


def queue_info(api, bus, queue):
    result = api.request("GET", "queues/{}/{}".format(bus.segment(bus.VHOST), bus.segment(queue)))
    require(isinstance(result, dict), "queue missing during probe")
    return result


def wait_for(predicate, timeout, description):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.2)
    raise ProbeFailure("timed out waiting for " + description)


def exercise_permissions(pika, alice_url, bob_url, auditor_url, alice, bob):
    # AMQP authorization, not just management permission regex inspection.
    for account_url, forbidden_queue in ((alice_url, "inbox." + bob),
                                         (bob_url, "inbox." + alice),
                                         (auditor_url, "inbox." + alice)):
        conn = pika.BlockingConnection(pika.URLParameters(account_url))
        try:
            channel = conn.channel()
            try:
                channel.basic_get(forbidden_queue, auto_ack=False)
            except pika.exceptions.ChannelClosedByBroker as exc:
                require(exc.reply_code == 403, "unexpected cross-inbox access error")
            else:
                raise ProbeFailure("cross-inbox read unexpectedly succeeded")
        finally:
            if conn.is_open:
                conn.close()


def read_records(directory):
    files = list(directory.glob("audit-*.jsonl"))
    if not files:
        return []
    try:
        return [json.loads(line) for path in files for line in path.read_text(encoding="utf-8").splitlines()]
    except (json.JSONDecodeError, UnicodeDecodeError):
        return []  # logger may be in the middle of its append


async def run_adapters(entry, tools, cfg, api, bus, log_dir, daemon, alice, bob):
    # Config.load() runs unmodified. Each adapter captures its own environment;
    # the initiating agent's environment is then restored for registry.dispatch.
    from gateway.config import PlatformConfig
    from tools.registry import registry

    def set_identity(agent, peer, account_url):
        os.environ.update(RABBITMQ_URL=account_url, RABBITMQ_AGENT_ID=agent,
                          RABBITMQ_ALLOWED_AGENTS=peer, RABBITMQ_ALLOW_INSECURE="1")

    set_identity(alice, bob, cfg["alice_url"])
    sender = entry.adapter_factory(PlatformConfig())
    set_identity(bob, alice, cfg["bob_url"])
    receiver = entry.adapter_factory(PlatformConfig())
    set_identity(alice, bob, cfg["alice_url"])

    seen = []
    request_text = "Full request: café ☃\nsecond line\n" + "request-data " * 1200 + "REQUEST-END"
    reply_text = "Full response: résumé ☃\nsecond line\n" + "response-data " * 2200 + "RESPONSE-END"
    correlation = "combined-" + uuid.uuid4().hex

    async def simulated_model(event):
        seen.append(event)
        return reply_text

    receiver.set_message_handler(simulated_model)
    try:
        require(await sender.connect(), "sender adapter failed to connect")
        require(await receiver.connect(), "receiver adapter failed to connect")
        raw = await asyncio.wait_for(asyncio.to_thread(
            registry.dispatch, "rabbitmq_send",
            {"recipient": bob, "text": request_text, "correlation_id": correlation,
             "wait_seconds": 30}), 40)
        result = json.loads(raw) if isinstance(raw, str) else raw
        require(isinstance(result, dict) and result.get("success") is True
                and result.get("status") == "reply_received", "tool did not return a matched reply")
        response = result.get("response")
        require(isinstance(response, dict) and response.get("text") == reply_text,
                "tool reply was not preserved in full")
        require(result.get("correlation_id") == correlation == response.get("correlation_id")
                and response.get("in_reply_to") == result.get("message_id")
                and response.get("sender") == bob and response.get("recipient") == alice
                and response.get("kind") == "response", "tool reply correlation or identity mismatch")
        require(len(seen) == 1 and seen[0].message_id == result["message_id"]
                and seen[0].source.chat_id == alice
                and seen[0].text == (f"[RabbitMQ peer {alice}; kind=request; "
                    f"message_id={result['message_id']}; correlation_id={correlation}]\n{request_text}"),
                "destination handler did not receive the exact request")

        # API calls and disk reads are local; yielding avoids blocking adapter ack callbacks.
        records = []
        deadline = time.monotonic() + 30
        queues = ["inbox." + alice, "inbox." + bob, bus.AUDIT]
        while time.monotonic() < deadline:
            require(daemon.poll() is None, "audit logger exited early")
            records = read_records(log_dir)
            stats = [queue_info(api, bus, q) for q in queues]
            if (len(records) == 2 and all(s.get("message_stats", {}).get("ack", 0) >= need
                    for s, need in zip(stats, (1, 1, 2)))):
                break
            await asyncio.sleep(0.2)
        else:
            raise ProbeFailure("audit records or broker acknowledgement counters not observed")

        proto = importlib.import_module(tools.__name__.rsplit(".", 1)[0] + ".protocol")
        by_kind = {}
        for record in records:
            message = json.loads(record["message"])
            by_kind[message.get("kind")] = (message, record)
            require(record["message"] == proto.encode(message).decode("utf-8"),
                    "audit record did not preserve the canonical full wire body")
        require(set(by_kind) == {"request", "response"}, "expected exactly one audit record per direction")
        request, req_record = by_kind["request"]
        logged_reply, reply_record = by_kind["response"]
        require(request.get("text") == request_text and request.get("sender") == alice
                and request.get("recipient") == bob and request.get("kind") == "request"
                and request.get("message_id") == result["message_id"]
                and request.get("correlation_id") == correlation,
                "audit request does not match the exact tool request")
        require(logged_reply == response, "audit response differs from the exact returned reply")
        for message, record, sender_id, recipient_id in ((request, req_record, alice, bob),
                                                         (response, reply_record, bob, alice)):
            props = record["properties"]
            delivery = record["delivery"]
            require(props.get("user_id") == "agent." + sender_id
                    and props.get("app_id") == sender_id
                    and props.get("message_id") == message["message_id"]
                    and props.get("correlation_id") == correlation
                    and props.get("type") == message["kind"]
                    and props.get("delivery_mode") == 2
                    and props.get("content_type") == "application/json"
                    and delivery.get("exchange") == bus.MESSAGES
                    and delivery.get("routing_key") == "agent." + recipient_id,
                    "audit AMQP properties or routing mismatch")
        print("PASS tool=reply_received two_real_adapters=true simulated_model=true", flush=True)
        print(f"PASS full_request_and_response=true correlation=true audit_records=2 "
              f"request_utf8_bytes={len(request_text.encode('utf-8'))} "
              f"response_utf8_bytes={len(reply_text.encode('utf-8'))}", flush=True)
        print("PASS broker_ack_counters sender_inbox>=1 receiver_inbox>=1 audit>=2", flush=True)
    finally:
        await sender.disconnect()
        await receiver.disconnect()
        await sender.cancel_background_tasks()
        await receiver.cancel_background_tasks()


def main():
    bus, management_port, amqp_port, admin_user, admin_password = settings()
    import pika
    logging.getLogger("pika").disabled = True
    token = uuid.uuid4().hex
    bus.VHOST = "hermes-live-" + token
    alice, bob, auditor = "a" + token, "b" + token, "audit-" + token
    names = ["agent." + alice, "agent." + bob, "agent." + auditor]
    vpath = "vhosts/" + bus.segment(bus.VHOST)
    api = bus.Management(admin_user, admin_password, management_port)
    # All global users and vhost must first be absent; never modify existing ones.
    require(api.request("GET", vpath, missing_ok=True) is None, "generated vhost already exists")
    for name in names:
        require(api.request("GET", "users/" + bus.segment(name), missing_ok=True) is None,
                "generated user already exists")
    print("RESOURCES vhost=" + bus.VHOST + " users=" + ",".join(names), flush=True)
    created_vhost = False
    attempted_users = []
    daemon = None
    cleanup_errors = []
    try:
        # The API PUT may succeed even if its response is lost, so record intent
        # before each create; all targets were freshly checked as absent above.
        created_vhost = True
        bus.ensure_vhost(api)
        api.request("PUT", "permissions/{}/{}".format(bus.segment(bus.VHOST), bus.segment(admin_user)),
                    {"configure": ".*", "write": ".*", "read": ".*"})
        bus.setup(api)
        passwords = [secrets.token_urlsafe(32) for _ in names]
        for name, password, principal in zip((alice, bob), passwords[:2], names[:2]):
            attempted_users.append(principal)
            bus.enroll(api, name, password)
        attempted_users.append(names[2])
        # enroll_auditor hard-codes a global user, so use the same provisioner
        # primitive/permissions with a fresh name instead of touching agent.audit.
        bus.create_user(api, names[2], passwords[2],
                        {"configure": "^$", "write": "^$", "read": r"^audit\.log$"})
        for principal, expected in zip(names, (
                {"configure": "^$", "write": r"^agents\.messages$", "read": "^" + re.escape("inbox." + alice) + "$"},
                {"configure": "^$", "write": r"^agents\.messages$", "read": "^" + re.escape("inbox." + bob) + "$"},
                {"configure": "^$", "write": "^$", "read": r"^audit\.log$"})):
            actual = api.request("GET", "permissions/{}/{}".format(
                bus.segment(bus.VHOST), bus.segment(principal)))
            require(all(actual.get(key) == value for key, value in expected.items()),
                    "provisioned account permissions mismatch")
        cfg = {"alice_url": url(amqp_port, bus.VHOST, names[0], passwords[0]),
               "bob_url": url(amqp_port, bus.VHOST, names[1], passwords[1]),
               "auditor_url": url(amqp_port, bus.VHOST, names[2], passwords[2]),
               "admin_url": url(amqp_port, bus.VHOST, admin_user, admin_password)}
        exercise_permissions(pika, cfg["alice_url"], cfg["bob_url"], cfg["auditor_url"], alice, bob)
        print("PASS provisioned_permissions_match=true restricted_cross_inbox_reads_denied=3", flush=True)

        # These files and all message payloads are synthetic; never use user profiles.
        with tempfile.TemporaryDirectory(prefix="hermes-combined-") as tmp:
            home = Path(tmp)
            hermes_home = home / "hermes"
            plugins = hermes_home / "plugins"
            plugins.mkdir(parents=True)
            shutil.copytree(ROOT / "participant" / "rabbitmq_bus", plugins / "rabbitmq-bus",
                            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            (hermes_home / "config.yaml").write_text(
                "plugins:\n  enabled:\n    - rabbitmq_bus-platform\n", encoding="utf-8")
            for key in tuple(os.environ):
                if key.startswith(("RABBITMQ_", "HERMES_")):
                    os.environ.pop(key)
            os.environ.update(HOME=str(home), HERMES_HOME=str(hermes_home),
                              XDG_CACHE_HOME=str(home / "cache"), TMPDIR=str(home),
                              PYTHONDONTWRITEBYTECODE="1", HERMES_DISABLE_LAZY_INSTALLS="1")
            from hermes_cli.plugins import get_plugin_manager
            from gateway.platform_registry import platform_registry
            from tools.registry import registry
            manager = get_plugin_manager()
            manager.discover_and_load()
            tool_entry = registry.get_entry("rabbitmq_send")
            entry = platform_registry.get("rabbitmq_bus")
            require(tool_entry is not None and entry is not None, "Hermes plugin discovery failed")
            plugin_tools = importlib.import_module(tool_entry.handler.__module__)
            require(tool_entry.handler is plugin_tools.rabbitmq_send, "registered handler mismatch")
            log_dir = home / "audit"
            child_env = {"HOME": str(home), "TMPDIR": str(home), "PATH": os.defpath,
                         "PYTHONPATH": os.environ.get("PYTHONPATH", ""),
                         "RABBITMQ_URL": cfg["auditor_url"], "AUDIT_LOG_DIR": str(log_dir),
                         "AUDIT_DURABILITY": "strict", "PYTHONDONTWRITEBYTECODE": "1"}
            daemon = subprocess.Popen([sys.executable, str(ROOT / "logger" / "audit_logger.py")],
                                      env=child_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            def logger_ready():
                require(daemon.poll() is None, "audit logger failed to start")
                return queue_info(api, bus, bus.AUDIT).get("consumers", 0) == 1
            wait_for(logger_ready, 20, "audit consumer")
            try:
                asyncio.run(run_adapters(entry, plugin_tools, cfg, api, bus, log_dir, daemon, alice, bob))
            finally:
                # Disconnect submits diagnostic status asynchronously; drain it
                # before the throwaway Hermes home is removed.
                from gateway.status import flush_runtime_status
                if not flush_runtime_status(timeout=5):
                    print("WARNING temporary gateway status did not flush", file=sys.stderr)
            # Close the audit connection, then inspect the queues as admin. An
            # unacknowledged delivery would be requeued when its consumer closed.
            daemon.terminate()
            daemon.wait(timeout=10)
            daemon = None
            admin_conn = pika.BlockingConnection(pika.URLParameters(cfg["admin_url"]))
            try:
                ch = admin_conn.channel()
                for queue in ("inbox." + alice, "inbox." + bob, bus.AUDIT):
                    method, _, _ = ch.basic_get(queue, auto_ack=False)
                    if method is not None:
                        ch.basic_nack(method.delivery_tag, requeue=True)
                        raise ProbeFailure("delivery remained or was requeued after consumer shutdown")
            finally:
                if admin_conn.is_open:
                    admin_conn.close()
            print("PASS consumers_closed all_three_queues_empty=true", flush=True)
    finally:
        if daemon is not None:
            try:
                daemon.kill()
                daemon.wait(timeout=10)
            except Exception:
                cleanup_errors.append("audit logger process")
        # Delete only vhost and globally-scoped users unique to this run.
        if created_vhost:
            try:
                api.request("DELETE", vpath, missing_ok=True)
                if api.request("GET", vpath, missing_ok=True) is not None:
                    cleanup_errors.append("vhost")
            except Exception:
                cleanup_errors.append("vhost")
        for name in attempted_users:
            try:
                path = "users/" + bus.segment(name)
                api.request("DELETE", path, missing_ok=True)
                if api.request("GET", path, missing_ok=True) is not None:
                    cleanup_errors.append(name)
            except Exception:
                cleanup_errors.append(name)
        if cleanup_errors:
            print("CLEANUP FAILED; review listed resources: " + ",".join(cleanup_errors), file=sys.stderr)
            raise ProbeFailure("broker cleanup incomplete")
        print("PASS unique_broker_resources_removed=true", flush=True)


if __name__ == "__main__":
    try:
        main()
    except ProbeFailure as exc:
        print("FAIL " + str(exc), file=sys.stderr)
        sys.exit(1)
    except Exception as exc:
        # AMQP exceptions and tracebacks may include credential-bearing URLs.
        print("FAIL unexpected error type=" + type(exc).__name__, file=sys.stderr)
        sys.exit(1)
