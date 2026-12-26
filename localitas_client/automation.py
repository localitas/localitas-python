"""Typed automation requests: dataclasses checked when built, whose
``to_dict()`` is the JSON core's automation app decodes, unset fields left out.

Example::

    req = CreateAutomationRequest(
        name="nightly-sync",
        trigger_type="periodic",
        trigger_config=TriggerConfig(periodic=PeriodicTrigger("0 3 * * *")),
        is_enabled=True,  # created paused otherwise
        dag_config=DAGConfig("nightly-sync", "nightly-sync", nodes=[
            http_node("fetch", "any_node", HTTPSettings(app=AppCall("weather", "/api/sync"), method="POST")),
        ]),
    )
    LocalitasClient.default().automation().create(req)
"""

import ipaddress
import re
from dataclasses import dataclass
from typing import Any, Optional, Union
from urllib.parse import urlsplit

from .client import _check_app_name, _check_app_path

EXECUTION_STRATEGIES = ("raft_leader", "any_node", "all_nodes", "local_only")
TRIGGER_RULES = ("all_success", "all_failed", "all_done", "all_skipped", "one_success", "one_failed", "none_failed",
                 "none_failed_min_one_success", "none_skipped", "always")
BRANCH_OPS = ("==", "!=", "<", ">", "in", "exists")
# A completion's status that skips the task the call was (complete/publish_result).
COMPLETION_SKIPPED = "skipped"
_GROUP_ID = re.compile(r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$")
_TEMPLATE = re.compile(r"\{\{\w+(\.\w+)*\}\}")
SENSOR_WAITS = ("event", "file", "time", "pubsub")
CATCHUPS = ("latest", "all")
HTTP_METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS")
CONTENT_TYPES = ("json", "form", "raw")
PARAM_TYPES = ("string", "integer", "number", "boolean", "array", "object")
# The names templates read a run's context by: no node may take one.
RESERVED_NODE_IDS = ("params", "run", "event", "map")

# Weight rules (Airflow's): the weight a task waits for its pool with is its
# priority_weight plus every later task's (downstream, core's default),
# every earlier task's (upstream), or its own (absolute).
WEIGHT_RULE_DOWNSTREAM = "downstream"
WEIGHT_RULE_UPSTREAM = "upstream"
WEIGHT_RULE_ABSOLUTE = "absolute"
WEIGHT_RULES = (WEIGHT_RULE_DOWNSTREAM, WEIGHT_RULE_UPSTREAM, WEIGHT_RULE_ABSOLUTE)

_OVER = re.compile(r"^\{\{(\w+)((?:\.\w+)*)\}\}$")
_MAP_REF = re.compile(r"\{\{map\.(\w+)")

_DURATION = re.compile(r"^(\d+(\.\d+)?(ns|us|µs|ms|s|m|h))+$")


def _one_of(name: str, value: Optional[str], allowed: tuple) -> None:
    if value is not None and value not in allowed:
        raise ValueError(f"{name} must be one of {', '.join(allowed)}, got {value!r}")


def _duration(name: str, value: Optional[str]) -> None:
    if value is not None and (not isinstance(value, str) or not _DURATION.match(value)):
        raise ValueError(f'{name} {value!r} is not a duration such as "30s", "5m" or "1h30m"')


def _int(name: str, value: Optional[int], low: Optional[int] = None, high: Optional[int] = None) -> None:
    if value is None:
        return
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an int, got {value!r}")
    if (low is not None and value < low) or (high is not None and value > high):
        bounds = f"at least {low}" if high is None else f"between {low} and {high}"
        raise ValueError(f"{name} must be {bounds}, got {value}")


def _bool(name: str, value: Optional[bool]) -> None:
    if value is not None and not isinstance(value, bool):
        raise TypeError(f"{name} must be a bool, got {value!r}")


def _text(name: str, value: Any) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty string, got {value!r}")


def _strings(name: str, value: Optional[list], required: bool = False) -> None:
    if value is None and not required:
        return
    if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value) or (required and not value):
        raise ValueError(f"{name} must be a {'non-empty ' if required else ''}list of non-empty strings, got {value!r}")


def _set(out: dict, **fields: Any) -> dict:
    out.update({k: v for k, v in fields.items() if v is not None})
    return out


_OWN_NAMES = ("localhost", "host.docker.internal")


def _own_machine(host: str) -> bool:
    """Whether host only ever means the machine using it: a loopback,
    unspecified or link-local address, its own name or any name under it
    (RFC 6761), or a container's host."""
    host = host.lower().removesuffix(".")
    if host in _OWN_NAMES or host.endswith(".localhost"):
        return True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    return ip.is_loopback or ip.is_unspecified or ip.is_link_local


def _check_call_url(raw: str) -> None:
    """Accepts what core does in an http-api task's url: a core path
    ("/apps/..."), called on the node running the step, or an absolute http(s)
    URL of another machine. A URL naming the machine using it (loopback, its
    own name) is refused: stored in a replicated automation, it sends whichever
    node runs the step to itself. An app is called by name, an AppCall. A url
    still holding a template ({{node.field}}) in place of its scheme or host is
    checked by core once it is filled in."""
    if raw.startswith("/") and not raw.startswith("//"):
        return
    try:
        parts = urlsplit(raw)
        host = parts.hostname
    except ValueError:
        parts, host = None, None
    if parts is None or parts.scheme not in ("http", "https") or not host:
        if "{{" in raw:
            return
        raise ValueError(f"url {raw!r} is neither a path (/apps/...) nor an http(s) URL")
    if _own_machine(host):
        path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        raise ValueError(
            f"url {raw!r} names this machine's own address, which sends whichever node runs the step to itself; "
            f"call an app by name with an AppCall (core's AppRef: app, path {path}, protocol http), "
            f"or core by its path ({path})")


@dataclass
class AppCall:
    """An app's endpoint by name, called through core."""
    app: str
    path: str
    protocol: str = "http"

    def __post_init__(self):
        _check_app_name(self.app)
        _check_app_path(self.path)
        _text("protocol", self.protocol)

    def to_dict(self) -> dict:
        return {"app": self.app, "path": self.path, "protocol": self.protocol}


@dataclass
class HTTPSettings:
    """An http-api task's call: to ``url`` or to ``app``, exactly one."""
    url: Optional[str] = None
    app: Optional[AppCall] = None
    method: Optional[str] = None
    content_type: Optional[str] = None
    headers: Optional[dict[str, str]] = None
    body: Any = None
    timeout_ms: Optional[int] = None
    max_retries: Optional[int] = None
    backoff_ms: Optional[int] = None
    backoff_multiplier: Optional[float] = None
    max_backoff_ms: Optional[int] = None
    expected_status: Optional[int] = None
    async_timeout_ms: Optional[int] = None
    deferrable: Optional[bool] = None
    vault_credential_id: Optional[str] = None
    vault_auth_format: Optional[str] = None
    vault_header_name: Optional[str] = None
    vault_header_prefix: Optional[str] = None

    def __post_init__(self):
        if bool(self.url) == (self.app is not None):
            raise ValueError("an http-api task calls exactly one of url or app")
        if self.url:
            _check_call_url(self.url)
        if self.app is not None:
            if not isinstance(self.app, AppCall):
                raise TypeError(f"app must be an AppCall, got {self.app!r}")
            if self.app.protocol != "http":
                raise ValueError(f"an http-api task calls an app over http, not {self.app.protocol!r}")
        if self.method is not None and self.method.upper() not in HTTP_METHODS:
            raise ValueError(f"method {self.method!r} is not an HTTP method")
        if self.content_type is not None and self.content_type.lower() not in CONTENT_TYPES:
            raise ValueError(f"content_type must be one of {', '.join(CONTENT_TYPES)}, got {self.content_type!r}")
        _int("timeout_ms", self.timeout_ms, low=0)
        _int("max_retries", self.max_retries, low=0)
        _int("backoff_ms", self.backoff_ms, low=0)
        _int("max_backoff_ms", self.max_backoff_ms, low=0)
        _int("expected_status", self.expected_status, low=0)
        _int("async_timeout_ms", self.async_timeout_ms, low=0)
        _bool("deferrable", self.deferrable)

    def to_dict(self) -> dict:
        return _set(
            {}, url=self.url or None, app=self.app.to_dict() if self.app else None, method=self.method,
            content_type=self.content_type, headers=self.headers, body=self.body, timeout_ms=self.timeout_ms,
            max_retries=self.max_retries, backoff_ms=self.backoff_ms, backoff_multiplier=self.backoff_multiplier,
            max_backoff_ms=self.max_backoff_ms, expected_status=self.expected_status,
            async_timeout_ms=self.async_timeout_ms, deferrable=self.deferrable,
            vault_credential_id=self.vault_credential_id, vault_auth_format=self.vault_auth_format,
            vault_header_name=self.vault_header_name, vault_header_prefix=self.vault_header_prefix,
        )


@dataclass
class Sensor:
    """What a sensor task waits for. Build one with event_sensor, time_sensor,
    file_sensor or pubsub_sensor."""
    wait_for: str
    event_type: Optional[str] = None
    paths: Optional[list[str]] = None
    delay: Optional[str] = None
    channel: Optional[str] = None
    cache: Optional[str] = None
    match: Optional[dict[str, Any]] = None
    timeout: Optional[str] = None

    def __post_init__(self):
        _one_of("wait_for", self.wait_for, SENSOR_WAITS)
        if self.wait_for == "event":
            _text("an event sensor's event_type", self.event_type)
        elif self.wait_for == "file":
            _strings("a file sensor's paths", self.paths, required=True)
        elif self.wait_for == "time":
            _text("a time sensor's delay", self.delay)
            _duration("delay", self.delay)
        else:
            _text("a pubsub sensor's channel", self.channel)
        if self.match is not None and (not isinstance(self.match, dict) or not all(isinstance(k, str) and k for k in self.match)):
            raise ValueError(f"match must map field names to JSON values, got {self.match!r}")
        _duration("timeout", self.timeout)

    def to_dict(self) -> dict:
        return _set(
            {"wait_for": self.wait_for}, event_type=self.event_type, paths=self.paths, delay=self.delay,
            channel=self.channel, cache=self.cache, match=self.match, timeout=self.timeout,
        )


def event_sensor(event_type: str, timeout: Optional[str] = None) -> Sensor:
    """Wait for an event of ``event_type`` published to the automation app."""
    return Sensor("event", event_type=event_type, timeout=timeout)


def time_sensor(delay: str, timeout: Optional[str] = None) -> Sensor:
    """Wait until ``delay`` after the run's logical time."""
    return Sensor("time", delay=delay, timeout=timeout)


def file_sensor(paths: list[str], timeout: Optional[str] = None) -> Sensor:
    """Wait for a change under one of ``paths``."""
    return Sensor("file", paths=paths, timeout=timeout)


def pubsub_sensor(channel: str, match: Optional[dict[str, Any]] = None, cache: Optional[str] = None,
                  timeout: Optional[str] = None) -> Sensor:
    """Wait for a message on ``channel`` (of ``cache``, if given) whose fields
    equal ``match``; a dotted field name reaches into nested objects."""
    return Sensor("pubsub", channel=channel, cache=cache, match=match, timeout=timeout)


@dataclass
class DAGNode:
    """One task of a DAG. ``metadata`` is the task's settings: HTTPSettings
    for http-api, Sensor for sensor, or a dict for other node types."""
    node_id: str
    node_type: str
    execution_strategy: Optional[str] = None
    dependencies: Optional[list[str]] = None
    retries: Optional[int] = None
    retry_delay: Optional[str] = None
    pool: Optional[str] = None
    pool_slots: Optional[int] = None
    priority_weight: Optional[int] = None
    depends_on_past: bool = False
    trigger_rule: Optional[str] = None
    metadata: Union[HTTPSettings, Sensor, "Branch", "Approval", "RunAutomation", dict, None] = None
    # retry_exponential_backoff (0, or 1 to 10) multiplies the wait before
    # each further retry, up to max_retry_delay; execution_timeout bounds
    # each try, in place of the automation's timeout.
    retry_exponential_backoff: Optional[float] = None
    max_retry_delay: Optional[str] = None
    execution_timeout: Optional[str] = None
    # Authoring: the task group it is shown in ("etl.extract"), the setups
    # it tears down, and whether its failure fails the run.
    group: Optional[str] = None
    teardown_for: Optional[list[str]] = None
    on_failure_fail_run: bool = False
    # Mapping (Airflow's expand()): over is one template naming a direct
    # upstream and a path into its output, "{{fetch.response.items}}"; the
    # task becomes one instance per item, each reading {{map.index}} and
    # {{map.item}}. weight_rule makes its waiting weight from
    # priority_weight (WEIGHT_RULES; core's default downstream).
    expand_over: Optional[str] = None
    weight_rule: Optional[str] = None
    # The assets (by ID) the task updates when it succeeds.
    outlets: Optional[list[str]] = None

    def __post_init__(self):
        _text("node_id", self.node_id)
        if self.node_id in RESERVED_NODE_IDS:
            raise ValueError(f"node_id {self.node_id!r} is reserved: templates read the run's {self.node_id} as {{{{{self.node_id}.<name>}}}}")
        _text("node_type", self.node_type)
        b = self.retry_exponential_backoff
        if b is not None and (not isinstance(b, (int, float)) or isinstance(b, bool) or (b != 0 and not 1 <= b <= 10)):
            raise ValueError(f"retry_exponential_backoff must be 0 or from 1 to 10, got {b!r}")
        _duration("max_retry_delay", self.max_retry_delay)
        _duration("execution_timeout", self.execution_timeout)
        _one_of("execution_strategy", self.execution_strategy, EXECUTION_STRATEGIES)
        _strings("dependencies", self.dependencies)
        _strings("outlets", self.outlets)
        _int("retries", self.retries, low=0, high=10)
        _duration("retry_delay", self.retry_delay)
        _int("pool_slots", self.pool_slots, low=1)
        _int("priority_weight", self.priority_weight)
        _bool("depends_on_past", self.depends_on_past)
        _one_of("trigger_rule", self.trigger_rule, TRIGGER_RULES)
        self._check_authoring()
        self._check_mapping()

    def _check_mapping(self):
        _one_of("weight_rule", self.weight_rule, WEIGHT_RULES)
        meta = self.metadata.to_dict() if isinstance(self.metadata, (HTTPSettings, Sensor, Branch)) else self.metadata
        refs = _MAP_REF.findall(repr(meta)) if meta is not None else []
        if self.expand_over is None:
            if refs:
                raise ValueError(f"{self.node_id} reads {{{{map.{refs[0]}}}}} but is not mapped (expand_over)")
            return
        m = _OVER.match(self.expand_over) if isinstance(self.expand_over, str) else None
        if m is None:
            raise ValueError(f"expand_over must be one template naming an upstream and a path into its output, as {{{{fetch.items}}}}; got {self.expand_over!r}")
        if m.group(1) not in (self.dependencies or []):
            raise ValueError(f"expand_over reads {m.group(1)}, which is not a direct upstream of {self.node_id} (list it in its dependencies)")
        if self.node_type in ("branch", "sensor"):
            raise ValueError(f"a {self.node_type} cannot be mapped")
        if self.teardown_for:
            raise ValueError("a teardown cannot be mapped")
        for r in refs:
            if r not in ("index", "item"):
                raise ValueError(f"{{{{map.{r}}}}} is no map field; a mapped task reads {{{{map.index}}}} and {{{{map.item}}}}")

    def _check_authoring(self):
        if self.group is not None and (not isinstance(self.group, str) or not _GROUP_ID.match(self.group)):
            raise ValueError(f"group {self.group!r} is not a group ID: names of letters, digits, _ and -, nested with dots")
        _strings("teardown_for", self.teardown_for)
        _bool("on_failure_fail_run", self.on_failure_fail_run)
        if self.on_failure_fail_run and not self.teardown_for:
            raise ValueError("on_failure_fail_run is for a teardown (a task with teardown_for)")
        if self.teardown_for and self.trigger_rule is not None:
            raise ValueError("a teardown takes no trigger_rule: it runs once its upstreams are done and a setup succeeded")
        if self.teardown_for and self.node_id in self.teardown_for:
            raise ValueError(f"{self.node_id} tears itself down")

    def to_dict(self) -> dict:
        metadata = self.metadata.to_dict() if isinstance(self.metadata, (HTTPSettings, Sensor, Branch, Approval, RunAutomation)) else self.metadata
        return _set(
            {"node_id": self.node_id, "node_type": self.node_type},
            execution_strategy=self.execution_strategy, dependencies=self.dependencies, retries=self.retries,
            retry_delay=self.retry_delay, pool=self.pool, pool_slots=self.pool_slots,
            priority_weight=self.priority_weight, depends_on_past=self.depends_on_past or None,
            trigger_rule=self.trigger_rule, retry_exponential_backoff=self.retry_exponential_backoff or None,
            max_retry_delay=self.max_retry_delay, execution_timeout=self.execution_timeout, metadata=metadata,
            group=self.group, teardown_for=self.teardown_for, on_failure_fail_run=self.on_failure_fail_run or None,
            expand={"over": self.expand_over} if self.expand_over is not None else None, weight_rule=self.weight_rule,
            outlets=self.outlets,
        )


def http_node(node_id: str, execution_strategy: str, settings: HTTPSettings, **task: Any) -> DAGNode:
    """An http-api task; ``task`` takes DAGNode's other fields."""
    if not isinstance(settings, HTTPSettings):
        raise TypeError(f"settings must be HTTPSettings, got {settings!r}")
    return DAGNode(node_id, "http-api", execution_strategy, metadata=settings, **task)


def sensor_node(node_id: str, execution_strategy: str, sensor: Sensor, **task: Any) -> DAGNode:
    """A sensor task; ``task`` takes DAGNode's other fields."""
    if not isinstance(sensor, Sensor):
        raise TypeError(f"sensor must be a Sensor, got {sensor!r}")
    return DAGNode(node_id, "sensor", execution_strategy, metadata=sensor, **task)


_NO_DEFAULT = object()


@dataclass
class Param:
    """One param of a DAG, a JSON-Schema subset core checks a run's conf
    against: its type, its default, the values it may take (enum; minimum
    and maximum for numbers; min_length, max_length and pattern, RE2, for
    strings), and whether a run cannot do without it."""
    type: str
    default: Any = _NO_DEFAULT
    enum: Optional[list] = None
    minimum: Optional[float] = None
    maximum: Optional[float] = None
    min_length: Optional[int] = None
    max_length: Optional[int] = None
    pattern: Optional[str] = None
    required: bool = False
    description: Optional[str] = None

    def __post_init__(self):
        _one_of("type", self.type, PARAM_TYPES)
        _int("min_length", self.min_length, low=0)
        _int("max_length", self.max_length, low=0)
        _bool("required", self.required)

    def to_dict(self) -> dict:
        out = _set({"type": self.type}, enum=self.enum, minimum=self.minimum, maximum=self.maximum,
                   min_length=self.min_length, max_length=self.max_length, pattern=self.pattern,
                   required=self.required or None, description=self.description)
        if self.default is not _NO_DEFAULT:
            out["default"] = self.default
        return out


_PARAM_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


@dataclass
class BranchCondition:
    """``value`` (a template, "{{fetch.response.env}}") compared to
    ``literal``: == and != a string, number or boolean; < and > a number; in
    a list of them; exists takes none."""
    value: str
    op: str
    literal: Any = None

    def __post_init__(self):
        if not isinstance(self.value, str) or not _TEMPLATE.search(self.value):
            raise ValueError(f"when.value {self.value!r} names nothing to read: write a template, e.g. {{{{fetch.status}}}}")
        _one_of("when.op", self.op, BRANCH_OPS)

        def scalar(v):
            return isinstance(v, (str, bool, int, float))
        if self.op == "exists":
            if self.literal is not None:
                raise ValueError("when.op exists takes no literal")
        elif self.op in ("==", "!="):
            if not scalar(self.literal):
                raise ValueError(f"when.op {self.op} needs a literal string, number or boolean")
        elif self.op in ("<", ">"):
            if isinstance(self.literal, bool) or not isinstance(self.literal, (int, float)):
                raise ValueError(f"when.op {self.op} needs a literal number")
        elif not isinstance(self.literal, list) or not self.literal or not all(scalar(v) for v in self.literal):
            raise ValueError("when.op in needs a literal list of strings, numbers or booleans")

    def to_dict(self) -> dict:
        return _set({"value": self.value, "op": self.op}, literal=self.literal)


@dataclass
class BranchCase:
    when: BranchCondition
    follow: list[str]

    def __post_init__(self):
        if not isinstance(self.when, BranchCondition):
            raise TypeError(f"when must be a BranchCondition, got {self.when!r}")
        if not isinstance(self.follow, list) or not all(isinstance(v, str) and v for v in self.follow):
            raise ValueError(f"follow must be a list of task IDs, got {self.follow!r}")

    def to_dict(self) -> dict:
        return {"when": self.when.to_dict(), "follow": list(self.follow)}


@dataclass
class Branch:
    """A branch node's choice: the first case whose condition holds names
    the tasks right after it to run; none holding, ``default`` does (none:
    every one is skipped)."""
    cases: list[BranchCase]
    default: Optional[list[str]] = None

    def __post_init__(self):
        if not self.cases or not all(isinstance(c, BranchCase) for c in self.cases):
            raise ValueError("a branch needs at least one BranchCase")
        _strings("default", self.default)

    def to_dict(self) -> dict:
        return _set({"cases": [c.to_dict() for c in self.cases]}, default=self.default)


def branch_node(node_id: str, execution_strategy: str, branch: Branch, **task: Any) -> DAGNode:
    """A branch task, calling nothing; ``task`` takes DAGNode's other fields."""
    if not isinstance(branch, Branch):
        raise TypeError(f"branch must be a Branch, got {branch!r}")
    return DAGNode(node_id, "branch", execution_strategy, metadata=branch, **task)


RUN_ENDS = ("completed", "failed")
ON_PARENT_ENDS = ("terminate", "abandon")
DEADLINE_REFERENCES = ("queued_at", "logical_time", "started_at")
DEADLINE_NOTIFY = ("none", "flash", "pushover")


@dataclass
class RunAutomation:
    """A run_automation task's settings: the automation whose run it starts
    (``automation_id``, the same owner's), its ``conf`` (that automation's
    params; strings may be templates, one that is a single template takes the
    value it names), and, with ``wait``, the ends of that run that let the
    task succeed (``allowed_states``, default completed) or fail it
    (``failed_states``, default failed), how long it waits (``timeout``), and
    whether that run is marked failed when the task ends first
    (``on_parent_end`` terminate, the default) or left to go on (abandon)."""
    automation_id: str
    conf: Optional[dict] = None
    wait: bool = False
    allowed_states: Optional[list[str]] = None
    failed_states: Optional[list[str]] = None
    on_parent_end: Optional[str] = None
    timeout: Optional[str] = None

    def __post_init__(self):
        _text("automation_id", self.automation_id)
        if self.conf is not None and not isinstance(self.conf, dict):
            raise TypeError(f"conf must be a dict (a JSON object), got {self.conf!r}")
        _bool("wait", self.wait)
        if not self.wait and (self.allowed_states or self.failed_states or self.on_parent_end or self.timeout):
            raise ValueError("allowed_states, failed_states, on_parent_end and timeout are for a run_automation task that waits")
        for name in ("allowed_states", "failed_states"):
            states = getattr(self, name)
            _strings(name, states)
            for s in states or []:
                _one_of(name, s, RUN_ENDS)
            if states and len(set(states)) != len(states):
                raise ValueError(f"{name} names a state twice")
        both = set(self.allowed_states or []) & set(self.failed_states or [])
        if both:
            raise ValueError(f"allowed_states and failed_states both name {', '.join(sorted(both))}")
        _one_of("on_parent_end", self.on_parent_end, ON_PARENT_ENDS)
        _duration("timeout", self.timeout)

    def to_dict(self) -> dict:
        return _set({"automation_id": self.automation_id}, conf=self.conf, wait=self.wait or None,
                    allowed_states=self.allowed_states, failed_states=self.failed_states,
                    on_parent_end=self.on_parent_end, timeout=self.timeout)


def run_automation_node(node_id: str, execution_strategy: str, run: RunAutomation, **task: Any) -> DAGNode:
    """A run_automation task; ``task`` takes DAGNode's other fields."""
    if not isinstance(run, RunAutomation):
        raise TypeError(f"run must be a RunAutomation, got {run!r}")
    return DAGNode(node_id, "run_automation", execution_strategy, metadata=run, **task)


@dataclass
class Deadline:
    """When a run not finished yet is late: ``reference`` plus ``interval``
    ("30m"). Its miss notifies at ``notify`` (flash or pushover) and starts
    ``automation_id``; one of them at least."""
    reference: str
    interval: str
    notify: Optional[str] = None
    automation_id: Optional[str] = None

    def __post_init__(self):
        _one_of("reference", self.reference, DEADLINE_REFERENCES)
        _text("interval", self.interval)
        _duration("interval", self.interval)
        _one_of("notify", self.notify, DEADLINE_NOTIFY)
        if self.notify in (None, "none") and not self.automation_id:
            raise ValueError("a deadline does nothing when missed: give it notify (flash or pushover) or automation_id")

    def to_dict(self) -> dict:
        return _set({"reference": self.reference, "interval": self.interval}, notify=self.notify,
                    automation_id=self.automation_id)


@dataclass
class Callback:
    """Starts ``automation_id`` when a run, or one of ``tasks``' tries, ends
    one way (TriggerConfig's on_failure, on_success, on_retry)."""
    automation_id: str
    tasks: Optional[list[str]] = None

    def __post_init__(self):
        _text("automation_id", self.automation_id)
        _strings("tasks", self.tasks)
        if self.tasks and len(set(self.tasks)) != len(self.tasks):
            raise ValueError("a callback names a task twice")

    def to_dict(self) -> dict:
        return _set({"automation_id": self.automation_id}, tasks=self.tasks)


@dataclass
class ApprovalOption:
    """One answer of an approval and the tasks right after it that run when
    it is chosen (None: it names none; when any option names some, the
    approval branches)."""
    label: str
    follow: Optional[list[str]] = None

    def __post_init__(self):
        _text("option label", self.label)
        _strings("follow", self.follow)

    def to_dict(self) -> dict:
        return {"label": self.label, "follow": None if self.follow is None else list(self.follow)}


@dataclass
class Approval:
    """An approval node's question (Airflow's HITLOperator): ``subject`` and
    ``body`` (templates, as a body's), the ``options`` to choose among
    (``multiple``: more than one), ``params`` the answer's form,
    ``assigned_users`` the user IDs who may answer (none: the automation's
    owner), ``response_timeout`` how long it waits (default 7 days) and
    ``defaults`` the options it takes then (none: the task fails)."""
    subject: str
    options: list
    body: Optional[str] = None
    multiple: bool = False
    params: Optional[dict] = None
    assigned_users: Optional[list[str]] = None
    response_timeout: Optional[str] = None
    defaults: Optional[list[str]] = None

    def __post_init__(self):
        _text("subject", self.subject)
        self.options = [ApprovalOption(o) if isinstance(o, str) else o for o in (self.options or [])]
        if not self.options or not all(isinstance(o, ApprovalOption) for o in self.options):
            raise ValueError("an approval needs options to choose among: labels or ApprovalOptions")
        labels = [o.label for o in self.options]
        if len(set(labels)) != len(labels):
            raise ValueError(f"an approval lists an option twice: {labels!r}")
        _bool("multiple", self.multiple)
        _strings("assigned_users", self.assigned_users)
        if self.assigned_users and len(set(self.assigned_users)) != len(self.assigned_users):
            raise ValueError("an approval's assigned_users are user IDs, each once")
        _duration("response_timeout", self.response_timeout)
        _strings("defaults", self.defaults)
        for d in self.defaults or []:
            if d not in labels:
                raise ValueError(f"approval default {d!r} is not one of its options")
        if self.defaults and len(self.defaults) > 1 and not self.multiple:
            raise ValueError("an approval that is not multiple takes one default")
        for name, p in (self.params or {}).items():
            if not isinstance(p, Param):
                raise TypeError(f"approval param {name} must be a Param, got {p!r}")
            if self.defaults and p.required and p.default is _NO_DEFAULT:
                raise ValueError(f"an approval with defaults takes its params' defaults when it times out; param {name} is required and has none")

    def to_dict(self) -> dict:
        return _set({"subject": self.subject, "options": [o.to_dict() for o in self.options]}, body=self.body,
                    multiple=self.multiple or None,
                    params={k: v.to_dict() for k, v in self.params.items()} if self.params else None,
                    assigned_users=self.assigned_users, response_timeout=self.response_timeout, defaults=self.defaults)


def approval_node(node_id: str, execution_strategy: str, approval: Approval, **task: Any) -> DAGNode:
    """An approval task, which waits, holding no node, for its users'
    answer; ``task`` takes DAGNode's other fields."""
    if not isinstance(approval, Approval):
        raise TypeError(f"approval must be an Approval, got {approval!r}")
    return DAGNode(node_id, "approval", execution_strategy, metadata=approval, **task)


@dataclass
class Group:
    """A task group with what its first tasks wait for, or a tooltip."""
    group_id: str
    tooltip: Optional[str] = None
    dependencies: Optional[list[str]] = None

    def __post_init__(self):
        if not isinstance(self.group_id, str) or not _GROUP_ID.match(self.group_id):
            raise ValueError(f"group {self.group_id!r} is not a group ID")
        _strings("dependencies", self.dependencies)

    def to_dict(self) -> dict:
        return _set({"group_id": self.group_id}, tooltip=self.tooltip, dependencies=self.dependencies)


@dataclass
class DAGConfig:
    """A DAG: its nodes, and the params each run is given (a run triggered
    by hand may set them with a conf; every other run takes the defaults),
    read by its tasks as {{params.<name>}}."""
    dag_id: str
    name: str
    nodes: list[DAGNode]
    description: str = ""
    params: Optional[dict[str, Param]] = None
    groups: Optional[list[Group]] = None

    def __post_init__(self):
        _text("dag_id", self.dag_id)
        if not all(isinstance(n, DAGNode) for n in self.nodes):
            raise TypeError("nodes must be DAGNodes")
        for name, p in (self.params or {}).items():
            if not isinstance(name, str) or not _PARAM_NAME.match(name):
                raise ValueError(f"param {name!r}: a name is a letter or _ then letters, digits or _")
            if not isinstance(p, Param):
                raise TypeError(f"param {name} must be a Param, got {p!r}")
        if self.groups is not None and not all(isinstance(g, Group) for g in self.groups):
            raise TypeError("groups must be Groups")

    def to_dict(self) -> dict:
        return _set({"dag_id": self.dag_id, "name": self.name}, description=self.description or None,
                    nodes=[n.to_dict() for n in self.nodes],
                    params={k: v.to_dict() for k, v in self.params.items()} if self.params else None,
                    groups=[g.to_dict() for g in self.groups] if self.groups else None)


@dataclass
class PeriodicTrigger:
    schedule: str
    timezone: Optional[str] = None
    timeout_minutes: Optional[int] = None
    catchup: Optional[str] = None
    catchup_window: Optional[str] = None

    def __post_init__(self):
        _text("schedule", self.schedule)
        _int("timeout_minutes", self.timeout_minutes, low=0)
        _one_of("catchup", self.catchup, CATCHUPS)
        _duration("catchup_window", self.catchup_window)

    def to_dict(self) -> dict:
        return _set({"schedule": self.schedule}, timezone=self.timezone, timeout_minutes=self.timeout_minutes,
                    catchup=self.catchup, catchup_window=self.catchup_window)


@dataclass
class EventTrigger:
    event_type: str
    event_filter: Optional[dict[str, str]] = None
    debounce_ms: Optional[int] = None
    timeout_minutes: Optional[int] = None
    paths: Optional[list[str]] = None

    def __post_init__(self):
        _text("event_type", self.event_type)
        _int("debounce_ms", self.debounce_ms, low=0)
        _int("timeout_minutes", self.timeout_minutes, low=0)
        _strings("paths", self.paths)

    def to_dict(self) -> dict:
        return _set({"event_type": self.event_type}, event_filter=self.event_filter, debounce_ms=self.debounce_ms,
                    timeout_minutes=self.timeout_minutes, paths=self.paths)


def _asset_condition(name: str, c: Any) -> None:
    """An asset condition: an asset ID, or {"all": [...]} or {"any": [...]}
    of conditions."""
    if isinstance(c, str):
        _text(name, c)
        return
    if not isinstance(c, dict) or len(c) != 1 or next(iter(c)) not in ("all", "any"):
        raise ValueError(f"{name} must be an asset ID or {{\"all\"|\"any\": [...]}}, got {c!r}")
    items = next(iter(c.values()))
    if not isinstance(items, list) or not items:
        raise ValueError(f"{name} must list its conditions")
    for i, sub in enumerate(items):
        _asset_condition(f"{name}[{i}]", sub)


def all_of(*conditions: Any) -> dict:
    """Every one of conditions (asset IDs or all_of/any_of) holds."""
    return {"all": list(conditions)}


def any_of(*conditions: Any) -> dict:
    """One of conditions (asset IDs or all_of/any_of) holds."""
    return {"any": list(conditions)}


@dataclass
class AssetTrigger:
    """trigger_type "asset": run once ``all`` of the conditions hold (every
    asset updated since the last run) or ``any`` does; a condition is an
    asset ID or all_of/any_of. ``batch`` says whether a run takes every
    pending event (True) or each event runs once (False); unset, a run per
    event when one asset updated alone is enough, else batched."""
    all: Optional[list] = None
    any: Optional[list] = None
    batch: Optional[bool] = None

    def __post_init__(self):
        if bool(self.all) == bool(self.any):
            raise ValueError("an asset trigger takes all or any, one of them, non-empty")
        for name in ("all", "any"):
            for i, c in enumerate(getattr(self, name) or []):
                _asset_condition(f"{name}[{i}]", c)
        _bool("batch", self.batch)

    def to_dict(self) -> dict:
        return _set({}, all=self.all or None, any=self.any or None, batch=self.batch)


@dataclass
class TriggerConfig:
    periodic: Optional[PeriodicTrigger] = None
    event: Optional[EventTrigger] = None
    asset: Optional[AssetTrigger] = None
    retries: Optional[int] = None
    retry_delay: Optional[str] = None
    max_active_runs: Optional[int] = None
    sla: Optional[str] = None
    # max_active_tasks bounds how many tasks of one run run at once;
    # dagrun_timeout marks a run still going that long after its start failed.
    max_active_tasks: Optional[int] = None
    dagrun_timeout: Optional[str] = None
    # deadlines are when a run not finished yet is late; on_failure,
    # on_success and on_retry start an automation when a run, or a task's
    # try, ends so.
    deadlines: Optional[list[Deadline]] = None
    on_failure: Optional[Callback] = None
    on_success: Optional[Callback] = None
    on_retry: Optional[Callback] = None

    def __post_init__(self):
        _int("retries", self.retries, low=0)
        _duration("retry_delay", self.retry_delay)
        _int("max_active_runs", self.max_active_runs, low=0)
        _duration("sla", self.sla)
        _int("max_active_tasks", self.max_active_tasks, low=0, high=1000)
        _duration("dagrun_timeout", self.dagrun_timeout)
        if self.deadlines is not None:
            if not all(isinstance(d, Deadline) for d in self.deadlines):
                raise TypeError("deadlines must be Deadlines")
            if len(self.deadlines) > 10:
                raise ValueError(f"an automation has at most 10 deadlines, got {len(self.deadlines)}")
            names = [(d.reference, d.interval) for d in self.deadlines]
            if len(set(names)) != len(names):
                raise ValueError("a deadline is given twice")
        for name in ("on_failure", "on_success", "on_retry"):
            c = getattr(self, name)
            if c is not None and not isinstance(c, Callback):
                raise TypeError(f"{name} must be a Callback, got {c!r}")

    def to_dict(self) -> dict:
        return _set(
            {}, periodic=self.periodic.to_dict() if self.periodic else None,
            event=self.event.to_dict() if self.event else None,
            asset=self.asset.to_dict() if self.asset else None, retries=self.retries,
            retry_delay=self.retry_delay, max_active_runs=self.max_active_runs, sla=self.sla,
            max_active_tasks=self.max_active_tasks, dagrun_timeout=self.dagrun_timeout,
            deadlines=[d.to_dict() for d in self.deadlines] if self.deadlines else None,
            on_failure=self.on_failure.to_dict() if self.on_failure else None,
            on_success=self.on_success.to_dict() if self.on_success else None,
            on_retry=self.on_retry.to_dict() if self.on_retry else None,
        )


@dataclass
class CreateAutomationRequest:
    """The body of POST /apps/automation/api/automations. ``node_id`` names
    the node a local_only job runs on."""
    name: str
    dag_config: DAGConfig
    trigger_type: str
    trigger_config: Optional[TriggerConfig] = None
    description: str = ""
    # An automation is created paused unless is_enabled says otherwise, as
    # every SDK creates one and as Airflow creates a DAG
    # (is_paused_upon_creation): its schedule or event starts it only once
    # it is enabled.
    is_enabled: bool = False
    node_id: Optional[str] = None

    def __post_init__(self):
        _text("name", self.name)
        _text("trigger_type", self.trigger_type)
        _bool("is_enabled", self.is_enabled)

    def to_dict(self) -> dict:
        return _set(
            {"name": self.name, "description": self.description, "trigger_type": self.trigger_type,
             "is_enabled": self.is_enabled},
            trigger_config=self.trigger_config.to_dict() if self.trigger_config else None,
            dag_config=self.dag_config.to_dict(), node_id=self.node_id or None,
        )
