#!/usr/bin/env python3
"""Generate and verify Kubernetes protobuf schema tables for rusternetes-api-server.

Reads official Kubernetes `generated.proto` descriptors and Go `types*.go` struct
tags (`json:""` / `json:",inline"` and `json:"..."` field renames) from Go's
module cache (`go env GOMODCACHE`) for:
  - k8s.io/apimachinery
  - k8s.io/api
  - k8s.io/apiextensions-apiserver
  - k8s.io/kube-aggregator

Emits `crates/api-server/src/protobuf_schemas.rs` using Python 3 stdlib only.

Usage:
  python3 scripts/generate-protobuf-schemas.py           # regenerate schema file
  python3 scripts/generate-protobuf-schemas.py --check   # verify schema file matches
"""

from __future__ import annotations

import argparse
import difflib
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

# Ordered so GA / core packages come before beta/alpha packages when assigning
# fallback short-name aliases.
PACKAGES: list[tuple[str, str, list[str]]] = [
    # apimachinery core types
    ("apimachinery", "pkg/apis/meta/v1", ["v1", "meta.k8s.io/v1"]),
    ("apimachinery", "pkg/api/resource", []),
    ("apimachinery", "pkg/runtime", []),
    ("apimachinery", "pkg/runtime/schema", []),
    ("apimachinery", "pkg/util/intstr", []),
    ("apimachinery", "pkg/apis/meta/v1beta1", ["meta.k8s.io/v1beta1"]),
    # Core v1 & GA API groups served by rusternetes-api-server
    ("api", "core/v1", ["v1"]),
    ("api", "apps/v1", ["apps/v1"]),
    ("api", "batch/v1", ["batch/v1"]),
    ("api", "networking/v1", ["networking.k8s.io/v1"]),
    ("api", "rbac/v1", ["rbac.authorization.k8s.io/v1"]),
    ("api", "authentication/v1", ["authentication.k8s.io/v1"]),
    ("api", "authorization/v1", ["authorization.k8s.io/v1"]),
    ("api", "storage/v1", ["storage.k8s.io/v1"]),
    ("api", "scheduling/v1", ["scheduling.k8s.io/v1"]),
    ("api", "autoscaling/v2", ["autoscaling/v2"]),
    ("api", "autoscaling/v1", ["autoscaling/v1"]),
    ("api", "policy/v1", ["policy/v1"]),
    ("api", "admissionregistration/v1", ["admissionregistration.k8s.io/v1"]),
    (
        "apiextensions-apiserver",
        "pkg/apis/apiextensions/v1",
        ["apiextensions.k8s.io/v1"],
    ),
    ("kube-aggregator", "pkg/apis/apiregistration/v1", ["apiregistration.k8s.io/v1"]),
    ("api", "certificates/v1", ["certificates.k8s.io/v1"]),
    ("api", "coordination/v1", ["coordination.k8s.io/v1"]),
    ("api", "discovery/v1", ["discovery.k8s.io/v1"]),
    ("api", "events/v1", ["events.k8s.io/v1"]),
    ("api", "flowcontrol/v1", ["flowcontrol.apiserver.k8s.io/v1"]),
    ("api", "node/v1", ["node.k8s.io/v1"]),
    ("api", "resource/v1", ["resource.k8s.io/v1"]),
    ("api", "storagemigration/v1", ["storagemigration.k8s.io/v1"]),
    ("api", "apidiscovery/v2", ["apidiscovery.k8s.io/v2"]),
    ("api", "admission/v1", ["admission.k8s.io/v1"]),
    # Beta / alpha versions served or imported by v1.37 packages
    ("api", "admissionregistration/v1beta1", ["admissionregistration.k8s.io/v1beta1"]),
    (
        "api",
        "admissionregistration/v1alpha1",
        ["admissionregistration.k8s.io/v1alpha1"],
    ),
    ("api", "certificates/v1beta1", ["certificates.k8s.io/v1beta1"]),
    ("api", "certificates/v1alpha1", ["certificates.k8s.io/v1alpha1"]),
    ("api", "authentication/v1beta1", ["authentication.k8s.io/v1beta1"]),
    ("api", "authentication/v1alpha1", ["authentication.k8s.io/v1alpha1"]),
    ("api", "policy/v1beta1", ["policy/v1beta1"]),
    ("api", "resource/v1beta2", ["resource.k8s.io/v1beta2"]),
    ("api", "resource/v1beta1", ["resource.k8s.io/v1beta1"]),
    ("api", "resource/v1alpha3", ["resource.k8s.io/v1alpha3"]),
    ("api", "storagemigration/v1beta1", ["storagemigration.k8s.io/v1beta1"]),
    ("api", "apidiscovery/v2beta1", ["apidiscovery.k8s.io/v2beta1"]),
    ("api", "admission/v1beta1", ["admission.k8s.io/v1beta1"]),
    ("api", "scheduling/v1alpha3", ["scheduling.k8s.io/v1alpha3"]),
]

# Top-level GVKs served by rusternetes-api-server that must always be covered.
REQUIRED_TOP_LEVEL_GVKS: list[tuple[str, str]] = [
    ("v1", "Pod"),
    ("v1", "PodTemplate"),
    ("v1", "ReplicationController"),
    ("v1", "Service"),
    ("v1", "Endpoints"),
    ("v1", "Node"),
    ("v1", "Namespace"),
    ("v1", "ConfigMap"),
    ("v1", "Secret"),
    ("v1", "ServiceAccount"),
    ("v1", "PersistentVolume"),
    ("v1", "PersistentVolumeClaim"),
    ("v1", "Event"),
    ("v1", "ResourceQuota"),
    ("v1", "LimitRange"),
    ("v1", "ComponentStatus"),
    ("v1", "Binding"),
    ("v1", "DeleteOptions"),
    ("v1", "Status"),
    ("meta.k8s.io/v1", "DeleteOptions"),
    ("apps/v1", "Deployment"),
    ("apps/v1", "ReplicaSet"),
    ("apps/v1", "StatefulSet"),
    ("apps/v1", "DaemonSet"),
    ("apps/v1", "ControllerRevision"),
    ("batch/v1", "Job"),
    ("batch/v1", "CronJob"),
    ("networking.k8s.io/v1", "NetworkPolicy"),
    ("networking.k8s.io/v1", "Ingress"),
    ("networking.k8s.io/v1", "IngressClass"),
    ("networking.k8s.io/v1", "IPAddress"),
    ("networking.k8s.io/v1", "ServiceCIDR"),
    ("rbac.authorization.k8s.io/v1", "Role"),
    ("rbac.authorization.k8s.io/v1", "RoleBinding"),
    ("rbac.authorization.k8s.io/v1", "ClusterRole"),
    ("rbac.authorization.k8s.io/v1", "ClusterRoleBinding"),
    ("storage.k8s.io/v1", "StorageClass"),
    ("storage.k8s.io/v1", "VolumeAttachment"),
    ("storage.k8s.io/v1", "CSIDriver"),
    ("storage.k8s.io/v1", "CSINode"),
    ("storage.k8s.io/v1", "CSIStorageCapacity"),
    ("storage.k8s.io/v1", "VolumeAttributesClass"),
    ("scheduling.k8s.io/v1", "PriorityClass"),
    ("apiextensions.k8s.io/v1", "CustomResourceDefinition"),
    ("apiregistration.k8s.io/v1", "APIService"),
    ("admissionregistration.k8s.io/v1", "ValidatingWebhookConfiguration"),
    ("admissionregistration.k8s.io/v1", "MutatingWebhookConfiguration"),
    ("admissionregistration.k8s.io/v1", "ValidatingAdmissionPolicy"),
    ("admissionregistration.k8s.io/v1", "ValidatingAdmissionPolicyBinding"),
    ("admissionregistration.k8s.io/v1", "MutatingAdmissionPolicy"),
    ("admissionregistration.k8s.io/v1", "MutatingAdmissionPolicyBinding"),
    ("admissionregistration.k8s.io/v1beta1", "MutatingAdmissionPolicy"),
    ("admissionregistration.k8s.io/v1beta1", "MutatingAdmissionPolicyBinding"),
    ("coordination.k8s.io/v1", "Lease"),
    ("flowcontrol.apiserver.k8s.io/v1", "FlowSchema"),
    ("flowcontrol.apiserver.k8s.io/v1", "PriorityLevelConfiguration"),
    ("certificates.k8s.io/v1", "CertificateSigningRequest"),
    ("certificates.k8s.io/v1", "ClusterTrustBundle"),
    ("certificates.k8s.io/v1", "PodCertificateRequest"),
    ("certificates.k8s.io/v1beta1", "ClusterTrustBundle"),
    ("certificates.k8s.io/v1beta1", "PodCertificateRequest"),
    ("certificates.k8s.io/v1alpha1", "ClusterTrustBundle"),
    ("discovery.k8s.io/v1", "EndpointSlice"),
    ("node.k8s.io/v1", "RuntimeClass"),
    ("authentication.k8s.io/v1", "TokenRequest"),
    ("authentication.k8s.io/v1", "TokenReview"),
    ("authentication.k8s.io/v1", "SelfSubjectReview"),
    ("authorization.k8s.io/v1", "SubjectAccessReview"),
    ("authorization.k8s.io/v1", "SelfSubjectAccessReview"),
    ("authorization.k8s.io/v1", "LocalSubjectAccessReview"),
    ("authorization.k8s.io/v1", "SelfSubjectRulesReview"),
    ("autoscaling/v1", "HorizontalPodAutoscaler"),
    ("autoscaling/v1", "Scale"),
    ("autoscaling/v2", "HorizontalPodAutoscaler"),
    ("policy/v1", "PodDisruptionBudget"),
    ("policy/v1", "Eviction"),
    ("events.k8s.io/v1", "Event"),
    ("resource.k8s.io/v1", "ResourceClaim"),
    ("resource.k8s.io/v1", "ResourceClaimTemplate"),
    ("resource.k8s.io/v1", "DeviceClass"),
    ("resource.k8s.io/v1", "ResourceSlice"),
    ("resource.k8s.io/v1", "DeviceTaintRule"),
    ("resource.k8s.io/v1alpha3", "DeviceTaintRule"),
    ("storagemigration.k8s.io/v1", "StorageVersionMigration"),
]

INT_SCALARS = {
    "int32",
    "int64",
    "uint32",
    "uint64",
    "sint32",
    "sint64",
    "fixed32",
    "fixed64",
    "sfixed32",
    "sfixed64",
}
FLOAT_SCALARS = {"double", "float"}
INT_OR_STRING_FQN = "k8s.io.apimachinery.pkg.util.intstr.IntOrString"
JSON_RAW_FQNS = {
    "k8s.io.apimachinery.pkg.apis.meta.v1.FieldsV1",
    "k8s.io.apimachinery.pkg.runtime.RawExtension",
    "k8s.io.apiextensions_apiserver.pkg.apis.apiextensions.v1.JSON",
    "k8s.io.apiextensions_apiserver.pkg.apis.apiextensions.v1beta1.JSON",
}

COMMENT_RE = re.compile(r"//[^\n]*|/\*.*?\*/", re.DOTALL)
PACKAGE_RE = re.compile(r"^package\s+([\w\.]+)\s*;$")
MESSAGE_OPEN_RE = re.compile(r"^message\s+(\w+)\s*\{(\})?$")
OPT_REP_FIELD_RE = re.compile(
    r"^(optional|repeated)\s+([\w\.]+)\s+(\w+)\s*=\s*(\d+)\s*;$"
)
MAP_FIELD_RE = re.compile(
    r"^map<\s*([^,\s]+)\s*,\s*([^>\s]+)\s*>\s+(\w+)\s*=\s*(\d+)\s*;$"
)
GO_STRUCT_OPEN_RE = re.compile(r"^type\s+(\w+)\s+struct\s*\{")
TYPEMETA_EMBED_RE = re.compile(r"^\s*(?:[\w]+\.)?TypeMeta\b")
JSON_TAG_RE = re.compile(r'json:"([^"]*)"')
PROTO_TAG_RE = re.compile(r'protobuf:"([^"]*)"')


@dataclass(frozen=True)
class FieldDef:
    number: int
    json_name: str
    rust_spec: str
    target_fqn: str | None = None


@dataclass
class MessageDef:
    fqn: str
    short_name: str
    fields: list[FieldDef]
    is_top_level: bool


def parse_semver_suffix(dirname: str, prefix: str) -> tuple[int, ...] | None:
    if not dirname.startswith(prefix):
        return None
    ver = dirname[len(prefix) :]
    m = re.match(r"^v(\d+)\.(\d+)\.(\d+)$", ver)
    if not m:
        return None
    return (int(m.group(1)), int(m.group(2)), int(m.group(3)))


def resolve_gomodcache(explicit: str | None) -> Path:
    if explicit:
        return Path(explicit)
    env_val = os.environ.get("GOMODCACHE")
    if env_val:
        return Path(env_val)
    out = subprocess.check_output(["go", "env", "GOMODCACHE"], text=True).strip()
    if not out:
        raise RuntimeError("`go env GOMODCACHE` returned an empty path")
    return Path(out)


def find_k8s_module_dir(gomodcache: Path, module_name: str, k8s_minor: str) -> Path:
    k8s_dir = gomodcache / "k8s.io"
    if not k8s_dir.is_dir():
        raise FileNotFoundError(
            f"Missing {k8s_dir}; populate Go module cache for k8s.io/* first"
        )

    prefix = f"{module_name}@"
    preferred: list[tuple[tuple[int, ...], Path]] = []
    fallback: list[tuple[tuple[int, ...], Path]] = []

    for entry in os.listdir(k8s_dir):
        ver = parse_semver_suffix(entry, prefix)
        if ver is None:
            continue
        full = k8s_dir / entry
        if not full.is_dir():
            continue
        ver_str = f"v{ver[0]}.{ver[1]}"
        if ver_str == k8s_minor:
            preferred.append((ver, full))
        else:
            fallback.append((ver, full))

    if preferred:
        preferred.sort(key=lambda item: item[0])
        return preferred[-1][1]
    if fallback:
        fallback.sort(key=lambda item: item[0])
        return fallback[-1][1]
    raise FileNotFoundError(
        f"Could not find k8s.io/{module_name}@* under {k8s_dir} (wanted {k8s_minor}.x)"
    )


@dataclass
class GoStructMeta:
    inline_fields: set[int]
    json_renames: dict[int, str]
    omit_zero_fields: set[int]
    has_typemeta: bool


def parse_go_package_meta(pkg_dir: Path) -> dict[str, GoStructMeta]:
    meta: dict[str, GoStructMeta] = {}

    for filename in sorted(os.listdir(pkg_dir)):
        if (
            not filename.endswith(".go")
            or filename.endswith("_test.go")
            or filename == "generated.pb.go"
            or filename.startswith("zz_generated")
        ):
            continue

        content = (pkg_dir / filename).read_text(encoding="utf-8")
        cur_struct: str | None = None
        pending_runtime_object = False

        for raw_line in content.splitlines():
            stripped = raw_line.strip()
            if (
                "+k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object"
                in stripped
            ):
                pending_runtime_object = True
                continue

            if cur_struct is None:
                m_open = GO_STRUCT_OPEN_RE.match(raw_line)
                if m_open:
                    cur_struct = m_open.group(1)
                    st_meta = meta.setdefault(
                        cur_struct,
                        GoStructMeta(
                            inline_fields=set(),
                            json_renames={},
                            omit_zero_fields=set(),
                            has_typemeta=pending_runtime_object,
                        ),
                    )
                    if pending_runtime_object:
                        st_meta.has_typemeta = True
                    pending_runtime_object = False
                    if raw_line.rstrip().endswith("}"):
                        cur_struct = None
                elif stripped and not stripped.startswith("//"):
                    pending_runtime_object = False
                continue

            if raw_line.startswith("}"):
                cur_struct = None
                continue

            if stripped.startswith("//"):
                continue

            st_meta = meta[cur_struct]
            if TYPEMETA_EMBED_RE.match(raw_line):
                st_meta.has_typemeta = True

            if 'protobuf:"' in raw_line and 'json:"' in raw_line:
                pm = PROTO_TAG_RE.search(raw_line)
                jm = JSON_TAG_RE.search(raw_line)
                if pm and jm and pm.group(1) != "-":
                    pparts = pm.group(1).split(",")
                    if len(pparts) >= 2 and pparts[1].isdigit():
                        field_num = int(pparts[1])
                        jparts = jm.group(1).split(",")
                        jname = jparts[0]
                        if jname == "" and "-" not in jparts:
                            st_meta.inline_fields.add(field_num)
                        elif jname and jname != "-":
                            st_meta.json_renames[field_num] = jname
                            decl_tokens = raw_line.split("`", 1)[0].strip().split()
                            if (
                                len(decl_tokens) >= 2
                                and not decl_tokens[1].startswith("*")
                                and "omitempty" in jparts[1:]
                            ):
                                st_meta.omit_zero_fields.add(field_num)

    return meta


def resolve_type_fqn(raw_type: str, proto_pkg: str) -> str:
    if raw_type.startswith("."):
        return raw_type[1:]
    if "." in raw_type:
        return raw_type
    return f"{proto_pkg}.{raw_type}"


def classify_field(
    label: str,
    raw_type: str,
    proto_pkg: str,
    is_inline: bool,
    omit_zero: bool,
) -> tuple[str, str | None]:
    repeated = label == "repeated"

    if raw_type == "string":
        return ("RepStr" if repeated else "Str", None)
    if raw_type == "bool":
        if repeated:
            return ("RepBool", None)
        return ("BoolOmitZero" if omit_zero else "Bool", None)
    if raw_type == "bytes":
        if repeated:
            return ("RepBytes", None)
        return ("BytesOmitEmpty" if omit_zero else "Bytes", None)
    if raw_type in INT_SCALARS:
        if repeated:
            return ("RepInt", None)
        return ("IntOmitZero" if omit_zero else "Int", None)
    if raw_type in FLOAT_SCALARS:
        if repeated:
            return ("RepFloat", None)
        return ("FloatOmitZero" if omit_zero else "Float", None)

    target_fqn = resolve_type_fqn(raw_type, proto_pkg)
    if target_fqn == INT_OR_STRING_FQN:
        return ("RepIntOrString" if repeated else "IntOrString", None)
    if target_fqn in JSON_RAW_FQNS:
        return ("RepJsonRaw" if repeated else "JsonRaw", None)

    if repeated:
        return (f'RepMsg("{target_fqn}")', target_fqn)
    if is_inline:
        return (f'InlineMsg("{target_fqn}")', target_fqn)
    return (f'Msg("{target_fqn}")', target_fqn)


def parse_proto_package(
    pkg_dir: Path,
    go_meta: dict[str, GoStructMeta],
) -> tuple[str, list[MessageDef]]:
    proto_path = pkg_dir / "generated.proto"
    raw = proto_path.read_text(encoding="utf-8")
    cleaned = COMMENT_RE.sub("", raw)

    proto_pkg: str | None = None
    messages: list[MessageDef] = []
    cur_msg: str | None = None
    cur_fields: list[FieldDef] = []

    for raw_line in cleaned.splitlines():
        line = raw_line.strip()
        if not line or line.startswith(("syntax ", "import ", "option ")):
            continue

        m_pkg = PACKAGE_RE.match(line)
        if m_pkg:
            proto_pkg = m_pkg.group(1)
            continue

        m_msg = MESSAGE_OPEN_RE.match(line)
        if m_msg:
            if proto_pkg is None:
                raise ValueError(f"{proto_path}: message before package declaration")
            msg_name = m_msg.group(1)
            st_meta = go_meta.get(msg_name)
            is_top_level = bool(st_meta and st_meta.has_typemeta)
            if m_msg.group(2) == "}":
                messages.append(
                    MessageDef(
                        fqn=f"{proto_pkg}.{msg_name}",
                        short_name=msg_name,
                        fields=[],
                        is_top_level=is_top_level,
                    )
                )
                cur_msg = None
            else:
                cur_msg = msg_name
                cur_fields = []
            continue

        if line == "}":
            if cur_msg is None or proto_pkg is None:
                raise ValueError(f"{proto_path}: unexpected closing brace")
            st_meta = go_meta.get(cur_msg)
            is_top_level = bool(st_meta and st_meta.has_typemeta)
            messages.append(
                MessageDef(
                    fqn=f"{proto_pkg}.{cur_msg}",
                    short_name=cur_msg,
                    fields=cur_fields,
                    is_top_level=is_top_level,
                )
            )
            cur_msg = None
            cur_fields = []
            continue

        if cur_msg is None or proto_pkg is None:
            raise ValueError(f"{proto_path}: unexpected top-level line: {line}")

        st_meta = go_meta.get(cur_msg)

        m_opt = OPT_REP_FIELD_RE.match(line)
        if m_opt:
            label, raw_type, proto_field_name, num_str = m_opt.groups()
            field_num = int(num_str)
            is_inline = bool(st_meta and field_num in st_meta.inline_fields)
            omit_zero = bool(st_meta and field_num in st_meta.omit_zero_fields)
            json_name = (
                st_meta.json_renames.get(field_num, proto_field_name)
                if st_meta
                else proto_field_name
            )
            rust_spec, target_fqn = classify_field(
                label, raw_type, proto_pkg, is_inline, omit_zero
            )
            cur_fields.append(
                FieldDef(
                    number=field_num,
                    json_name=json_name,
                    rust_spec=rust_spec,
                    target_fqn=target_fqn,
                )
            )
            continue

        m_map = MAP_FIELD_RE.match(line)
        if m_map:
            key_type, val_type, proto_field_name, num_str = m_map.groups()
            if key_type != "string":
                raise ValueError(
                    f"{proto_path}: unsupported non-string map key '{key_type}'"
                )
            field_num = int(num_str)
            json_name = (
                st_meta.json_renames.get(field_num, proto_field_name)
                if st_meta
                else proto_field_name
            )
            if val_type == "string":
                rust_spec = "StringMap"
                target_fqn = None
            elif val_type == "bytes":
                rust_spec = "BytesMap"
                target_fqn = None
            else:
                target_fqn = resolve_type_fqn(val_type, proto_pkg)
                rust_spec = f'MsgMap("{target_fqn}")'
            cur_fields.append(
                FieldDef(
                    number=field_num,
                    json_name=json_name,
                    rust_spec=rust_spec,
                    target_fqn=target_fqn,
                )
            )
            continue

        raise ValueError(f"{proto_path}: unparsed field in {cur_msg}: {line}")

    if proto_pkg is None:
        raise ValueError(f"{proto_path}: missing package declaration")
    return proto_pkg, messages


def escape_rust_str(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def build_schema_model(
    gomodcache: Path, k8s_minor: str
) -> tuple[
    list[MessageDef],
    list[tuple[str, str, str]],
    list[tuple[str, str]],
]:
    module_dirs = {
        mod: find_k8s_module_dir(gomodcache, mod, k8s_minor)
        for mod in ("apimachinery", "api", "apiextensions-apiserver", "kube-aggregator")
    }

    all_messages: list[MessageDef] = []
    seen_fqns: set[str] = set()
    gvk_entries: list[tuple[str, str, str]] = []
    seen_gvks: set[tuple[str, str]] = set()

    for mod, rel_pkg, api_versions in PACKAGES:
        pkg_dir = module_dirs[mod] / rel_pkg
        go_meta = parse_go_package_meta(pkg_dir)
        _, pkg_messages = parse_proto_package(pkg_dir, go_meta)

        for msg in pkg_messages:
            if msg.fqn in seen_fqns:
                continue
            seen_fqns.add(msg.fqn)
            all_messages.append(msg)

            if msg.is_top_level:
                for api_ver in api_versions:
                    gvk = (api_ver, msg.short_name)
                    if gvk not in seen_gvks:
                        seen_gvks.add(gvk)
                        gvk_entries.append((api_ver, msg.short_name, msg.fqn))

    # Build short-name fallback table: top-level API kinds take precedence over
    # same-named nested helper structs (e.g. authentication/v1.TokenRequest over
    # storage/v1.TokenRequest), preserving PACKAGES priority order.
    short_map: dict[str, str] = {}
    for msg in all_messages:
        if msg.is_top_level and msg.short_name not in short_map:
            short_map[msg.short_name] = msg.fqn
    for msg in all_messages:
        if msg.short_name not in short_map:
            short_map[msg.short_name] = msg.fqn

    short_entries = sorted(short_map.items(), key=lambda item: item[0])
    gvk_entries.sort(key=lambda item: (item[0], item[1]))

    # Integrity validation
    for msg in all_messages:
        for fld in msg.fields:
            if fld.target_fqn is not None and fld.target_fqn not in seen_fqns:
                raise RuntimeError(
                    f"Schema {msg.fqn} field #{fld.number} ({fld.json_name}) references "
                    f"missing message schema {fld.target_fqn}"
                )

    missing_required = [gvk for gvk in REQUIRED_TOP_LEVEL_GVKS if gvk not in seen_gvks]
    if missing_required:
        raise RuntimeError(
            f"Missing required top-level GVK schemas: {missing_required}"
        )

    return all_messages, gvk_entries, short_entries


def render_rust(
    messages: list[MessageDef],
    gvk_entries: list[tuple[str, str, str]],
    short_entries: list[tuple[str, str]],
) -> str:
    lines: list[str] = [
        "// @generated by scripts/generate-protobuf-schemas.py — DO NOT EDIT BY HAND.",
        "// Regenerate with: python3 scripts/generate-protobuf-schemas.py",
        "// Verify with:     python3 scripts/generate-protobuf-schemas.py --check",
        "",
        "use crate::protobuf::FieldSpec::{self, *};",
        "",
        "pub(crate) type SchemaEntry = (&'static str, &'static [(u32, &'static str, FieldSpec)]);",
        "",
        "pub(crate) static SCHEMAS: &[SchemaEntry] = &[",
    ]

    for msg in messages:
        lines.append("    (")
        lines.append(f'        "{escape_rust_str(msg.fqn)}",')
        if not msg.fields:
            lines.append("        &[],")
        else:
            lines.append("        &[")
            for fld in sorted(msg.fields, key=lambda f: f.number):
                jname = escape_rust_str(fld.json_name)
                lines.append(f'            ({fld.number}, "{jname}", {fld.rust_spec}),')
            lines.append("        ],")
        lines.append("    ),")

    lines.append("];")
    lines.append("")
    lines.append("pub(crate) static GVK_SCHEMAS: &[(&str, &str, &str)] = &[")
    for api_ver, kind, fqn in gvk_entries:
        lines.append(
            f'    ("{escape_rust_str(api_ver)}", "{escape_rust_str(kind)}", "{escape_rust_str(fqn)}"),'
        )
    lines.append("];")
    lines.append("")
    lines.append("pub(crate) static SHORT_NAME_SCHEMAS: &[(&str, &str)] = &[")
    for short_name, fqn in short_entries:
        lines.append(
            f'    ("{escape_rust_str(short_name)}", "{escape_rust_str(fqn)}"),'
        )
    lines.append("];")
    lines.append("")

    raw_rust = "\n".join(lines)
    formatted = subprocess.run(
        ["rustfmt", "--edition", "2021"],
        input=raw_rust,
        text=True,
        capture_output=True,
        check=True,
    )
    return formatted.stdout


def main() -> int:
    repo_root = Path(__file__).resolve().parent.parent
    default_output = repo_root / "crates" / "api-server" / "src" / "protobuf_schemas.rs"

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify that the generated schema file is up to date without modifying it.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=default_output,
        help="Path to generated Rust schema file.",
    )
    parser.add_argument(
        "--gomodcache",
        type=str,
        default=None,
        help="Override Go module cache directory (defaults to $GOMODCACHE or `go env GOMODCACHE`).",
    )
    parser.add_argument(
        "--k8s-minor",
        type=str,
        default="v0.37",
        help="Preferred Kubernetes Go module minor version prefix (default: v0.37).",
    )
    args = parser.parse_args()

    gomodcache = resolve_gomodcache(args.gomodcache)
    messages, gvk_entries, short_entries = build_schema_model(
        gomodcache, args.k8s_minor
    )
    expected = render_rust(messages, gvk_entries, short_entries)

    non_list_gvks = [e for e in gvk_entries if not e[1].endswith("List")]
    distinct_kinds = len({e[1] for e in non_list_gvks})
    stats = (
        f"{len(messages)} proto message schemas, "
        f"{len(gvk_entries)} GVK mappings ({len(non_list_gvks)} non-List across {distinct_kinds} distinct kinds), "
        f"{len(PACKAGES)} packages"
    )

    if args.check:
        if not args.output.is_file():
            print(f"ERROR: {args.output} does not exist", file=sys.stderr)
            return 1
        actual = args.output.read_text(encoding="utf-8")
        if actual != expected:
            diff = difflib.unified_diff(
                actual.splitlines(keepends=True),
                expected.splitlines(keepends=True),
                fromfile=str(args.output),
                tofile=f"{args.output} (expected)",
                n=3,
            )
            sys.stderr.writelines(list(diff)[:200])
            print(
                f"\nERROR: {args.output} is out of date. Run `python3 scripts/generate-protobuf-schemas.py`.",
                file=sys.stderr,
            )
            return 1
        print(f"OK: {args.output} matches generated.proto + Go struct tags ({stats})")
        return 0

    args.output.write_text(expected, encoding="utf-8")
    print(f"Wrote {args.output} ({stats})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
