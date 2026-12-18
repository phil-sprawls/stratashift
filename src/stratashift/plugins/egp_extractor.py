"""SAS Enterprise Guide (.egp) Archive Extractor.

SAS Enterprise Guide `.egp` files are standard ZIP archives containing `project.xml`
(UTF-8 or UTF-16) plus embedded `<CodeTask>` / `code.sas` files and process-flow
dependency links. Desktop and network-drive analysts heavily store their SAS logic in
`.egp` projects rather than standalone `.sas` files.

This extractor uses only the Python standard library (`zipfile` + `xml.etree.ElementTree`)
to unpack `.egp` projects into ordered, clean `.sas` files ready for either Individual
Self-Service Notebook Mode or the enterprise wave-based migration pipeline.
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
import zipfile
from collections import deque
from pathlib import Path

from stratashift.encoding import decode_legacy_bytes
from stratashift.models import EGPExtractionResult, EGPProgramNode

_MAX_EGP_UNCOMPRESSED_BYTES = 50 * 1024 * 1024  # 50 MB Zip-bomb guard
_XML_DANGEROUS_DECL_RE = re.compile(r"<!\s*(?:DOCTYPE|ENTITY)\b", flags=re.IGNORECASE)


def _slugify(label: str, fallback: str) -> str:
    slug = re.sub(r"[^a-zA-Z0-9]+", "_", label.strip().lower()).strip("_")
    return slug[:60] or fallback


def _decode_xml_bytes(raw: bytes) -> str:
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        return raw.decode("utf-16", errors="replace")
    if raw.startswith(b"\xef\xbb\xbf"):
        return raw.decode("utf-8-sig", errors="replace")
    # Heuristic for UTF-16 without BOM
    if b"\x00<\x00" in raw[:200]:
        return raw.decode("utf-16", errors="replace")
    return raw.decode("utf-8", errors="replace")


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _find_child_text(elem: ET.Element, *names: str) -> str:
    wanted = {n.lower() for n in names}
    for child in elem:
        if _local_tag(child.tag).lower() in wanted and child.text:
            return child.text.strip()
    for desc in elem.iter():
        if desc is elem:
            continue
        if _local_tag(desc.tag).lower() in wanted and desc.text and desc.text.strip():
            return desc.text.strip()
    return ""


def _topological_order(
    nodes: list[EGPProgramNode],
    edges: list[tuple[str, str]],
) -> list[EGPProgramNode]:
    """Order extracted EGP code nodes respecting process-flow links when acyclic."""
    by_id = {n.program_id: n for n in nodes}
    indeg: dict[str, int] = {n.program_id: 0 for n in nodes}
    adj: dict[str, list[str]] = {n.program_id: [] for n in nodes}

    for src, dst in edges:
        if src in by_id and dst in by_id and src != dst:
            if dst not in adj[src]:
                adj[src].append(dst)
                indeg[dst] += 1
            if src not in by_id[dst].dependencies:
                by_id[dst].dependencies.append(src)

    queue: deque[str] = deque([n.program_id for n in nodes if indeg[n.program_id] == 0])
    ordered_ids: list[str] = []
    while queue:
        cur = queue.popleft()
        ordered_ids.append(cur)
        for nxt in adj[cur]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                queue.append(nxt)

    # Append any nodes involved in cycles in original discovery order
    seen = set(ordered_ids)
    for n in nodes:
        if n.program_id not in seen:
            ordered_ids.append(n.program_id)

    ordered: list[EGPProgramNode] = []
    for idx, pid in enumerate(ordered_ids, start=1):
        node = by_id[pid]
        node.order_index = idx
        ordered.append(node)
    return ordered


def extract_egp(
    egp_path: Path,
    *,
    output_dir: Path | None = None,
) -> EGPExtractionResult:
    """Extract all embedded SAS programs from a SAS Enterprise Guide `.egp` archive.

    If `output_dir` is provided, writes numbered `.sas` files (`01_<slug>.sas`, ...)
    preserving process-flow execution order.
    """
    egp_file = Path(egp_path)
    if not egp_file.exists():
        raise FileNotFoundError(f"SAS Enterprise Guide project not found: {egp_file}")

    warnings: list[str] = []
    programs: list[EGPProgramNode] = []
    edges: list[tuple[str, str]] = []
    used_zip_members: set[str] = set()

    with zipfile.ZipFile(egp_file, "r") as zf:
        total_uncompressed = sum(info.file_size for info in zf.infolist())
        if total_uncompressed > _MAX_EGP_UNCOMPRESSED_BYTES:
            raise ValueError(
                f"EGP archive uncompressed size ({total_uncompressed} bytes) exceeds 50 MB safety limit."
            )
        members = zf.namelist()
        member_by_lower = {m.lower().replace("\\", "/"): m for m in members}

        # Locate project.xml (case-insensitive)
        xml_member = member_by_lower.get("project.xml")
        if xml_member is None:
            for norm, orig in member_by_lower.items():
                if norm.endswith("/project.xml"):
                    xml_member = orig
                    break

        if xml_member is not None:
            try:
                xml_text = _decode_xml_bytes(zf.read(xml_member))
                if _XML_DANGEROUS_DECL_RE.search(xml_text):
                    warnings.append(
                        "Rejected project.xml containing XML DOCTYPE/ENTITY declaration (XXE/Billion-Laughs protection)."
                    )
                    root = None
                else:
                    root = ET.fromstring(xml_text)

                if root is not None:
                    # Collect process-flow links (<Link From="..." To="..." />)
                    for elem in root.iter():
                        tag = _local_tag(elem.tag).lower()
                        if tag == "link":
                            src = elem.attrib.get("From") or elem.attrib.get("from") or _find_child_text(elem, "From")
                            dst = elem.attrib.get("To") or elem.attrib.get("to") or _find_child_text(elem, "To")
                            if src and dst:
                                edges.append((src.strip(), dst.strip()))

                    # Collect CodeTask / SAS program elements
                    for elem in root.iter():
                        tag = _local_tag(elem.tag).lower()
                        etype = (elem.attrib.get("Type") or elem.attrib.get("type") or "").lower()
                        is_code_task = (
                            "codetask" in etype
                            or "sascode" in etype
                            or tag in ("codetask", "sasprogram", "codeelement")
                        )
                        if not is_code_task:
                            continue

                        pid = (
                            elem.attrib.get("ID")
                            or elem.attrib.get("id")
                            or _find_child_text(elem, "ID")
                            or f"code_{len(programs) + 1}"
                        )
                        label = (
                            elem.attrib.get("Label")
                            or elem.attrib.get("Name")
                            or _find_child_text(elem, "Label", "Name")
                            or pid
                        )
                        flow = _find_child_text(elem, "ProcessFlow", "Container") or "Process Flow"

                        # 1. Check inline <Code> or <TaskCode> text
                        code_text = _find_child_text(elem, "Code", "TaskCode", "Text")

                        # 2. Check sibling member inside zip (e.g. `<pid>/code.sas` or `<FileName>`)
                        if not code_text:
                            candidate_members: list[str] = []
                            explicit_file = _find_child_text(elem, "FileName", "CodeFile", "DNA")
                            if explicit_file:
                                norm_exp = explicit_file.replace("\\", "/").lstrip("/").lower()
                                if norm_exp in member_by_lower:
                                    candidate_members.append(member_by_lower[norm_exp])
                            pid_lower = pid.lower()
                            for norm, orig in member_by_lower.items():
                                if norm.endswith(".sas") and (
                                    norm.startswith(f"{pid_lower}/")
                                    or f"/{pid_lower}/" in f"/{norm}"
                                    or norm == f"{pid_lower}.sas"
                                ):
                                    candidate_members.append(orig)
                            for cand in candidate_members:
                                raw_code = decode_legacy_bytes(zf.read(cand)).strip()
                                if raw_code:
                                    code_text = raw_code
                                    used_zip_members.add(cand)
                                    break

                        if code_text.strip():
                            programs.append(
                                EGPProgramNode(
                                    program_id=pid,
                                    label=label,
                                    process_flow=flow,
                                    code=code_text.strip() + "\n",
                                )
                            )
                        else:
                            warnings.append(
                                f"CodeTask '{label}' ({pid}) references an external file not embedded inside the .egp archive."
                            )
            except ET.ParseError as exc:
                warnings.append(f"Could not parse project.xml ({exc}); falling back to raw .sas members in archive.")
        else:
            warnings.append("project.xml not found inside .egp archive; extracting standalone .sas members.")

        # Fallback / supplement: pick up any embedded .sas files not already claimed by project.xml
        for member in sorted(members):
            if member in used_zip_members:
                continue
            if member.lower().endswith(".sas"):
                raw_code = decode_legacy_bytes(zf.read(member)).strip()
                if not raw_code:
                    continue
                stem = Path(member).stem
                parent = Path(member).parent.name
                label = parent if stem.lower() == "code" and parent else stem
                pid = f"zip_{len(programs) + 1}_{_slugify(label, 'prog')}"
                programs.append(
                    EGPProgramNode(
                        program_id=pid,
                        label=label,
                        process_flow="Archive Members",
                        code=raw_code + "\n",
                    )
                )

    ordered = _topological_order(programs, edges)

    extracted_dir_str = ""
    if output_dir is not None:
        out_root = Path(output_dir)
        out_root.mkdir(parents=True, exist_ok=True)
        extracted_dir_str = str(out_root)
        for node in ordered:
            slug = _slugify(node.label, f"program_{node.order_index}")
            filename = f"{node.order_index:02d}_{slug}.sas"
            node.relative_filename = filename
            header = (
                f"/* Extracted from SAS Enterprise Guide: {egp_file.name}\n"
                f" * Program: {node.label} (ID: {node.program_id}, Flow: {node.process_flow})\n"
                f" */\n"
            )
            dest = (out_root / filename).resolve()
            if not dest.is_relative_to(out_root.resolve()):
                raise ValueError(f"Unsafe extracted path blocked (Zip-Slip protection): {filename}")
            dest.write_text(header + node.code, encoding="utf-8")
    else:
        for node in ordered:
            slug = _slugify(node.label, f"program_{node.order_index}")
            node.relative_filename = f"{node.order_index:02d}_{slug}.sas"

    return EGPExtractionResult(
        egp_path=str(egp_file),
        project_name=egp_file.stem,
        extracted_dir=extracted_dir_str,
        programs=ordered,
        warnings=warnings,
    )
