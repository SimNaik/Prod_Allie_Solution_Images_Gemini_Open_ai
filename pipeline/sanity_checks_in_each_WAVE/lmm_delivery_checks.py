"""LMM URLs, material_id, content_id, duplicates on delivery text."""

from __future__ import annotations

import sys as _sys
from pathlib import Path as _BootPath
_boot = _BootPath(__file__).resolve().parent
while _boot.name != "pipeline" and _boot != _boot.parent:
    _boot = _boot.parent
if str(_boot) not in _sys.path:
    _sys.path.insert(0, str(_boot))
import repo_root as _repo_root
_repo_root.install()

import json
import re
from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import normalize_field
from sanity_checks_in_each_WAVE.findings import SanityFinding
from sanity_checks_in_each_WAVE.solution_compare import solution_image_template
from sanity_checks_in_each_WAVE.working_join import identity_columns, merge_eng_with_working
from lmm_diagram2 import DIAGRAM2_PLACEHOLDER_RE, EXTRA_DIAGRAM_PLACEHOLDER_RE
from wave_delivery_export import LMM_MATERIAL_IN_URL_RE, lmm_urls_in_solution_text

ALLOWED_URL_SUBSTRINGS = ("lmm-bucket",)


def _parse_inline_map(raw: str) -> dict[str, dict[str, str]] | None:
    text = normalize_field(raw)
    if not text:
        return {}
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict):
        return None
    return {str(k): v for k, v in data.items() if isinstance(v, dict)}


def check_lmm_url_allowlist(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    bad: list[dict[str, str]] = []
    for _, row in eng.iterrows():
        for url in lmm_urls_in_solution_text(normalize_field(row.get("llm_solution_text_with_images"))):
            if not any(token in url.lower() for token in ALLOWED_URL_SUBSTRINGS):
                bad.append(
                    {
                        "question_id": normalize_field(row.get("question_id")),
                        "version_id": normalize_field(row.get("version_id")),
                        "url": url[:120],
                    }
                )
    if not bad:
        return []
    return [
        SanityFinding(
            "lmm_url_not_allowlisted",
            "error",
            "Solution contains http URL that is not an allowed LMM CDN host",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_content_id_matches_url(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    bad: list[dict[str, Any]] = []
    for _, row in eng.iterrows():
        parsed = _parse_inline_map(row.get("inline_image_content_ids"))
        if parsed is None:
            continue
        for _idx, entry in parsed.items():
            url = normalize_field(entry.get("url"))
            cid = normalize_field(entry.get("content_id"))
            if not url:
                continue
            match = LMM_MATERIAL_IN_URL_RE.search(url)
            if match and cid and match.group(1).lower() != cid.lower():
                bad.append(
                    {
                        "question_id": normalize_field(row.get("question_id")),
                        "version_id": normalize_field(row.get("version_id")),
                        "content_id": cid,
                        "url_uuid": match.group(1),
                    }
                )
    if not bad:
        return []
    return [
        SanityFinding(
            "content_id_url_uuid_mismatch",
            "error",
            "inline_image_content_ids content_id does not match UUID in URL path",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def _qv_from_mapping_key(key: str) -> tuple[str, str]:
    from duplicate_mapping import MAPPING_ID_SEP

    text = normalize_field(key)
    if not text:
        return "", ""
    if MAPPING_ID_SEP in text:
        q, v = text.split(MAPPING_ID_SEP, 1)
        return normalize_field(q), normalize_field(v)
    return text, ""


def _secondary_delivery_context(
    eng: pd.DataFrame,
    working: pd.DataFrame | None,
) -> tuple[set[tuple[str, str]], dict[tuple[str, str], str]]:
    """Eng_final identities that are duplicate-mapping secondaries and their primary_key."""
    is_secondary: set[tuple[str, str]] = set()
    primary_key_by_identity: dict[tuple[str, str], str] = {}

    if working is not None and not working.empty:
        w = identity_columns(working)
        for _, row in w.iterrows():
            q, v = row["_q"], row["_v"]
            if not q or not v:
                continue
            role = normalize_field(row.get("duplicate_mapping_role"))
            if role == "secondary_shipped":
                is_secondary.add((q, v))
                pk = normalize_field(row.get("secondary_duplicate_primary_key"))
                if pk:
                    primary_key_by_identity[(q, v)] = pk

    try:
        from duplicate_mapping import is_secondary_mapping_id, primary_key_for_secondary

        for _, row in eng.iterrows():
            q = normalize_field(row.get("question_id"))
            v = normalize_field(row.get("version_id"))
            if not q or not v:
                continue
            ident = (q, v)
            if not is_secondary_mapping_id(q, v):
                continue
            is_secondary.add(ident)
            if ident not in primary_key_by_identity:
                pk = primary_key_for_secondary(q, v)
                if pk:
                    primary_key_by_identity[ident] = pk
    except FileNotFoundError:
        pass

    return is_secondary, primary_key_by_identity


def _duplicate_url_group_explained_by_mapping(
    ids: list[tuple[str, str]],
    *,
    is_secondary: set[tuple[str, str]],
    primary_key_by_identity: dict[tuple[str, str], str],
) -> bool:
    """
    True when shared URL is expected: secondaries copied primary delivery (same LMM URLs).

    Multiple primary-pipeline rows sharing a URL is still flagged.
    """
    if len(ids) <= 1:
        return True
    primaries = [i for i in ids if i not in is_secondary]
    secondaries = [i for i in ids if i in is_secondary]

    if not secondaries:
        return False

    if not primaries:
        primary_keys = {primary_key_by_identity.get(s, "") for s in secondaries}
        primary_keys.discard("")
        return len(primary_keys) <= 1

    primary_set = set(primaries)
    for s in secondaries:
        pk = primary_key_by_identity.get(s, "")
        if not pk:
            return False
        pq, pv = _qv_from_mapping_key(pk)
        if not pq or not pv or (pq, pv) not in primary_set:
            return False
    return True


def check_duplicate_urls_in_eng_final(
    eng: pd.DataFrame,
    working: pd.DataFrame | None = None,
    *,
    max_samples: int = 5,
) -> list[SanityFinding]:
    is_secondary, primary_key_by_identity = _secondary_delivery_context(eng, working)
    url_to_ids: dict[str, list[tuple[str, str]]] = {}
    for _, row in eng.iterrows():
        q = normalize_field(row.get("question_id"))
        v = normalize_field(row.get("version_id"))
        for url in lmm_urls_in_solution_text(normalize_field(row.get("llm_solution_text_with_images"))):
            url_to_ids.setdefault(url, []).append((q, v))
    dupes = {u: ids for u, ids in url_to_ids.items() if len(ids) > 1}
    unexplained: dict[str, list[tuple[str, str]]] = {}
    for url, ids in dupes.items():
        if not _duplicate_url_group_explained_by_mapping(
            ids,
            is_secondary=is_secondary,
            primary_key_by_identity=primary_key_by_identity,
        ):
            unexplained[url] = ids
    if not unexplained:
        return []
    sample = [
        {"url": u[:80], "n_rows": len(ids), "sample": ids[:3]}
        for u, ids in list(unexplained.items())[:max_samples]
    ]
    return [
        SanityFinding(
            "duplicate_lmm_url_across_rows",
            "warn",
            "Same LMM PNG URL on multiple Eng_final rows (excluding duplicate-mapping primary+secondary copies)",
            count=len(unexplained),
            sample=sample,
        )
    ]


def check_material_id_and_solution_final_drift(
    eng: pd.DataFrame, working: pd.DataFrame, *, max_samples: int = 5
) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    merged = merge_eng_with_working(eng, working)
    if merged.empty:
        return findings

    no_mat: list[dict[str, str]] = []
    drift: list[dict[str, str]] = []
    png_only: list[dict[str, str]] = []

    for _, row in merged.iterrows():
        q = row["_q"]
        v = row["_v"]
        ident = {"question_id": q, "version_id": v}
        mat = normalize_field(row.get("material_id"))
        if not mat:
            no_mat.append(ident)

        lmm_st = normalize_field(row.get("lmm_upload_status"))
        if lmm_st == "uploaded_png_only":
            png_only.append(ident)

        sf = normalize_field(row.get("solution_final"))
        delivered = normalize_field(row.get("llm_solution_text_with_images"))
        if sf and delivered and solution_image_template(sf) != solution_image_template(delivered):
            drift.append(ident)

    if no_mat:
        findings.append(
            SanityFinding(
                "missing_material_id_on_shipped_row",
                "warn",
                "Eng_final row has no material_id on working join",
                count=len(no_mat),
                sample=no_mat[:max_samples],
            )
        )
    if drift:
        findings.append(
            SanityFinding(
                "solution_final_drift_from_eng_final",
                "error",
                "solution_final template in working differs from Eng_final delivery text",
                count=len(drift),
                sample=drift[:max_samples],
            )
        )
    if png_only:
        findings.append(
            SanityFinding(
                "shipped_row_uploaded_png_only",
                "warn",
                "Row in Eng_final has lmm_upload_status=uploaded_png_only (SVG secondary failed)",
                count=len(png_only),
                sample=png_only[:max_samples],
            )
        )
    return findings


def check_diagram_2_placeholder_in_eng_final(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    """Block handoff when any extra-diagram token (<diagram_n>, n≥2) survived LMM / Eng_final."""
    bad: list[dict[str, str]] = []
    for _, row in eng.iterrows():
        text = normalize_field(row.get("llm_solution_text_with_images"))
        tokens = sorted(
            {
                m.group(0)
                for m in EXTRA_DIAGRAM_PLACEHOLDER_RE.finditer(text or "")
                if int(m.group(1)) >= 2
            }
        )
        if tokens:
            bad.append(
                {
                    "question_id": normalize_field(row.get("question_id")),
                    "version_id": normalize_field(row.get("version_id")),
                    "token": tokens[0],
                }
            )
    if not bad:
        return []
    return [
        SanityFinding(
            "diagram_2_placeholder_in_eng_final",
            "error",
            "Eng_final still contains <diagram_n> for n≥2; run lmm-diagram2 (handles slots 2+) "
            "and re-export Eng_final",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_diagram2_checkpoint_vs_eng_final(
    wdir: Path, eng: pd.DataFrame, *, max_samples: int = 5
) -> list[SanityFinding]:
    """Rows with uploaded lmm_diagram2 must have both URLs in Eng_final delivery text."""
    wdir = Path(wdir)
    ck_path = wdir / "lmm_diagram2_checkpoint.csv"
    if not ck_path.is_file() or eng.empty:
        return []

    ck = pd.read_csv(ck_path, low_memory=False)
    if ck.empty or "lmm_diagram2_upload_status" not in ck.columns:
        return []

    uploaded = ck[ck["lmm_diagram2_upload_status"].astype(str).eq("uploaded")]
    if uploaded.empty:
        return []

    eng_by_key: dict[tuple[str, str], pd.Series] = {}
    for _, row in eng.iterrows():
        q = normalize_field(row.get("question_id"))
        v = normalize_field(row.get("version_id"))
        if q and v:
            eng_by_key[(q, v)] = row

    bad: list[dict[str, Any]] = []
    for _, drow in uploaded.iterrows():
        q = normalize_field(drow.get("question_id"))
        v = normalize_field(drow.get("version_id"))
        url2 = normalize_field(drow.get("lmm_diagram2_png_url"))
        gds = normalize_field(drow.get("gds_id"))
        erow = eng_by_key.get((q, v))
        if erow is None:
            bad.append({"gds_id": gds, "question_id": q, "version_id": v, "issue": "row_missing_from_eng_final"})
            continue
        sol = normalize_field(erow.get("llm_solution_text_with_images"))
        if DIAGRAM2_PLACEHOLDER_RE.search(sol):
            bad.append({"gds_id": gds, "question_id": q, "version_id": v, "issue": "diagram_2_placeholder"})
            continue
        urls = lmm_urls_in_solution_text(sol)
        if url2 and url2 not in sol:
            bad.append({"gds_id": gds, "question_id": q, "version_id": v, "issue": "diagram2_url_missing"})
        elif url2 and len(urls) < 2:
            bad.append(
                {
                    "gds_id": gds,
                    "question_id": q,
                    "version_id": v,
                    "issue": f"only_{len(urls)}_lmm_url_in_text",
                }
            )

    if not bad:
        return []
    return [
        SanityFinding(
            "diagram2_checkpoint_eng_final_mismatch",
            "error",
            "lmm_diagram2_checkpoint uploaded rows are not fully reflected in Eng_final",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


_MALFORMED_INLINE_LMM_URL_RE = re.compile(
    r"original\.png[A-Z][a-z]{1,12}",
    re.IGNORECASE,
)


def check_bare_vs_markdown_urls(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    """Policy: prefer markdown images; warn if bare lmm URL remains (not inside ![]())."""
    from wave_delivery_export import LMM_URL_RE, MARKDOWN_IMAGE_RE

    bare: list[dict[str, str]] = []
    for _, row in eng.iterrows():
        text = normalize_field(row.get("llm_solution_text_with_images"))
        md_urls = {m.group(1) for m in MARKDOWN_IMAGE_RE.finditer(text)}
        for m in LMM_URL_RE.finditer(text):
            url = m.group(0).rstrip(".,;")
            if "lmm-bucket" not in url.lower():
                continue
            if url not in md_urls:
                bare.append(
                    {
                        "question_id": normalize_field(row.get("question_id")),
                        "version_id": normalize_field(row.get("version_id")),
                    }
                )
                break
    if not bare:
        return []
    return [
        SanityFinding(
            "bare_lmm_url_not_markdown",
            "warn",
            "Eng_final has bare LMM URL not wrapped as ![](url)",
            count=len(bare),
            sample=bare[:max_samples],
        )
    ]


def check_inline_lmm_url_wellformed(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    """Catch glued lead-in prose on ``.../original.png`` inside inline_image_content_ids."""
    bad: list[dict[str, str]] = []
    for _, row in eng.iterrows():
        parsed = _parse_inline_map(row.get("inline_image_content_ids"))
        if not parsed:
            continue
        for entry in parsed.values():
            url = normalize_field(entry.get("url"))
            if url and _MALFORMED_INLINE_LMM_URL_RE.search(url):
                bad.append(
                    {
                        "question_id": normalize_field(row.get("question_id")),
                        "version_id": normalize_field(row.get("version_id")),
                        "url_tail": url[-48:],
                    }
                )
                break
    if not bad:
        return []
    return [
        SanityFinding(
            "inline_lmm_url_malformed_suffix",
            "error",
            "inline_image_content_ids URL has prose glued after original.png (e.g. pngBecause)",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_inline_map_matches_markdown_delivery(
    eng: pd.DataFrame, *, max_samples: int = 5
) -> list[SanityFinding]:
    """inline map URLs must equal LMM URLs extracted from llm_solution_text_with_images markdown."""
    from wave_delivery_export import MARKDOWN_IMAGE_RE, sanitize_lmm_cdn_url

    bad: list[dict[str, Any]] = []
    for _, row in eng.iterrows():
        parsed = _parse_inline_map(row.get("inline_image_content_ids"))
        if not parsed:
            continue
        inline_urls = [
            sanitize_lmm_cdn_url(normalize_field(entry.get("url")))
            for entry in (
                parsed[k]
                for k in sorted(parsed.keys(), key=lambda x: int(x) if str(x).isdigit() else x)
            )
            if normalize_field(entry.get("url"))
        ]
        text = normalize_field(row.get("llm_solution_text_with_images"))
        md_urls = [sanitize_lmm_cdn_url(m.group(1)) for m in MARKDOWN_IMAGE_RE.finditer(text)]
        if md_urls and inline_urls and md_urls != inline_urls:
            bad.append(
                {
                    "question_id": normalize_field(row.get("question_id")),
                    "version_id": normalize_field(row.get("version_id")),
                    "inline": inline_urls,
                    "markdown": md_urls,
                }
            )
    if not bad:
        return []
    return [
        SanityFinding(
            "inline_map_markdown_url_mismatch",
            "error",
            "inline_image_content_ids URLs differ from ![](...) URLs in delivery text",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


check_inline_map_markdown_url_mismatch = check_inline_map_matches_markdown_delivery
check_inline_lmm_url_malformed_suffix = check_inline_lmm_url_wellformed
