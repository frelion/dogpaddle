#!/usr/bin/env python3
"""DogPaddle quantitative entropy gate (zero external dependencies).

Subcommands:
    check [--skip-clippy]            Fail if hard limits or ratchet baseline regress.
    report [--json] [--skip-clippy]  Print full baseline->current ledger + git diagnostics.
    ratchet [--init] [--skip-clippy] Tighten entropy-baseline.json downward (or initialize).
"""

from __future__ import annotations

import argparse
import json
import math
import re
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASELINE_PATH = ROOT / "entropy-baseline.json"
CRATES_DIR = ROOT / "crates"
TESTS_DIR = ROOT / "tests"
CONFIG_RS = ROOT / "crates/pgext/src/kernel/config.rs"
DOC_PATHS = [ROOT / "README.md", ROOT / "AGENTS.md", ROOT / "docs/ARCHITECTURE.md", ROOT / "docs/USAGE.md"]
UNSAFE_ALLOWLIST = (
    "crates/pgext/src/kernel/",
    "crates/pgext/src/lib.rs",
    "crates/engine/src/runtime/signal.rs",
    "crates/core/src/types/",
)
KNOWN_NON_GUC = {
    "views", "views_view_id_seq", "view_sources", "view_status", "status", "internal_apply",
    "create_streaming_table", "drop_streaming_table", "refresh_streaming_table",
    "pause_streaming_table", "resume_streaming_table",
    "wait_for_sync", "drop_orphan_slots", "cluster_slots",
    "_bootstrap_progress", "_source_ddl_compatible",
    "version", "_block_direct_dml", "_block_direct_truncate", "_on_ddl_command_end",
    "_on_sql_drop",
}
RATCHET_KEYS = (
    "propagation_cost_pct",
    "rust_clone_pct",
    "py_clone_pct",
    "pub_trait_count",
    "public_guc_count",
    "max_nesting_depth",
    "unexplained_swallow",
)
TOK_RE = re.compile(
    r"[A-Za-z_][A-Za-z0-9_]*|[0-9]+|==|!=|<=|>=|->|=>|::|[{}()\[\];,.+\-*/&|<>]"
)
USE_RE = re.compile(
    r"\buse\s+(crate|dogpaddle_core|dogpaddle_engine)::([A-Za-z0-9_]+)"
)
FN_RE = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:unsafe\s+)?(?:extern\s+\"[^\"]*\"\s+)?fn\s+([A-Za-z0-9_]+)"
)
TRAIT_RE = re.compile(r"\bpub\s+trait\s+([A-Za-z0-9_]+)")
IMPL_RE = re.compile(
    r"\bimpl(?:<[^>]*>)?\s+(?:[A-Za-z0-9_:]+::)?([A-Za-z0-9_]+)(?:<[^>]*>)?\s+for\s+"
)
UNSAFE_BLOCK_RE = re.compile(r"\bunsafe\s*\{")
NESTED_RESULT_RE = re.compile(r"Result<\s*Result<")
SWALLOW_RE = re.compile(r"\blet\s+_\s*=")


def rel(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def strip_rust_comments_and_strings(text: str) -> str:
    """Replace Rust comments and string/char literals with spaces, preserving newlines."""
    out: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            while i < n and text[i] != "\n":
                out.append(" ")
                i += 1
        elif ch == "/" and nxt == "*":
            depth, i = 1, i + 2
            out.extend("  ")
            while i < n and depth > 0:
                if text[i : i + 2] == "/*":
                    depth += 1; i += 2; out.extend("  ")
                elif text[i : i + 2] == "*/":
                    depth -= 1; i += 2; out.extend("  ")
                else:
                    out.append("\n" if text[i] == "\n" else " ")
                    i += 1
        elif ch == "r" and (nxt == "#" or nxt == '"'):
            j = i + 1
            while j < n and text[j] == "#":
                j += 1
            if j < n and text[j] == '"':
                hashes = "#" * (j - i - 1)
                end_tok = '"' + hashes
                out.extend(" " * (j + 1 - i))
                i = j + 1
                while i < n and not text.startswith(end_tok, i):
                    out.append("\n" if text[i] == "\n" else " ")
                    i += 1
                if i < n:
                    out.extend(" " * len(end_tok))
                    i += len(end_tok)
            else:
                out.append(ch); i += 1
        elif ch == '"':
            out.append(" "); i += 1
            while i < n and text[i] != '"':
                if text[i] == "\\" and i + 1 < n:
                    out.append("\n" if text[i + 1] == "\n" else " ")
                    out.append(" "); i += 2
                else:
                    out.append("\n" if text[i] == "\n" else " "); i += 1
            if i < n:
                out.append(" "); i += 1
        elif ch == "'" and i + 2 < n and (text[i + 2] == "'" or text[i + 1] == "\\"):
            end = i + 3 if text[i + 1] != "\\" else i + 4
            out.extend(" " * (min(end, n) - i)); i = min(end, n)
        else:
            out.append(ch); i += 1
    return "".join(out)


def split_prod_test(path: Path) -> tuple[str, str]:
    raw = path.read_text(encoding="utf-8", errors="replace")
    if path.name.endswith("_tests.rs") or path.name == "tests.rs":
        return "", raw
    parts = raw.split("#[cfg(test)]", 1)
    return parts[0], (parts[1] if len(parts) == 2 else "")


def mod_id(path: Path) -> str:
    parts = path.relative_to(ROOT).parts
    crate = parts[1]
    sub = parts[3] if len(parts) > 4 else path.stem
    return f"{crate}::{sub}"


def build_dep_graph(rs_files: list[Path]) -> dict:
    nodes = sorted({mod_id(p) for p in rs_files})
    idx = {m: i for i, m in enumerate(nodes)}
    edge_locs: dict[tuple[str, str], list[str]] = defaultdict(list)
    for p in rs_files:
        src = mod_id(p)
        prod, _ = split_prod_test(p)
        clean = strip_rust_comments_and_strings(prod)
        for ln, line in enumerate(clean.splitlines(), 1):
            for m in USE_RE.finditer(line):
                root_k, target = m.group(1), m.group(2)
                if root_k == "crate":
                    dst = f"{p.relative_to(ROOT).parts[1]}::{target}"
                elif root_k == "dogpaddle_core":
                    dst = f"core::{target}"
                else:
                    dst = f"engine::{target}"
                if dst in idx and dst != src:
                    edge_locs[(src, dst)].append(f"{rel(p)}:{ln}")
    n = len(nodes)
    reach = [[1 if i == j else 0 for j in range(n)] for i in range(n)]
    for u, v in edge_locs:
        reach[idx[u]][idx[v]] = 1
    for k in range(n):
        for i in range(n):
            if reach[i][k]:
                for j in range(n):
                    if reach[k][j]:
                        reach[i][j] = 1
    cycles: list[str] = []
    for i in range(n):
        for j in range(i + 1, n):
            if reach[i][j] and reach[j][i]:
                loc = edge_locs.get((nodes[i], nodes[j]), edge_locs.get((nodes[j], nodes[i]), []))
                hint = f" ({loc[0]})" if loc else ""
                cycles.append(f"{nodes[i]} <-> {nodes[j]}{hint}")
    pc = round(100.0 * sum(sum(r) for r in reach) / max(1, n * n), 2)
    return {
        "cycles": len(cycles),
        "cycle_details": cycles,
        "propagation_cost_pct": pc,
        "edge_pairs": {(u, v) for u, v in edge_locs},
        "module_count": n,
    }


def compute_clones(paths: list[Path], rust_prod: bool, window: int = 30) -> tuple[float, list[str]]:
    seen: dict[int, list[tuple[str, int]]] = defaultdict(list)
    total_toks = 0
    for p in paths:
        if rust_prod:
            prod, _ = split_prod_test(p)
            src = strip_rust_comments_and_strings(prod)
        else:
            raw = p.read_text(encoding="utf-8", errors="replace")
            src = "\n".join(l for l in raw.splitlines() if not l.lstrip().startswith("#"))
        toks = TOK_RE.findall(src)
        total_toks += len(toks)
        name = rel(p)
        for i in range(max(0, len(toks) - window + 1)):
            seen[hash(tuple(toks[i : i + window]))].append((name, i))
    dup_pos: dict[str, set[int]] = defaultdict(set)
    cross: Counter[tuple[str, str]] = Counter()
    for locs in seen.values():
        if len(locs) < 2:
            continue
        files_in = sorted({f for f, _ in locs})
        if len(files_in) > 1:
            for a_i, f1 in enumerate(files_in):
                for f2 in files_in[a_i + 1 :]:
                    cross[(f1, f2)] += 1
        for f, pos in locs:
            dup_pos[f].update(range(pos, pos + window))
    ratio = round(100.0 * sum(len(s) for s in dup_pos.values()) / max(1, total_toks), 2)
    top = [f"{a} <-> {b} ({c} windows)" for (a, b), c in cross.most_common(5)]
    return ratio, top


def audit_traits(rs_files: list[Path]) -> tuple[int, int, list[str]]:
    counts: dict[str, list[int]] = {}
    for p in rs_files:
        prod, _ = split_prod_test(p)
        clean = strip_rust_comments_and_strings(prod)
        for m in TRAIT_RE.finditer(clean):
            counts[m.group(1)] = [0, 0]
    for p in rs_files:
        prod, test = split_prod_test(p)
        for is_test, part in ((False, prod), (True, test)):
            if not part:
                continue
            clean = strip_rust_comments_and_strings(part)
            for m in IMPL_RE.finditer(clean):
                t = m.group(1)
                if t in counts:
                    counts[t][1 if is_test else 0] += 1
    zero_test = [
        f"{t} (prod={pi}, test={ti})"
        for t, (pi, ti) in sorted(counts.items())
        if pi <= 1 and ti == 0
    ]
    return len(counts), len(zero_test), zero_test


def audit_nesting_and_hygiene(rs_files: list[Path]) -> dict:
    deep: list[tuple[int, str]] = []
    nested_res: list[str] = []
    swallows: list[str] = []
    unsafe_bad: list[str] = []
    for p in rs_files:
        prod, _ = split_prod_test(p)
        if not prod:
            continue
        rpath = rel(p)
        raw_lines = prod.splitlines()
        clean_lines = strip_rust_comments_and_strings(prod).splitlines()
        in_allowlist = any(rpath.startswith(a) for a in UNSAFE_ALLOWLIST)
        fn_name: str | None = None
        fn_start, fn_base, depth, max_rel = 0, 0, 0, 0
        for i, clean in enumerate(clean_lines):
            ln = i + 1
            raw = raw_lines[i]
            if NESTED_RESULT_RE.search(clean):
                nested_res.append(f"{rpath}:{ln}")
            if SWALLOW_RE.search(clean):
                prev = raw_lines[i - 1] if i > 0 else ""
                if "//" not in raw and "//" not in prev:
                    swallows.append(f"{rpath}:{ln}")
            if UNSAFE_BLOCK_RE.search(clean):
                if not in_allowlist:
                    unsafe_bad.append(f"{rpath}:{ln} outside unsafe allowlist")
                else:
                    ctx = "\n".join(raw_lines[max(0, i - 4) : i + 1])
                    if "SAFETY:" not in ctx:
                        unsafe_bad.append(f"{rpath}:{ln} missing // SAFETY: comment")
            elif re.search(r"\bunsafe\s+(?:extern\s+\"[^\"]*\"\s+)?fn\b", clean) and not in_allowlist:
                unsafe_bad.append(f"{rpath}:{ln} unsafe fn outside allowlist")
            if fn_name is None:
                m = FN_RE.match(clean)
                if m and not clean.rstrip().endswith(";"):
                    fn_name, fn_start, fn_base, max_rel = m.group(1), ln, depth, 0
            opens, closes = clean.count("{"), clean.count("}")
            if fn_name is not None:
                depth += opens
                max_rel = max(max_rel, depth - fn_base)
                depth -= closes
                if depth <= fn_base and (opens > 0 or max_rel > 0):
                    deep.append((max(0, max_rel - 1), f"{rpath}:{fn_start} fn {fn_name}"))
                    fn_name = None
            else:
                depth += opens - closes
    deep.sort(reverse=True)
    return {
        "max_nesting_depth": deep[0][0] if deep else 0,
        "top_nesting": [f"depth={d} {loc}" for d, loc in deep[:5]],
        "nested_result": len(nested_res),
        "nested_result_details": nested_res[:10],
        "unexplained_swallow": len(swallows),
        "swallow_details": swallows[:10],
        "unsafe_violations": len(unsafe_bad),
        "unsafe_details": unsafe_bad[:10],
    }


def parse_gucs() -> tuple[set[str], set[str]]:
    src = CONFIG_RS.read_text(encoding="utf-8")
    public_gucs: set[str] = set()
    hidden_gucs: set[str] = set()
    for m in re.finditer(r"GucRegistry::define_\w+_guc\s*\((.*?)\);", src, re.S):
        body = m.group(1)
        name_m = re.search(r'c"dogpaddle\.([a-z0-9_]+)"', body)
        if not name_m:
            continue
        name = name_m.group(1)
        if "NO_SHOW_ALL" in body:
            hidden_gucs.add(name)
        else:
            public_gucs.add(name)
    return public_gucs, hidden_gucs


def audit_docs() -> tuple[int, int, list[str]]:
    issues: list[str] = []
    md_files = [p for p in ROOT.glob("*.md")] + list((ROOT / "docs").rglob("*.md"))
    if len(md_files) > 4:
        issues.append(f"markdown doc count {len(md_files)} > 4: {[rel(p) for p in md_files]}")
    public_gucs, hidden_gucs = parse_gucs()
    all_gucs = public_gucs | hidden_gucs
    doc_txt = "\n".join(p.read_text(encoding="utf-8") for p in DOC_PATHS if p.exists())
    guc_doc = set(re.findall(r"dogpaddle\.([a-z0-9_]+)", doc_txt))
    for missing in sorted(public_gucs - guc_doc):
        issues.append(f"undocumented public GUC: dogpaddle.{missing}")
    for stale in sorted(guc_doc - all_gucs - KNOWN_NON_GUC):
        issues.append(f"stale/unknown identifier in docs: dogpaddle.{stale}")
    for bad in sorted(g for g in public_gucs if g.endswith(("_kb", "_bytes"))):
        issues.append(f"inconsistent unit in public GUC (use _mb): dogpaddle.{bad}")
    return len(public_gucs), len(issues), issues


def run_clippy_cognitive() -> tuple[int, list[str]]:
    proc = subprocess.run(
        ["cargo", "clippy", "--workspace", "--all-targets", "--", "-D", "clippy::cognitive_complexity", "-D", "warnings"],
        cwd=ROOT, text=True, capture_output=True,
    )
    if proc.returncode == 0:
        return 0, []
    hits = [
        line.strip()
        for line in proc.stderr.splitlines()
        if "cognitive complexity" in line or "-->" in line
    ]
    return max(1, sum(1 for l in hits if "cognitive complexity" in l)), hits[:12]


def git_diagnostics(edge_pairs: set[tuple[str, str]]) -> dict:
    try:
        log = subprocess.check_output(
            ["git", "log", "-n", "20", "--name-only", "--pretty=format:---COMMIT---"],
            cwd=ROOT, text=True, stderr=subprocess.DEVNULL,
        )
    except Exception:
        return {"git_change_entropy_bits": 0.0, "implicit_cochanges": []}
    commits: list[list[str]] = []
    cur: list[str] = []
    for line in log.splitlines():
        if line == "---COMMIT---":
            if cur:
                commits.append(cur)
            cur = []
        elif line.strip():
            cur.append(line.strip())
    if cur:
        commits.append(cur)
    entropies: list[float] = []
    cochange: Counter[tuple[str, str]] = Counter()
    for files in commits:
        mods = Counter(
            f"{f.split('/')[1]}::{f.split('/')[3]}" if f.startswith("crates/") and len(f.split("/")) > 3 else f.split("/")[0]
            for f in files
        )
        tot = sum(mods.values())
        h = -sum((c / tot) * math.log2(c / tot) for c in mods.values()) if tot > 1 else 0.0
        entropies.append(h)
        uniq = sorted({f for f in files if f.endswith(".rs") and (ROOT / f).exists()})
        if len(uniq) <= 15:
            for i, f1 in enumerate(uniq):
                for f2 in uniq[i + 1 :]:
                    m1, m2 = mod_id(ROOT / f1), mod_id(ROOT / f2)
                    if m1 != m2 and (m1, m2) not in edge_pairs and (m2, m1) not in edge_pairs:
                        cochange[(f1, f2)] += 1
    avg_h = round(sum(entropies) / max(1, len(entropies)), 2)
    return {
        "git_change_entropy_bits": avg_h,
        "implicit_cochanges": [f"{a} <-> {b} ({c} commits)" for (a, b), c in cochange.most_common(5)],
    }


def audit_test_harness(py_files: list[Path]) -> tuple[int, list[str]]:
    """Enforce that only tests/harness.py manages PG clusters (initdb/pg_ctl)."""
    bad: list[str] = []
    pat = re.compile(r"""["'](?:initdb|pg_ctl)["']""")
    for p in py_files:
        if p.name == "harness.py":
            continue
        for lineno, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
            stripped = line.lstrip()
            if stripped.startswith("#"):
                continue
            if pat.search(line):
                bad.append(f"{rel(p)}:{lineno}: direct initdb/pg_ctl outside harness.py")
    return len(bad), bad[:10]


def collect(skip_clippy: bool) -> dict:
    rs_files = sorted(CRATES_DIR.rglob("*.rs"))
    py_files = sorted(TESTS_DIR.glob("*.py"))
    dep = build_dep_graph(rs_files)
    rust_clone_pct, rust_top_clones = compute_clones(rs_files, rust_prod=True)
    py_clone_pct, py_top_clones = compute_clones(py_files, rust_prod=False)
    trait_cnt, zero_test_cnt, zero_test_details = audit_traits(rs_files)
    hyg = audit_nesting_and_hygiene(rs_files)
    public_guc_cnt, doc_drift, doc_details = audit_docs()
    harness_bad, harness_details = audit_test_harness(py_files)
    if skip_clippy:
        cog_cnt, cog_details = 0, ["skipped (--skip-clippy)"]
    else:
        cog_cnt, cog_details = run_clippy_cognitive()
    diag = git_diagnostics(dep["edge_pairs"])
    metrics = {
        "cycles": dep["cycles"],
        "cognitive_complexity": cog_cnt,
        "unsafe_violations": hyg["unsafe_violations"],
        "doc_drift": doc_drift,
        "nested_result": hyg["nested_result"],
        "zero_test_single_impl_traits": zero_test_cnt,
        "test_harness_violations": harness_bad,
        "propagation_cost_pct": dep["propagation_cost_pct"],
        "rust_clone_pct": rust_clone_pct,
        "py_clone_pct": py_clone_pct,
        "pub_trait_count": trait_cnt,
        "public_guc_count": public_guc_cnt,
        "max_nesting_depth": hyg["max_nesting_depth"],
        "unexplained_swallow": hyg["unexplained_swallow"],
    }
    details = {
        "cycles": dep["cycle_details"],
        "cognitive_complexity": cog_details,
        "unsafe_violations": hyg["unsafe_details"],
        "doc_drift": doc_details,
        "nested_result": hyg["nested_result_details"],
        "zero_test_single_impl_traits": zero_test_details,
        "test_harness_violations": harness_details,
        "rust_top_clones": rust_top_clones,
        "py_top_clones": py_top_clones,
        "top_nesting": hyg["top_nesting"],
        "unexplained_swallow": hyg["swallow_details"],
        "module_count": dep["module_count"],
        "diagnostics": diag,
    }
    return {"metrics": metrics, "details": details}


def load_baseline() -> dict | None:
    return json.loads(BASELINE_PATH.read_text(encoding="utf-8")) if BASELINE_PATH.exists() else None


def evaluate(data: dict, base: dict | None, skip_clippy: bool) -> tuple[list[str], list[str]]:
    m, d = data["metrics"], data["details"]
    hard_keys = [
        "cycles",
        "unsafe_violations",
        "doc_drift",
        "nested_result",
        "zero_test_single_impl_traits",
        "test_harness_violations",
    ]
    if not skip_clippy:
        hard_keys.insert(1, "cognitive_complexity")
    hard_fails = [k for k in hard_keys if m[k] != 0]
    ratc_fails = [k for k in RATCHET_KEYS if base is not None and k in base and m[k] > base[k]]
    return hard_fails, ratc_fails


def print_ledger(data: dict, base: dict | None, skip_clippy: bool, show_diag: bool) -> int:
    m, d = data["metrics"], data["details"]
    hard_fails, ratc_fails = evaluate(data, base, skip_clippy)
    print("=== DogPaddle Entropy Gate ===")
    for k in (
        "cycles",
        "cognitive_complexity",
        "unsafe_violations",
        "doc_drift",
        "nested_result",
        "zero_test_single_impl_traits",
        "test_harness_violations",
    ):
        status = "SKIP" if (k == "cognitive_complexity" and skip_clippy) else ("PASS" if m[k] == 0 else "FAIL")
        extra = f" -> {'; '.join(d[k][:3])}" if status == "FAIL" and d[k] else ""
        print(f"[HARD] {k:28s}: {m[k]:6}  (limit: 0)    {status}{extra}")
    for k in RATCHET_KEYS:
        b = base.get(k, m[k]) if base else m[k]
        status = "PASS" if m[k] <= b else "REGR"
        hint = ""
        if k == "rust_clone_pct" and d["rust_top_clones"]:
            hint = f"  (top: {d['rust_top_clones'][0]})"
        elif k == "py_clone_pct" and d["py_top_clones"]:
            hint = f"  (top: {d['py_top_clones'][0]})"
        elif k == "max_nesting_depth" and d["top_nesting"]:
            hint = f"  (top: {d['top_nesting'][0]})"
        elif k == "unexplained_swallow" and status == "REGR" and d["unexplained_swallow"]:
            hint = f" -> {'; '.join(d['unexplained_swallow'][:3])}"
        print(f"[RATC] {k:28s}: {m[k]:6}  (base: {b:6})  {status}{hint}")
    if show_diag:
        dg = d["diagnostics"]
        print("--- Diagnostics (non-blocking) ---")
        print(f"[DIAG] git_change_entropy_bits     : {dg['git_change_entropy_bits']} bits (last 20 commits)")
        for item in dg["implicit_cochanges"]:
            print(f"[DIAG] implicit_cochange           : {item}")
    print("-" * 52)
    if hard_fails or ratc_fails:
        print(f"RESULT: FAIL (hard={len(hard_fails)}, ratchet_regressions={len(ratc_fails)})")
        return 1
    print("RESULT: PASS")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="DogPaddle quantitative entropy gate")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("check", "report", "ratchet"):
        p = sub.add_parser(name)
        p.add_argument("--skip-clippy", action="store_true")
        if name == "report":
            p.add_argument("--json", action="store_true")
        if name == "ratchet":
            p.add_argument("--init", action="store_true")
    args = parser.parse_args()
    data = collect(args.skip_clippy)
    base = load_baseline()
    if args.cmd == "report":
        if args.json:
            print(json.dumps({"baseline": base, **data}, indent=2))
            return 0
        print_ledger(data, base, args.skip_clippy, show_diag=True)
        return 0
    if args.cmd == "check":
        if base is None:
            print("entropy-baseline.json missing; run `python3 scripts/entropy.py ratchet --init`", file=sys.stderr)
            return 1
        return print_ledger(data, base, args.skip_clippy, show_diag=False)
    # ratchet
    if args.init:
        BASELINE_PATH.write_text(json.dumps(data["metrics"], indent=2) + "\n", encoding="utf-8")
        print(f"Initialized {rel(BASELINE_PATH)}")
        print_ledger(data, data["metrics"], args.skip_clippy, show_diag=False)
        return 0
    hard_fails, ratc_fails = evaluate(data, base, args.skip_clippy)
    if hard_fails or ratc_fails:
        return print_ledger(data, base, args.skip_clippy, show_diag=False)
    new_base = dict(data["metrics"])
    BASELINE_PATH.write_text(json.dumps(new_base, indent=2) + "\n", encoding="utf-8")
    print(f"Ratcheted {rel(BASELINE_PATH)}:")
    print_ledger(data, new_base, args.skip_clippy, show_diag=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
