# Work Record — T7 Step 1: `ADR-003` (Engine, Pinned Versions, Fabric / Power BI Layout)

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: `docs/proposals/2026-12-21-handoff-to-code.md` task T7, step 1 (the file is on the T1 branch). The project lead chose **PySpark + `delta-spark`** as the transformation engine.
- **Branch / base / commit**: `docs/t7-adr-003-engine-layout` from `main` @ `d06af87`; commit `5b54244` (4 files, +191 / −7)
- **Status**: Pushed. **Not merged.** `ADR-003` is `Proposed`. Two gates are open: the smoke test in `ADR-003` §2.4 has **never been run**, and a cross-model review is required (`AGENTS.md` §5.6).

## 1. Goal and scope
Fix three things before either A/B benchmark branch is opened, so both arms solve the same problem: the engine, the versions, and where Fabric / Power BI items live in the repository. Docs and config only — no pipeline code, no change to `requirements.txt`, workflows or `src/`.

T7 steps 2–4 (smoke test, `src/quality/contracts.py` skeleton, frozen acceptance tests, opening `feat/impl-gemini` / `feat/impl-claude`) are **not** part of this record and have not been started.

## 2. Starting state and evidence
- `docs/PLAN.md` said "DuckDB / PySpark" without choosing, and listed flat files (`fabric/notebooks/*.py`, `powerbi/semantic_model/`) that do not match Fabric's Git format.
- Facts read from official pages on 2026-12-21 (handoff working rule 5):

| Fact | Value | Source |
| :-- | :-- | :-- |
| Fabric default runtime | Runtime 2.0, GA, end of support 2028-08-31 | Microsoft Learn: `fabric/data-engineering/runtime`, `runtime-2-0`, `lifecycle` |
| Runtime 2.0 components | Spark 4.1, Delta Lake 4.2, Python 3.13, Java 21 | same |
| Runtime 1.3 | Spark 3.5.5, Delta 3.2, Python 3.11, Java 11; end of support announced, long-term support to March 2027 | `runtime-1-3`, `lifecycle` |
| `delta-spark` 4.2.x | only `4.2.0`; `requires_dist`: `pyspark<=4.1.1,>=4.0.1` | PyPI JSON API |
| `pyspark` 4.1.x | `4.1.0` … `4.1.4`; `4.1.1` not yanked, `requires_python >=3.10` | PyPI JSON API |
| Latest releases (for the "not latest" decision) | `pyspark` 4.3.0, `delta-spark` 4.5.0, `ruff` 0.17.8, `fabric-cicd` 1.6.0 | PyPI JSON API |
| Fabric notebook Git format | `<DisplayName>.Notebook/` with `.platform` + `notebook-content.py` | Microsoft Learn: `cicd/git-integration/source-code-format`, `notebook-source-control-deployment` |
| Power BI project | `<Name>.pbip`, `<Name>.SemanticModel/`, `<Name>.Report/` | Microsoft Learn: `power-bi/developer/projects/projects-overview`, `projects-dataset` |

- The lead's workstation (Windows 11): **Java 11, no Docker, no WSL**, project venv on Python 3.12.4 → the pinned stack cannot run there.

Reproduce the PyPI facts (no personal data is sent):
```bash
curl -s https://pypi.org/pypi/delta-spark/4.2.0/json | python -c "import json,sys; print(json.load(sys.stdin)['info']['requires_dist'])"
curl -s https://pypi.org/pypi/pyspark/json | python -c "import json,sys; print(sorted(v for v in json.load(sys.stdin)['releases'] if v.startswith('4.1')))"
```

## 3. Steps performed
1. Created the branch from `main`.
2. Read the pages in section 2 and queried the PyPI JSON API.
3. Checked the workstation for Java, Docker, WSL and Python (result in section 2).
4. Wrote `docs/ADR/ADR-003-transformation-engine-and-fabric-layout.md` (Status `Proposed`).
5. Wrote `requirements-dev.txt` (`-r requirements.txt`, `pyspark==4.1.1`, `delta-spark==4.2.0`, `ruff>=0.17,<0.18`).
6. `docs/PLAN.md` §3: replaced the `fabric/` and `powerbi/` tree with the `fabric/workspace/` layout, added `requirements-dev.txt`, added a pointer to `ADR-003`.
7. `docs/BENCHMARK.md`: target deliverable changed from `fabric/notebooks/02_silver_cleanse_quarantine.py` to the Silver module under `src/` plus the wrapper `fabric/workspace/02_silver_cleanse_quarantine.Notebook/notebook-content.py`.
8. `pytest tests/test_pipeline.py -q` → 20 passed; diff shown; committed and pushed after approval.

## 4. Files changed
| File | Change | Why |
| :-- | :-- | :-- |
| `docs/ADR/ADR-003-transformation-engine-and-fabric-layout.md` | New, 164 lines | The decision record |
| `requirements-dev.txt` | New | Pins for Spark work, separate from the lean ingest requirements |
| `docs/PLAN.md` | §3 tree | Blueprint sync |
| `docs/BENCHMARK.md` | 1 line | Both benchmark arms target the same deliverable shape |

## 5. Decisions and rationale
The full reasoning and the alternatives table are in `ADR-003` §2–§4. In short:
- **PySpark + Delta for Silver / Gold; DuckDB only for the read-only MCP QA server.** Spark is chosen for parity with Fabric and for the skills being demonstrated, not for data volume (the data is tens of megabytes — the ADR says so plainly).
- **Follow Fabric Runtime 2.0**, not "latest" and not Runtime 1.3 (support ends about when this project reaches Fabric).
- **`pyspark==4.1.1`** because `delta-spark` 4.2.0 refuses anything above it.
- **`requirements.txt` untouched**: the scheduled ingest installs it 30+ times a day during the capture window.
- **No native Windows Spark**: Dev Container first, WSL2 second.
- **Logic in `src/`, notebooks as thin wrappers**, `src/` shipped to Fabric as a wheel (mechanism left open for Phase 3).
- **One `fabric/workspace/` folder** holding notebooks and the Power BI project, because a Fabric workspace connects to a single folder.
- **`fabric-cicd`** named as the Phase 3 deployment option but not installed now.

## 6. Verification evidence
- `pytest tests/test_pipeline.py -q` → **20 passed** (no code changed).
- `git ls-remote origin` → branch tip `5b54244`, matching local.
- Merge simulation with T1, T2, T3 and T6: clean in every pair (T2 and T7 both edit the `docs/PLAN.md` tree, on different lines).
- Version and layout facts: read from the pages listed in section 2 on 2026-12-21.

## 7. Not verified / known limits
- **Nothing in `ADR-003` has been executed.** `pip install -r requirements-dev.txt` was not run on any Python version; the smoke test was not run; no Dev Container definition exists.
- `delta-spark` 4.2.0 has no Python 3.13 trove classifier on PyPI; whether it works on 3.13 is exactly what the smoke test must show.
- Fabric documents Spark as "4.1" without a patch version, so `4.1.1` may differ from the runtime's patch level.
- Microsoft's Runtime 2.0 migration guide was not read.
- How the `src/` wheel is installed into a Fabric session (Environment item or otherwise) is not validated.
- Whether DuckDB can read the Delta tables directly for the MCP QA server is not validated.
- The empty scaffold folders `fabric/notebooks/` and `powerbi/semantic_model/` still exist; `AGENTS.md` §3 and `skills/fabric-adapter/SKILL.md` still use the old paths (left for after acceptance to avoid conflicts).

## 8. How to review
```bash
git fetch origin
git diff main...origin/docs/t7-adr-003-engine-layout
```
1. Re-check every row of the facts table in `ADR-003` §1 against the live pages (versions move).
2. Run the gate, in an environment with **Python 3.13 and Java 21** (Dev Container, Codespaces or WSL2 — not native Windows):
   ```bash
   python -m venv .venv && source .venv/bin/activate
   pip install -r requirements-dev.txt
   python - <<'EOF'
   # paste the smoke test from ADR-003 §2.4
   EOF
   ```
   Record `python --version`, `java -version`, the printed `spark.version`, and the pass / fail result in a review record.
3. Challenge the decision itself: is Spark justified for this volume, or would `deltalake` + DuckDB be the more honest choice (`ADR-003` §4, first row)? Is following Runtime 2.0 right if the lead's Fabric capacity is still on 1.3?
4. Check the layout against the current Fabric Git-format documentation.

## 9. How to continue
1. **Lead decision needed**: which Spark-capable environment — Docker Desktop (Dev Container), WSL2, or GitHub Codespaces.
2. Add a `.devcontainer/` definition (Python 3.13 + Java 21) and run the smoke test; record the output in `ADR-003` §5.
3. Cross-model review; then the lead marks `ADR-003` `Accepted` and the branch is merged.
4. After acceptance: move the scaffold folders, update the `fabric/notebooks/` paths in `AGENTS.md` §3 and `skills/fabric-adapter/SKILL.md`.
5. T7 step 3: `src/quality/contracts.py` skeleton (public entry points only). Step 4: frozen acceptance tests in a separate Spark test module, then open `feat/impl-gemini` and `feat/impl-claude` from the same commit.
6. T5 (CI): the handoff specifies Python 3.12; Spark tests need a 3.13 + Java 21 job.

## 10. Rollback
Do not merge, or `git revert 5b54244` after merge. Nothing depends on `requirements-dev.txt` yet.
