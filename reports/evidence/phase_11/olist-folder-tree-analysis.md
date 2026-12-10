# Olist Project — Folder Tree & Inner-Data Analysis

**Date:** 2026-12-10 ~22:45 PKT (Phase 11)
**Scope:** the copies Muse holds — `~/workspace/goals/olist-end-to-end-analytics-project/files/`
(goal files) and `~/workspace/your_files/olist-phase-*/` (working copies).
**Important:** Muse cannot see the PC drive `E:\Olist-Intelligent-Analytics-AI`
directly. This analysis covers Muse's copies only. The user must compare
against the PC folder before the Git push (Phase 13).

## 1. Tree (goal files — the filing copy)

```
files/  (131 files, 24 MB total)
├── 4 × .pbix (old themed dashboards — Classic, Executive Professional,
│   Redesigned, Dark) — the live report PBIX is NOT here; on the PC it is
│   powerbi/phase_8_ML/RPT_Olist_Intelligent_Analytics_ML.pbix
├── Olist_Deck_2026-12-10.pptx (STALE draft — built before Phase 10 finished)
├── olist-deck-outline-2026-12-09.md
├── olist-submission-link.txt (Git link for the Notepad submission)
├── olist-integrated-plan.md, olist-concept-notes-phase-1-2.md
├── chatgpt-phase7/8/9/10-prompt.md (4 prompts, at root — move to phase folders in Phase 13)
├── docs/
│   ├── architecture/ (3 files — bronze, silver, gold star schema only)
│   ├── data_dictionary/ (3 files — bronze, silver, gold only)
│   └── technical_appendix/ (5 files — viva Q1–Q10 + Phase 3/4/5 reports)
├── evidence/
│   ├── phase_3/ (9 screenshots)
│   ├── phase_4/ (8 screenshots)
│   └── phase_5/ (10 screenshots — note: 08 is missing, 09/10/11 present)
├── olist-phase-2/ (6 Python files + test)
├── olist-phase-3/ (5 notebooks + 3 docs)
├── olist-phase-4/ (3 notebooks)
├── olist-phase-5/ (3 notebooks + 3 docs)
├── olist-phase-6/ (audit notebook + 3 docs + measures dictionary)
│   └── olist-phase-6-evidence-renamed.zip (11.7 MB — biggest file)
├── olist-phase-7/ (2 notebooks + 3 docs)
├── olist-phase-8/ (2 notebooks + 3 docs + model_comparison.csv + evidence ZIP)
├── olist-phase-9/ (4 notebooks + 3 docs + evidence ZIP + DAX file)
├── olist-phase-10/ (9 notebooks incl. 3 TF-IDF fallback + SHORT NB1,
│   3 docs, Power BI short guide, curation record, outputs, evidence ZIP)
└── olist-phase-11/ (integration notebook + checklist + run output)
```

Working copies in `your_files/olist-phase-*/` mirror the same content
(~19.5 MB). `your_files/olist-phase-2/` and `your_files/olist-phase-3/`
are EMPTY directories — the Phase 2/3 files live only under goal files.

## 2. Inner data — file counts (goal files)

| Type | Count | Notes |
|---|---|---|
| .md (docs) | 53 | All phases covered |
| .py (notebooks/scripts) | 36 | 5 Phase 10 + 1 Phase 11 + 4 Phase 9 + 2 Phase 8 + 2 Phase 7 + 3 Phase 6 + 3 Phase 5 + 3 Phase 4 + 5 Phase 3 + 6 Phase 2 + 2 curation UPDATE files + 3 TF-IDF |
| .png (screenshots) | 28 | Phases 3/4/5 evidence folders |
| .zip (evidence) | 4 | Phase 6 (11.7 MB), Phase 8, Phase 9, Phase 10 |
| .txt | 4 | Submission link, AI log, gitignore, misc |
| .pbix | 4 | Old themed versions only |
| .pptx | 1 | Stale deck draft |
| .csv | 1 | model_comparison.csv (Phase 8) |

## 3. What is MISSING or NOT YET FILED (submission readiness)

| Item | Status | Action |
|---|---|---|
| Decision memo (1 page) | NOT BUILT | Phase 12 |
| Final deck (13 slides, real Phase 10 numbers) | STALE draft only | Phase 12 rebuild |
| Phase 11 docs + evidence ZIP | Notebook + checklist + output exist; no docs/ZIP yet | Build in Phase 11 close-out |
| Phase 6/7/8/9/10 docs in `docs/` folders | Still in phase folders in Muse's copies; on the PC they go to `docs/architecture/`, `docs/data_dictionary/`, `docs/technical_appendix/` | Verify on PC |
| Live report PBIX (`RPT_Olist_Intelligent_Analytics_ML.pbix`) | NOT in Muse's copies; on PC in `powerbi/phase_8_ML/` | Include in Phase 13 push |
| Final report PDF (22:23 PKT) | In `olist-phase-10/` + evidence ZIP | Copy to `powerbi/` on PC if not there |
| Fabric notebook `.py` files in `notebooks/` | NOT in repo yet (only Phase 1–2 there) | Phase 13: copy all `NB_Olist_*.py` into `notebooks/` |
| README.md / .gitignore at project root | Not in Muse's copies (repo already has them from the 2026-12-08 push) | Verify on PC, do not duplicate |

## 4. Things that must NOT go to Git

- `__pycache__/` folders — 5 found in Muse's copies (created by syntax
  checks), **deleted 2026-12-10 22:45 PKT**, 0 remaining. Check the PC too.
- `data/` raw CSVs and `.venv/` — already excluded by `.gitignore`.
- The 4 old themed PBIX files — superseded; push only the live report PBIX.
- `sso_error.png` — removed from the current tree in commit 2, but still in
  the first commit's history (needs a history rewrite to remove fully;
  decide in Phase 13).

## 5. Duplicates to be aware of

- The 4 themed PBIX files exist in BOTH goal files root and `your_files/` root.
- Phase 3/4/5 docs exist in BOTH `docs/` subfolders and their phase folders.
- Phase 9/10 evidence screenshots exist both loose and inside their ZIPs.
  (Duplicates are fine for filing; only one copy goes to Git.)

## 6. Verdict

The work is complete and filed by phase. Nothing is lost. What remains
before submission is assembly, not new work: Phase 12 memo + final deck,
Phase 11 close-out docs/ZIP, then Phase 13 Git push + Notepad submission +
viva prep. The only file Muse cannot verify is the live report PBIX,
because it lives only on the PC.
