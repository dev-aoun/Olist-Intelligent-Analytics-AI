# Phase 9 Evidence — file map

All screenshots from Phase 9, Session 5 (pipeline) and Session 6 (Power BI Page 4).
Saved 2026-12-10. Extract into E:\Olist-Intelligent-Analytics-AI\reports\evidence\phase_9\

| File | What it shows |
|---|---|
| 01_pipeline_design.png | PL_Olist_ML_Monitoring design — 4 Notebook activities (Drift → Performance → Governance → Validation) |
| 02_pipeline_run_succeeded.png | Pipeline run SUCCEEDED 2026-12-10 15:25–15:30 PKT — Drift 1m 13s, Performance 1m 5s, Governance 1m 7s, Validation 1m 21s |
| 03_page4_full_saved.png | Page 4 '04 ML and AI' — FULL page after Save (text box, 6 cards, PSI chart, donut, line chart, health table, execution table) |
| 04_page4_cards_psi.png | Close-up: 6 top-row cards (27, 0.5629, RETRAINING_CONSIDERATION, 96K, 3, 5) + PSI bar chart |
| 05_page4_donut_fixed.png | Close-up: drift donut with latest-run filter — LOW 21, MODERATE 1, SIGNIFICANT 5, total 27 |
| 06_page4_line_chart.png | Close-up: monthly performance line chart — Average pr_auc, roc_auc, f1, recall by monitoring_period (23 months) |

Notes:
- The unfiltered donut (total 54, counts doubled) and the pre-fix health table (Sum of mean_probability = 10.58) are NOT included — they were intermediate mistakes, fixed on the page. Final values are in 03.
- Notebook outputs (NB1–NB4 PASS) were pasted as text in chat, not screenshots — they are recorded in the Phase 9 report, not in this ZIP.
