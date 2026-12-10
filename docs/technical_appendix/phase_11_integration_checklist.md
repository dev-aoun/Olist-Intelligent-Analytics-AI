# Phase 11 — Integration Verification Checklist

**Project:** Olist Intelligent Commerce Analytics & AI
**Course:** Intro to Data Science — Assignments 3+4
**Verification date:** 10 December 2026
**Notebook:** `NB_Olist_Phase11_Integration_Checks`
**Lakehouse:** `LH_Olist_Commerce`

## A. Power BI model and report

- Semantic model is `SM_Olist_Intelligent_Analytics`.
- Storage mode is Direct Lake.
- Model contains 21 tables.
- Model contains 81 measures.
- Model contains 18 relationships.
- Original 16 relationships and 2 ML relationships are present.
- Monitoring and RAG tables remain disconnected by design.
- Five RLS roles are present.
- Report is saved as `RPT_Olist_Intelligent_Analytics`.
- Four report pages are present:
  - 01 Executive Overview
  - 02 Sales and Operations
  - 03 Customer and Quality
  - 04 ML and AI
- Final report PDF exported on 10 December 2026 at 22:23 PKT.
- Exported PDF opens and all four pages render correctly.

**RLS limitation:** Runtime role testing was not completed because the Power BI "Test as role" workflow was blocked by SSO. Do not claim that RLS runtime behavior was successfully tested.

## B. Page-by-page number verification

Compare the report against the actual Lakehouse results and project documentation. Mark a value verified only after checking the relevant report visual. **All money is BRL (R$), never PKR or USD.**

### Page 1 — Executive Overview

- Total orders: 99,441.
- Delivered orders: 96,478.
- Total item value: R$ 13,591,643.70.
- Total freight: R$ 2,251,909.54.
- Total payment value: R$ 16,008,872.12.
- Items sold: 112,650.

### Page 2 — Sales and Operations

- Delivered orders: 96,478.
- Late delivered orders: 7,826.
- Late delivery rate: 8.11%.
- Average delivery days: 12.56.
- Average delay days: -11.88.

### Page 3 — Customer and Quality

- Review records: 99,224.
- Average review score: 4.09.
- Statistical analysis eligible orders: 95,824.
- Late-order average review: 2.57.
- On-time average review: 4.29.
- Mean review difference: -1.73.
- Cohen's d: -1.45.

### Page 4 — ML and AI

- Best ML model: Logistic Regression.
- Test PR-AUC: 0.0985.
- Test ROC-AUC: 0.7298.
- Tuned F1: 0.1839.
- Tuned precision: 0.1063.
- Tuned recall: 0.6797.
- Tuned threshold: 0.5629.
- Scored orders: 96,470.
- High-risk orders: 21,077.
- Drift features: 27.
- Significant drift features: 5.
- Moderate drift features: 1.
- Low drift features: 21.
- Highest PSI feature: `purchase_month`, PSI 6.893.
- Monitoring periods: 23.
- Governance status: `REVIEW_REQUIRED`.
- Recommendation: `RETRAINING_CONSIDERATION`.
- Automatic retraining: False.
- RAG chunks: 40,950.
- Curated QA questions: 15.
- Latest Recall@5: 0.6056.
- Latest Recall@10: 1.0000.
- Latest MRR: 0.8689.
- Latest nDCG@10: 0.8883.
- Latest factuality rate: 1.0000.
- Latest evaluation run contains 15 rows.
- Latest RAG validation run contains 25 checks, all PASS.

**Reporting note:** The PSI value for `purchase_month` is associated with the temporal 80/20 split and should not be presented as proof of a data-quality failure.

## C. Documentation and evidence

- Phase 9 MLOps documentation is filed in the appropriate `docs/` folder.
- Phase 10 GenAI RAG documentation is filed in the appropriate `docs/` folder.
- Measures dictionary reflects 81 measures.
- Phase 11 verification results are saved in `phase11_integration_checks`.
- Phase 11 notebook execution output is retained as evidence.
- Actual PASS/FAIL results are documented; no expected values are substituted for observed results.

## D. Presentation deck — Phase 12, not Phase 11

- Record that the existing 13-slide draft is stale.
- Existing draft was created before Phase 10 finished.
- Existing draft gives GenAI only one slide.
- Existing draft presents deep learning as future work.
- Rebuild the presentation in Phase 12.
- Do not spend Phase 11 time editing the presentation.
- Decide and accurately document the placement of the deep-learning MLP work during Phase 12.

## E. Known gaps — record honestly

- RLS runtime test was not completed because SSO blocked "Test as role".
- Phase 5 screenshot 08 combined evidence is pending.
- Phase 6 screenshot `06_rls_test_southeast` is missing.
- Phase 6 post-fix Page 3 screenshot is missing.
- Phase 6 post-save report screenshot is missing.
- Phase 9 PSI bar chart currently displays only the top 5 of 27 features.
- Page 4 does not yet have its RAG explanatory text box.
- `sso_error.png` was removed from the current tree in the second Git commit, but remains in the first commit's history. Review this during Phase 13 repository cleanup.
- Deep-learning MLP placement is still undecided.

## F. Final Phase 11 sign-off

- `NB_Olist_Phase11_Integration_Checks` completed.
- Automated verification results reviewed.
- Every automated check is PASS, or each failure is investigated and documented.
- Manual checklist reviewed.
- Known gaps remain visible and honestly documented.
- No existing Gold, statistics, ML, monitoring, or RAG tables were modified.
- No existing pipeline or notebook was rerun.
- No model was retrained.

**Phase 11 status:** Pending actual notebook execution and manual checklist review.

**Important:** Phase 11 is an integration verification phase. Presentation rebuilding belongs to Phase 12; Git cleanup and submission belong to Phase 13.
