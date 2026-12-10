# Decision Memo — Olist Intelligent Commerce Analytics & AI Platform

**To:** IDS Assignments 3+4 — Dr. Khawaja Qasim Maqbool, Bahria University Lahore
**From:** Muhammad Aoun, BSCS (6th semester)
**Date:** 11 December 2026
**Subject:** Decisions and recommendations from the Olist end-to-end analytics project

## Decision

Use the late-delivery model for **triage only** — flag high-risk orders for human
follow-up. Do not use it for automatic decisions. Consider **retraining** the model
under documented human review. Keep the GenAI review tool as an **internal,
extractive** aid, not a customer-facing chatbot.

## Evidence

- **Late delivery hurts reviews badly.** Of 95,824 eligible orders, late orders
  average 2.57 stars vs 4.29 for on-time orders (difference −1.73, 95% CI −1.77 to
  −1.69, Cohen's d −1.45). 54% of late orders get a low review (1–2 stars) vs 9%
  of on-time orders. All 5 statistical tests significant after Holm correction.
- **The model finds most late orders, with many false alarms.** Best model
  Logistic Regression: test PR-AUC 0.0985, ROC-AUC 0.7298, F1 0.1839 at threshold
  0.563, precision 10.6%, recall 68.0%. Batch scores: 96,470 orders, 21,077
  high-risk (21.8%). Top signals: estimated_days, freight per item, Southeast region.
- **The model is weakening over time.** Retrospective monitoring (23 months):
  5 of 27 features show SIGNIFICANT drift, 1 MODERATE, 21 LOW; 13 of 23 months
  fall below review thresholds (PR-AUC < 0.0788 in 8 months, F1 < 0.14712 in 13).
  Governance status: REVIEW_REQUIRED. Recommendation: RETRAINING_CONSIDERATION
  (advisory only — retraining is never automatic).
- **Review intelligence works as an extractive tool.** Local RAG over 40,950 review
  chunks, 15 curated questions: Recall@5 0.6056, Recall@10 1.0, MRR 0.8689,
  nDCG@10 0.8883, factuality 1.0 (answers copy exact sentences from cited reviews).
- **Everything agrees.** Phase 11 integration audit re-checked Gold, statistics,
  ML, monitoring and GenAI against verified values: **63/63 checks PASS, 0 FAIL.**

## Recommendations

1. **Prioritise the 21,077 high-risk orders** — Southeast region first, and orders
   with long estimated_days. Protect the delivery promise; it is the review killer.
2. **Review retraining** of the late-delivery model (human decision, documented
   rules). Watch estimated_days and freight features first — they are the genuine
   drift signals (purchase_month PSI 6.89 is an artifact of the temporal split).
3. **Keep the RAG tool internal and extractive.** It answers only with exact
   sentences from real reviews, each cited — it does not generate new text.

## Limits (what this project does not claim)

Historical 2016–2018 data (ends 17 Oct 2018) — no live endpoint, no real-time
monitoring, no automatic retraining. The model is weak (PR-AUC 0.0985) and only
fit for triage. Recall@10 = 1.0 by construction (relevant reviews were curated
from the retrieved top 10). RLS runtime test was not possible (Fabric "Test as
role" does not work with SSO). Deep-learning MLP placement is undecided and
remains future work, as does a generative (non-extractive) answer model.

## Next steps

Final Git push and submission (11 Dec 2026) → viva → retraining review →
GenAI generative extension only if a local model is approved.
