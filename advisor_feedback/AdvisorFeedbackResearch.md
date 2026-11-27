# Paper 2 — Advisor Feedback Research

EDHEC Executive PhD in Finance | November 2026 feedback from Hamid Boustanifar

This record documents advisor-directed empirical extensions, separately from `PostFeedbackResearch.md` (exploratory Stage 10, D1–D6 complete; D7 on hold). Frozen production Stages 1–9 remain unchanged.

## Comment 3 — Choice of fixed effects

**Status (2026-11-27):** empirical investigation and literature review complete; manuscript direction agreed; manuscript integration pending.

### Verbatim feedback

> Why are firm fixed effects the preferred baseline for this question? They identify the association from changes within a firm over time, after removing persistent differences across firms. That may be useful, but it is a demanding specification and may remove variation that is relevant to a question about differences in disclosure content across firms. Please explain which variation we want to use and why.
>
> I see that you already report industry and year fixed effects in Table 6. In that specification, the new-text coefficient is about 0.214, compared with 0.245 under firm and year fixed effects. It remains significant, but the new-minus-unchanged difference is much smaller, about 0.078, and insignificant. This is worth bringing into the main discussion. Please present the full industry-and-year and firm-and-year specifications side by side, using the same sample and controls, with all three component estimates and the direct comparisons.
>
> I am open to using industry and year fixed effects as the main specification, with firm fixed effects as a robustness check, if the economic question justifies retaining variation across firms. This should be justified by the research question and the relevant literature, rather than by which specification produces more stars. Retain firm-clustered standard errors in either case. Also show how much variation in each sentiment measure remains after removing firm effects; this would help us understand what changes between the specifications.

### Research design and decision

The question is whether the association between disclosure sentiment and filing-window abnormal returns differs according to whether text is unchanged, revised or newly introduced. The classification is longitudinal (relative to the prior annual MD&A), but the component sentiment scores are levels, not firm-history-standardized surprises. Consequently, longitudinal classification does not require exclusively within-firm return regressions.

Adopt **S17 industry + fiscal-year FE as the preferred manuscript baseline**, with firm + fiscal-year FE reported alongside it as a complementary, more restrictive specification. S17 was the existing Table 6 industry specification; S33 is a granularity sensitivity check. Pooled OLS and year-only FE complete the comparison. This is a transparent post-feedback decision, not a prespecified choice, and does not alter frozen Stage 9 Model A. Industry FE retain cross-firm and within-firm variation conditional on additive industry and year effects and observed controls. Firm FE remove time-invariant firm differences and identify slopes from within-firm variation over time, conditional on year and controls. Neither identifies a causal effect by itself.

The baseline choice is motivated by the disclosure-level research question and literature, not significance. The proposed baseline has a lower new-minus-unchanged contrast than the original firm-FE model, even though its individual new coefficient has a smaller p-value. Both are reported to avoid selective presentation.

### Implementation and reproducibility

Repository: `5 Pipeline`; Conda environment: `paper2`.

Read-only input: `data/interim/paper2/regressions/stage9/regression_dataset.csv`. Original configuration: `configs/paper2/stage9.toml`. Existing estimator reused: `src/pipeline/stages/stage9_robustness.py` (within, fit, contrast, joint_equality); original canonical estimator: `src/mdna_analysis/stage9.py`.

Standalone driver: `scripts/paper2/run_comment3_fe_comparison.py`. Run from repository root:

```bash
conda activate paper2
python scripts/paper2/run_comment3_fe_comparison.py
```

The driver refuses to overwrite existing results. No upstream processing, sentiment rescoring or market data recomputation. Pooled OLS uses a temporary constant-year group to absorb the intercept and is checked against explicit-intercept OLS. S33 uses a temporary industry alias; original data remain unchanged.

- Outcome: `car_pp_m1_1` (CAR [-1,+1], percentage points).
- Sentiments: `unchangedSentiment`, `revisedSentiment`, `newSentiment`; original raw scores on [-1,1]. Common-sample SDs (ddof=1): 0.2458579884, 0.2748820735, 0.3307666785. Economic effect in bps = 100 × raw slope × common SD.
- Seven controls: `noveltyCNum`, `logLengthChange`, `ln_mktcap`, `book_to_market`, `roe_ttm`, `volatility_60d`, `log_avg_trading_value_60d`. No momentum in baseline.
- Common sample: 22,266 filings, 4,103 firms, ten fiscal years; no duplicate current filing IDs. Both industry codes complete; 17 and 33 categories observed; 24 and 30 firms respectively change classification. Preserve filing-level codes. Retain 274 singleton firms (no within-firm slope identification, but potentially informative in other models).
- Firm-clustered CR1; Student-t inference with G−1 = 4,102 df; correction G/(G−1) × (N−1)/(N−FE rank−K), K=10. Preserve original convention counting all absorbed FE, including those nested in clusters. Joint Wald F tests use 2 df for equality and 3 for significance, denominator 4,102.
- Historical coefficients, SEs, CR1, contrasts and Wald tests reproduced; explicit-intercept covariance verified. Absolute tolerance 1e-7. All validation gates passed on 2026-11-27.
- Software: Python 3.12.14, NumPy 2.5.3, pandas 3.0.6, SciPy 1.18.1 (as recorded in run provenance).

| Fingerprint | SHA-256 |
|---|---|
| Frozen regression dataset | `3119bef5e16e042422f7133fea3ae0ab6530bb6cd3f2d54429e64516de30344c` |
| Common sample (sorted curr_docID joined by newline) | `df11c2d813d1e8390c2e7a7f9742241c5a750706a56325d38d1a2e508485332c` |
| Driver | `5ecd45c09a06c506053025dd932c6543fd2138d15fc280f5d39ecbc6d9f3467b` |
| Estimator | `088aa0595a1525c0c22b34a72c2dc48248189031759a8f93737fa02c2b7fd59e` |

### Results

All five columns use the identical sample, controls and raw-score scaling. Coefficients are CAR percentage points per unit sentiment; parentheses contain firm-clustered SEs; brackets contain unadjusted p-values. Values rounded for this record; machine-readable outputs are authoritative.

| Term | Pooled | Year | S17 + year | S33 + year | Firm + year |
|---|---:|---:|---:|---:|---:|
| Unchanged | .1302 (.1106) [.239] | .1546 (.1109) [.164] | .1365 (.1110) [.219] | .1303 (.1119) [.244] | −.0223 (.1568) [.887] |
| Revised | .0164 (.1432) [.909] | .0398 (.1453) [.784] | .0587 (.1484) [.693] | .0529 (.1489) [.722] | .0955 (.1827) [.601] |
| New | .2094 (.0930) [.024] | .2101 (.0921) [.023] | .2145 (.0921) [.020] | .2127 (.0923) [.021] | .2453 (.1133) [.030] |
| New − unchanged | .0792 (.1450) [.585] | .0556 (.1444) [.700] | .0779 (.1446) [.590] | .0824 (.1453) [.571] | .2676 (.1890) [.157] |
| New − revised | .1931 (.1683) [.251] | .1703 (.1691) [.314] | .1558 (.1709) [.362] | .1598 (.1711) [.350] | .1497 (.2082) [.472] |
| Revised − unchanged | −.1138 (.1761) [.518] | −.1147 (.1789) [.521] | −.0779 (.1806) [.666] | −.0774 (.1808) [.668] | .1178 (.2321) [.612] |
| Joint equality F [p] | .666 [.514] | .507 [.602] | .442 [.643] | .468 [.627] | 1.041 [.353] |
| Joint significance F [p] | 2.165 [.090] | 2.391 [.067] | 2.335 [.072] | 2.237 [.082] | 1.634 [.179] |
| Overall R² | .004496 | .005656 | .007412 | .007686 | .216995 |
| Within R² | .004496 | .004087 | .004546 | .004503 | .008455 |
| FE rank (includes intercept) | 1 | 10 | 26 | 42 | 4112 |
| CR1 factor | 1.000693 | 1.001098 | 1.001819 | 1.002540 | 1.227427 |

One-SD economic magnitudes (bps):

| Component | Pooled | Year | S17 + year | S33 + year | Firm + year |
|---|---:|---:|---:|---:|---:|
| Unchanged | 3.20 | 3.80 | 3.36 | 3.20 | −0.55 |
| Revised | 0.45 | 1.10 | 1.61 | 1.45 | 2.63 |
| New | 6.93 | 6.95 | 7.09 | 7.04 | 8.11 |

New sentiment is positive and individually significant at unadjusted 5% in every model; magnitude remains around 7–8 bps per common SD. Neither any of the 15 raw-score contrasts nor either joint Wald test in any model rejects at 5%. The principal contrast is markedly smaller under S17 than firm FE; a formal cross-model contrast-change test has not been performed. The original firm-FE new-slope Holm-adjusted p-value across three slopes was .0913; multiplicity adjustments for the revised baseline and other manuscript families must be recomputed before final claims. No evidence of differential pricing is established. Failure to reject does not establish equality.

### Sentiment variation retained

For each component, residualize sentiment on the indicated additive FE using alternating projections on the common unbalanced panel. Retained percentage = 100 × residual sum of squares / total centered sum of squares. No controls or other sentiment variables partialled out.

| Component | Year | S17 + year | S33 + year | Firm only | Firm + year |
|---|---:|---:|---:|---:|---:|
| Unchanged | 98.22 | 96.82 | 96.29 | 55.42 | 54.05 |
| Revised | 94.43 | 92.39 | 91.69 | 67.10 | 61.89 |
| New | 90.40 | 89.59 | 89.35 | 76.50 | 68.12 |

Firm effects alone absorb 44.58%, 32.90%, and 23.50% respectively; firm + year absorb 45.95%, 38.11%, and 31.88%. Year alone absorbs 1.78%, 5.57%, and 9.60%. These separate projections are not additive. The ordering is consistent with recurring language having a larger persistent firm component and new language exhibiting greater time-varying variation, including annual commonality. It is descriptive, not independent validation of semantic novelty; component length, composition and scoring noise may contribute. Retained variance is not necessarily independent identifying variation after all controls and other sentiments are partialled out.

### Literature-based justification

- Brown and Tucker (2011), *Large-sample evidence on firms’ year-over-year MD&A modifications*, JAR 49(2), 309–346. December 2010 manuscript, section 5.2 footnote 19 (manuscript p. 19 / PDF p. 21) explains why firm FE are excluded in the determinants analysis: the question extends beyond within-firm variation. Section 6.1 equation (3) (manuscript p. 24 / PDF p. 26) and Table 5 use year effects and within-firm-robust inference for absolute filing CAR, retaining cross-firm variation in a longitudinal modification score. Do not attribute the footnote specifically to their return regressions.
- Feldman et al. (2010), *Management’s tone change, post earnings announcement drift and accruals*, RAST 15, 915–953. May 2009 draft, section 2.2 pp. 18–20 and Table 5 (printed p. 55): firm-relative tone changes over 400 days, then 52 quarterly cross-sectional regressions of filing returns on scaled signal ranks and financial controls. Persistent tone motivates adjustment, but the return regression retains cross-firm variation. Paper 2 scores levels of longitudinally classified components, not historical tone surprises.
- Loughran and McDonald (2011), *When is a liability not a liability? Textual analysis, dictionaries, and 10-Ks*, JF 66(1), 35–65. Journal pp. 36, 41–42 and Table IV p. 52: industry vocabulary may confound sentiment; main filing-return tests use 48 industry dummies in 60 quarterly Fama–MacBeth regressions with one-lag Newey–West inference. Supports industry controls and cross-sectional variation, not our exact panel estimator.

See updated `Brown2011.md`, `Feldman2010.md`, `Loughran2011.md`. Brown and Feldman page references are draft-specific; check published pagination for pinpoint citations. These studies are precedents, not proof that industry FE are optimal or sufficient.

### Proposed manuscript changes

1. Explain the preferred baseline and identifying variation in methodology; retain firm + year as complementary. Report both full component specifications and all direct comparisons side by side in main text.
2. Discuss smaller new-minus-unchanged contrast explicitly: S17 .0779 (p=.590) vs firm .2676 (p=.157); new slope .2145 vs .2453. Do not imply significantly different slopes across specifications.
3. Include variation table in main discussion. Place full five-model comparison in robustness/appendix if needed; avoid redundant Table 6 rows.
4. Review all downstream specifications (event-day decomposition, filing-time heterogeneity, novelty interactions, robustness, multiplicity), abstract and conclusions for consistency with the new manuscript baseline. No downstream models changed in this investigation. Label any retained firm-FE analyses clearly; determine which require re-estimation during manuscript integration.
5. Table editorial improvements: define S17/S33 and fiscal years, spell out Wald nulls, include within R² as well as overall R², specify percentages in variation caption. LaTeX source reviewed; rendering in Overleaf pending. Make any changes reproducibly through a reporting driver or separate manuscript copies, not by overwriting frozen outputs.

### Limitations

Industry FE may leave persistent firm-level confounding; firm FE remove potentially relevant cross-sectional differences and absorb singleton observations' slope variation. Different CR1 factors contribute to differing SEs; overall R² mechanically increases with thousands of firm parameters and within R² uses different residualized outcomes. Neither is a sufficient model-selection criterion. Filing returns reflect the whole disclosure and contemporaneous news; the results are associations, not causal estimates or proof that newly introduced text is new to investors. The post-feedback baseline decision must be transparent.

### Outputs and audit trail

All nine files under `data/interim/paper2/regressions/post_feedback/comment3/` (run timestamp 2026-11-27T06:01:29Z):

- `model_summary.csv`, `coefficients.csv`, `coefficient_contrasts.csv`, `joint_wald_tests.csv`
- `sentiment_variation.csv`, `covariance.csv`
- `table_fe_comparison.tex`, `table_sentiment_variation.tex`
- `provenance.json` (source, script, estimator and sample hashes, versions, scaling, validation)

Empirical outputs and provenance reviewed from the user's terminal output; no additional regression required for Comment 3 itself. Manuscript integration and final consolidated advisor response remain pending. Stage 10 D7 remains on hold.
