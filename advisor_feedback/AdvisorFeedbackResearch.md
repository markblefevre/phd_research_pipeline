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


---

## Comment 5 — Timing of the return association

**Status (2026-11-27):** empirical investigation complete; further acquisition and exact-close sensitivity not pursued by decision; manuscript integration and consolidated advisor response pending. No additional data acquisition expenditure.

### Verbatim feedback

> The event-day results need more investigation. For new-text sentiment, the association on day -1 is similar in magnitude to that on day +1, while the day 0 estimate is close to zero. You already acknowledge this, but additional qualifications in the prose will not explain the pattern. Please match annual filings to earnings announcements (can you do that?) and identify other important announcements around the event window. Show how far the annual filing follows the earnings announcement and whether the results hold when overlapping announcements are excluded under a stated rule.

### Research design and decision

Investigate whether earnings releases and competing observed financial announcements explain the association around annual EDINET filings. Preserve frozen Stages 1–9 and the Comment 3 common sample, raw sentiment scaling, seven controls, firm clustering and two preferred FE structures. This is a post-feedback sensitivity investigation, not causal identification or a preregistered exercise. Define S3 (exclude any observed financial announcement in [-1,+1]) as the primary robustness sample before examining regression estimates; wider windows are sensitivity checks. Do not purchase broader TDnet data or pursue further exact-close tests at this stage. The user elected to close empirical work on 2026-11-27 and defer drafting the advisor response until all comments are addressed.

### Investigation tracker

| Stage | Status |
|---|---|
| C5-A — Financial archive inventory | Complete |
| C5-B — Annual earnings matching | Complete |
| C5-C — Calendar and trading-session lags | Complete |
| C5-D.1 — All observed financial disclosures | Complete |
| C5-D.2 — Broader TDnet acquisition | Not pursued |
| C5-E — Exclusion rules | Complete |
| C5-F.1 — Exclusion regressions | Complete |
| C5-F.2 — Alternative exact-close convention | Not pursued |
| C5-G — Manuscript integration / advisor response | Pending |

### C5-A — Existing financial data

J-Quants v2 `fins/summary`, 120 monthly gzip archives October 2016–September 2026, 190,848 unique disclosure numbers, 4,651 security codes; 111-column source schema. Actual disclosure dates 2016-10-01 through 2026-09-30. Source directory `data/raw/paper2/controls/jquants/fins/summary/historical/YYYY/`; acquisition manifest `data/raw/paper2/controls/jquants/manifests/acquisition.jsonl`. 42,160 annual financial statements identified using `DocType.startswith("FYFinancialStatements_")` and `CurPerType == "FY"`. All annual candidate period start/end equal current fiscal-year start/end. Monthly archive coverage does not imply complete issuer or TDnet coverage.

### C5-B — Earnings matching

Exact five-character `secCode = Code`, `curr_periodStart = CurPerSt`, `curr_periodEnd = CurPerEn`; earliest observed annual disclosure timestamp selected, lexical DiscNo tie-breaker only, all candidates retained. JST timestamps parsed with mixed ISO precision. Do not assume later records are corrections or earliest observed record is independently verified first public release. Match status distinguishes strictly prior, equal timestamp, subsequent only and unmatched. No imputation. 35,409 candidate rows across 33,046 filings. All candidate timestamps on or after period end.


| sample   |   filings |   firms |   strictly_prior |   same_timestamp |   subsequent_only |   unmatched |   unique_match |   multiple_matches |
|:---------|----------:|--------:|-----------------:|-----------------:|------------------:|------------:|---------------:|-------------------:|
| full     |     33046 |    4351 |            32988 |                4 |                20 |          34 |          30745 |               2267 |
| car      |     30926 |    4212 |            30883 |                3 |                17 |          23 |          28754 |               2149 |
| baseline |     22266 |    4103 |            22242 |                3 |                10 |          11 |          20706 |               1549 |


Baseline: 22,255 matched (99.9506%), 22,242 strictly prior (99.8922%). Ten subsequent-only matches occur later on the same calendar day. Three equal-timestamp cases are not strictly prior. 11 unmatched filings remain explicitly unknown for annual matching.

### C5-C — Lag and calendar validation

Reuse `src/market_reaction/event_trading_dates.py` Stage 7B assignment. On a trading day, timestamps at or before close map to same session; after close map to next session; non-trading days map to next session. Close 15:00 JST before 2024-11-05, 15:30 thereafter. Merged TOPIX calendar `data/raw/paper2/market/topix_daily_merged.csv` extends original 2,440 sessions (2016-09-28–2026-09-25) to 2,464 (through 2026-10-30), with no removed or inserted historical sessions. All 32,126 mapped EDINET dates and rules reproduced exactly, including all 22,266 baseline filings. Baseline: 15,000 at/before close, 7,266 after close. Calendar equivalence demonstrated for existing filing assignments, not all conceivable dates. No production files altered.

Lag = filing minus earliest observed annual announcement, in calendar days or effective session indices. Summary restricted to strictly prior timestamps; session lag may be zero. Positive session lag means announcement precedes filing session. The overlap inventory uses the opposite sign (announcement minus filing).


| measure                 |     n |    mean |    std |    min |     p01 |     p05 |     p25 |     p50 |     p75 |     p95 |     p99 |      max |
|:------------------------|------:|--------:|-------:|-------:|--------:|--------:|--------:|--------:|--------:|--------:|--------:|---------:|
| first_calendar_lag_days | 22242 | 45.1379 | 6.8537 | 0.0000 | 30.0000 | 36.0000 | 42.0000 | 45.0000 | 48.0000 | 57.0000 | 63.0000 | 155.0000 |
| first_session_lag       | 22242 | 31.0107 | 4.4505 | 0.0000 | 21.0000 | 25.0000 | 29.0000 | 31.0000 | 33.0000 | 38.0000 | 42.0000 | 105.0000 |


Only 41 of 22,242 strictly prior matched baseline filings (0.1843%) have a session lag of ten or fewer; 23 have lag at most one. Initial earnings releases are generally well separated from annual reports. The observed overlap count (below) also includes equal-timestamp and subsequent-only candidates where relevant.

### C5-D.1 — Overlapping financial announcements

Match all observed financial records by security code, independently of fiscal period, within ±10 effective trading sessions. Retain all records and classify annual/quarterly results, earnings and dividend forecast revisions, and other-period results. Same-period annual flags are nested within annual results; earliest and additional same-period records are retained separately. Counts are distinct filings, not additive across categories or days. Coverage flag reflects archive date boundaries, not proof of exhaustive issuer disclosure coverage.


| category                   |   day_m1 |   day_0 |   day_p1 |   window_m1_p1 |
|:---------------------------|---------:|--------:|---------:|---------------:|
| additional_same_period     |       79 |     163 |       38 |            279 |
| annual_results             |       89 |     188 |       39 |            314 |
| any_financial              |      115 |     226 |       57 |            390 |
| dividend_forecast_revision |        9 |      12 |        2 |             23 |
| earliest_same_period       |       10 |      26 |        0 |             36 |
| earnings_forecast_revision |       15 |      17 |        8 |             40 |
| other_period_results       |        0 |       0 |        0 |              0 |
| quarterly_results          |       12 |      33 |        9 |             51 |
| same_period_annual         |       89 |     188 |       38 |            314 |



| window         |   overlap_filings |   unknown |   overlap_records |
|:---------------|------------------:|----------:|------------------:|
| window_m1_p1   |               390 |         0 |               465 |
| window_m2_p2   |               476 |         0 |               566 |
| window_m3_p3   |               538 |         0 |               632 |
| window_m5_p5   |               657 |         1 |               765 |
| window_m10_p10 |               893 |        14 |              1047 |


Primary window: 390 filings (1.7515%); 465 filing-disclosure pairs. Same-period annual overlap: 314 (1.4102%); earliest only category: 36 (0.1617%); additional category: 279 (1.2530%). Expansion to all financial categories adds 76 distinct filings. Exactly-at-close diagnostic: 129 pairs across 118 filings within the primary window. No alternative timing assignment was estimated. The day-0 concentration of financial announcements contrasts with the weak day-0 sentiment slope, but frequencies alone cannot rule out confounding.

### C5-E — Exclusion sample rules


| sample   | rule                                                              |     N |   excluded |   firms |
|:---------|:------------------------------------------------------------------|------:|-----------:|--------:|
| S0       | Unmodified baseline                                               | 22266 |          0 |    4103 |
| S1       | No earliest same-period annual overlap [-1,+1]                    | 22230 |         36 |    4102 |
| S2       | No same-period annual overlap [-1,+1]                             | 21952 |        314 |    4094 |
| S3       | No observed financial overlap [-1,+1]                             | 21876 |        390 |    4094 |
| S4       | No observed financial overlap [-3,+3]                             | 21728 |        538 |    4092 |
| S5       | No observed financial overlap [-5,+5] and complete archive window | 21608 |        658 |    4092 |


All samples nested in frozen baseline; S5 removes one incomplete archive-window observation in addition to observed overlaps. Exclusions do not depend on sentiment or realized return. S3 retains 98.25% of original filings. No extra exclusion of unmatched annual records was included in the executed inventory.

### C5-F.1 — Estimation and results

Reuse `run_comment3_fe_comparison.py` adapter and `src/pipeline/stages/stage9_robustness.py`. Raw sentiment slopes, seven controls as in Comment 3, S17 industry + fiscal-year FE and firm + fiscal-year FE, firm-clustered CR1 and Student-t G−1 inference. Retain baseline SDs (unchanged 0.2458579884, revised 0.2748820735, new 0.3307666785); bps per SD = 100 × slope × SD. Daily abnormal returns converted to percentage points and checked against cumulative outcomes. Five distinct outcomes (AR[-1], CAR[0,0], AR[+1], CAR[0,+1], CAR[-1,+1]); 60 regressions plus 12 regressions on AR[+1]−AR[-1] to test timing differences with clustered covariance. Separate nine-test Holm families for CAR and daily slopes and contrasts per sample/model, three-test timing family. Not manuscript-wide correction.

All validation gates reported passed, including frozen inputs, original Comment 3 baseline replication, sample sizes and no unintended attrition. Values below are rounded from the uploaded machine-readable outputs, not new estimation.

#### Three-day new-text sentiment coefficients


| sample   | model           |     N |   coef |     se |      p |   p_holm_9_car |   effect_per_sd_bps |
|:---------|:----------------|------:|-------:|-------:|-------:|---------------:|--------------------:|
| S0       | industry17_year | 22266 | 0.2145 | 0.0921 | 0.0199 |         0.1795 |              7.0935 |
| S0       | firm_year       | 22266 | 0.2453 | 0.1133 | 0.0304 |         0.2739 |              8.1129 |
| S1       | industry17_year | 22230 | 0.2055 | 0.0908 | 0.0236 |         0.2127 |              6.7985 |
| S1       | firm_year       | 22230 | 0.2423 | 0.1111 | 0.0292 |         0.2630 |              8.0142 |
| S2       | industry17_year | 21952 | 0.1895 | 0.0908 | 0.0369 |         0.3324 |              6.2688 |
| S2       | firm_year       | 21952 | 0.2323 | 0.1110 | 0.0365 |         0.3284 |              7.6843 |
| S3       | industry17_year | 21876 | 0.2053 | 0.0903 | 0.0231 |         0.2080 |              6.7898 |
| S3       | firm_year       | 21876 | 0.2428 | 0.1102 | 0.0276 |         0.2482 |              8.0313 |
| S4       | industry17_year | 21728 | 0.2026 | 0.0905 | 0.0252 |         0.2269 |              6.7015 |
| S4       | firm_year       | 21728 | 0.2501 | 0.1109 | 0.0241 |         0.2173 |              8.2735 |
| S5       | industry17_year | 21608 | 0.1859 | 0.0906 | 0.0402 |         0.3620 |              6.1495 |
| S5       | firm_year       | 21608 | 0.2269 | 0.1111 | 0.0412 |         0.3705 |              7.5049 |


#### Daily and cumulative comparisons: baseline versus primary exclusion


| sample   | model           | window   |    coef |     se |      p |   effect_per_sd_bps |
|:---------|:----------------|:---------|--------:|-------:|-------:|--------------------:|
| S0       | industry17_year | [0,0]    |  0.0065 | 0.0542 | 0.9048 |              0.2143 |
| S0       | industry17_year | [0,+1]   |  0.1336 | 0.0766 | 0.0811 |              4.4190 |
| S0       | industry17_year | [-1,+1]  |  0.2145 | 0.0921 | 0.0199 |              7.0935 |
| S0       | industry17_year | AR[-1]   |  0.0809 | 0.0559 | 0.1482 |              2.6745 |
| S0       | industry17_year | AR[+1]   |  0.1271 | 0.0508 | 0.0124 |              4.2047 |
| S0       | firm_year       | [0,0]    | -0.0261 | 0.0659 | 0.6917 |             -0.8639 |
| S0       | firm_year       | [0,+1]   |  0.1155 | 0.0941 | 0.2197 |              3.8217 |
| S0       | firm_year       | [-1,+1]  |  0.2453 | 0.1133 | 0.0304 |              8.1129 |
| S0       | firm_year       | AR[-1]   |  0.1297 | 0.0722 | 0.0725 |              4.2912 |
| S0       | firm_year       | AR[+1]   |  0.1417 | 0.0634 | 0.0256 |              4.6855 |
| S3       | industry17_year | [0,0]    |  0.0084 | 0.0520 | 0.8709 |              0.2795 |
| S3       | industry17_year | [0,+1]   |  0.1248 | 0.0734 | 0.0894 |              4.1279 |
| S3       | industry17_year | [-1,+1]  |  0.2053 | 0.0903 | 0.0231 |              6.7898 |
| S3       | industry17_year | AR[-1]   |  0.0805 | 0.0565 | 0.1543 |              2.6619 |
| S3       | industry17_year | AR[+1]   |  0.1163 | 0.0504 | 0.0211 |              3.8485 |
| S3       | firm_year       | [0,0]    | -0.0234 | 0.0622 | 0.7065 |             -0.7746 |
| S3       | firm_year       | [0,+1]   |  0.1081 | 0.0887 | 0.2230 |              3.5763 |
| S3       | firm_year       | [-1,+1]  |  0.2428 | 0.1102 | 0.0276 |              8.0313 |
| S3       | firm_year       | AR[-1]   |  0.1347 | 0.0713 | 0.0591 |              4.4550 |
| S3       | firm_year       | AR[+1]   |  0.1315 | 0.0623 | 0.0348 |              4.3509 |


#### Direct timing test: new-text slope on AR[+1] minus AR[-1]


| sample   | model           |    coef |     se |      p |   p_holm_3 |
|:---------|:----------------|--------:|-------:|-------:|-----------:|
| S0       | industry17_year |  0.0463 | 0.0755 | 0.5398 |     1.0000 |
| S0       | firm_year       |  0.0119 | 0.0964 | 0.9016 |     1.0000 |
| S1       | industry17_year |  0.0546 | 0.0751 | 0.4669 |     1.0000 |
| S1       | firm_year       |  0.0223 | 0.0953 | 0.8146 |     1.0000 |
| S2       | industry17_year |  0.0362 | 0.0752 | 0.6304 |     1.0000 |
| S2       | firm_year       | -0.0013 | 0.0942 | 0.9892 |     1.0000 |
| S3       | industry17_year |  0.0359 | 0.0753 | 0.6338 |     1.0000 |
| S3       | firm_year       | -0.0031 | 0.0939 | 0.9733 |     1.0000 |
| S4       | industry17_year |  0.0322 | 0.0756 | 0.6700 |     1.0000 |
| S4       | firm_year       | -0.0081 | 0.0945 | 0.9318 |     1.0000 |
| S5       | industry17_year |  0.0344 | 0.0756 | 0.6492 |     1.0000 |
| S5       | firm_year       | -0.0086 | 0.0943 | 0.9273 |     1.0000 |


#### Three-day component slopes and pairwise contrasts (S0 and S3)


| sample   | model           | term               |    coef |     se |      p |   p_holm_9_car |
|:---------|:----------------|:-------------------|--------:|-------:|-------:|---------------:|
| S0       | industry17_year | unchangedSentiment |  0.1365 | 0.1110 | 0.2190 |         1.0000 |
| S0       | industry17_year | revisedSentiment   |  0.0587 | 0.1484 | 0.6927 |         1.0000 |
| S0       | industry17_year | newSentiment       |  0.2145 | 0.0921 | 0.0199 |         0.1795 |
| S0       | firm_year       | unchangedSentiment | -0.0223 | 0.1568 | 0.8869 |         1.0000 |
| S0       | firm_year       | revisedSentiment   |  0.0955 | 0.1827 | 0.6010 |         1.0000 |
| S0       | firm_year       | newSentiment       |  0.2453 | 0.1133 | 0.0304 |         0.2739 |
| S3       | industry17_year | unchangedSentiment |  0.1755 | 0.1082 | 0.1049 |         0.7345 |
| S3       | industry17_year | revisedSentiment   |  0.1128 | 0.1409 | 0.4234 |         1.0000 |
| S3       | industry17_year | newSentiment       |  0.2053 | 0.0903 | 0.0231 |         0.2080 |
| S3       | firm_year       | unchangedSentiment | -0.0117 | 0.1562 | 0.9404 |         1.0000 |
| S3       | firm_year       | revisedSentiment   |  0.1438 | 0.1742 | 0.4092 |         1.0000 |
| S3       | firm_year       | newSentiment       |  0.2428 | 0.1102 | 0.0276 |         0.2482 |



| sample   | model           | contrast                              |   difference |     se |      p |
|:---------|:----------------|:--------------------------------------|-------------:|-------:|-------:|
| S0       | industry17_year | newSentiment - unchangedSentiment     |       0.0779 | 0.1446 | 0.5899 |
| S0       | industry17_year | newSentiment - revisedSentiment       |       0.1558 | 0.1709 | 0.3620 |
| S0       | industry17_year | revisedSentiment - unchangedSentiment |      -0.0779 | 0.1806 | 0.6664 |
| S0       | firm_year       | newSentiment - unchangedSentiment     |       0.2676 | 0.1890 | 0.1570 |
| S0       | firm_year       | newSentiment - revisedSentiment       |       0.1497 | 0.2082 | 0.4720 |
| S0       | firm_year       | revisedSentiment - unchangedSentiment |       0.1178 | 0.2321 | 0.6117 |
| S3       | industry17_year | newSentiment - unchangedSentiment     |       0.0298 | 0.1428 | 0.8348 |
| S3       | industry17_year | newSentiment - revisedSentiment       |       0.0925 | 0.1639 | 0.5726 |
| S3       | industry17_year | revisedSentiment - unchangedSentiment |      -0.0627 | 0.1751 | 0.7204 |
| S3       | firm_year       | newSentiment - unchangedSentiment     |       0.2545 | 0.1881 | 0.1760 |
| S3       | firm_year       | newSentiment - revisedSentiment       |       0.0990 | 0.2008 | 0.6220 |
| S3       | firm_year       | revisedSentiment - unchangedSentiment |       0.1555 | 0.2245 | 0.4887 |


### Interpretation and proposed manuscript integration

- Initial earnings announcements generally precede annual filings by approximately six weeks; observed overlapping financial disclosures are uncommon.
- S3 three-day new slope changes from 0.2145 to 0.2053 (industry FE) and 0.2453 to 0.2428 (firm FE), approximately 4.3% and 1.0% attenuation. Economic magnitudes remain approximately 6.79 and 8.03 bps per baseline SD. All six samples under both FE structures have positive three-day slopes with unadjusted p<0.05; the nine-test CAR Holm correction does not support significance of the new slope in S0/S3. No statistically established new-minus-unchanged difference in S0/S3.
- Day −1 association remains, day 0 remains near zero, day +1 remains positive. No rejection of equality between day +1 and day −1 new slopes in S0/S3. These are descriptive stability comparisons across nested samples, not formal tests of unchanged coefficients or proof of equal daily slopes.
- Incorporate a short matching/lag paragraph, financial announcement exclusion rule and compact baseline versus S3 daily/CAR table in the revised manuscript; wider exclusions and complete results can be appendix material. Keep both FE structures consistent with Comment 3. Report unadjusted and adjusted inference appropriately; avoid causal attribution or language implying new text is necessarily new information to investors.
- No standalone reply to advisor drafted here. Consolidated response and manuscript changes deferred until all comments addressed.

### Limitations and closure decision

Observed financial disclosure summaries are not a comprehensive TDnet announcement archive; share repurchases, M&A, restructuring and other non-financial information may remain confounders. No independent verification of original publication timestamps or correction status. Exactly-at-close releases retain frozen same-session convention; sensitivity test not executed by decision. The pre-filing association mechanism remains unresolved (anticipation, other information and timing ambiguity are possibilities, not findings). Low overlap and stable coefficients support robustness only to observed financial announcements under the stated rule. No further empirical work unless specifically reopened. No additional data purchases.

### Implementation, artifacts and audit trail

Repository `5 Pipeline`; Conda `paper2`. From repository root, scripts (already executed; do not rerun over existing production artifacts):

```bash
python scripts/paper2/run_comment5_earnings_matching.py
python scripts/paper2/run_comment5_earnings_lags.py
python scripts/paper2/run_comment5_financial_overlaps.py
python scripts/paper2/run_comment5_exclusion_regressions.py
```

Outputs under `data/interim/paper2/regressions/post_feedback/comment5/`: C5-B root, C5-C `lags/`, C5-D.1 `financial_overlaps/`, C5-F.1 `exclusion_regressions/`. Each has its own `provenance.json`. Frozen dataset SHA-256 `3119bef5e16e042422f7133fea3ae0ab6530bb6cd3f2d54429e64516de30344c`; original sample SHA-256 `df11c2d813d1e8390c2e7a7f9742241c5a750706a56325d38d1a2e508485332c`. Provenance also records input and script fingerprints, archive hashes and rules. The four uploaded output manifests were independently checked against all 23 uploaded CSV byte hashes during preparation of this record; all matched. Frozen repository inputs and raw archives themselves were not available for independent rehashing here; their fingerprints and estimator validation are from production provenance. Uploaded copies with `(1)` suffix for regression coefficients and contrasts correspond to original unsuffixed names.


| Stage   | Artifact                              |   Rows | SHA-256                                                          |
|:--------|:--------------------------------------|-------:|:-----------------------------------------------------------------|
| C5-B    | earnings_matches.csv                  |  33046 | b8c3a9705bad7324f6cf7634812c2d501e1059595fae0d3f4a5981ada0a003e6 |
| C5-B    | earnings_candidates.csv               |  35409 | 0775075bfd48bd0482e1128b944e63ac19bc7f39114b76c4062d3f49123fbd9b |
| C5-B    | matching_coverage.csv                 |      3 | c2baa27324e5c2f6c50ac13b23408ad3336cca1c8a655fec15d6bd5ada523a58 |
| C5-B    | matching_exceptions.csv               |     58 | aaa021bb668d9b9aa117a3aefae14886bb11bdcb67b8724b23fd40669dfc0a3a |
| C5-C    | earnings_matches_with_sessions.csv    |  33046 | 50448e5f980701c79870cbe8499c7450f3732335c7fd00949d848c5a5b423751 |
| C5-C    | earnings_candidates_with_sessions.csv |  35409 | be37335cd0925aee6835f3dd4e15fc5ba788fcec20a877a184ae2bc6b49381dd |
| C5-C    | lag_summary.csv                       |      6 | f8b4c0fca58f04df5bd0d44520e60236c2d9799237a596d83e22db69ae6d7730 |
| C5-C    | lag_thresholds.csv                    |     24 | 2789e459b740a688aa47ccf1f61ca266c2cf1e7c9284dd0e42a2097202230bcd |
| C5-C    | lag_by_group.csv                      |     27 | 168d9da9d867d924bee4f4ab0253f09f9311e6ecf30797f1cf64eb5abad987a9 |
| C5-C    | annual_overlap_summary.csv            |     36 | 8ab58ea59e79a75abe00510a7ba6212815ad141724493c720b70b252cd36ddd6 |
| C5-D.1  | financial_disclosure_inventory.csv    | 190848 | d7489046d8a0de3de6cd43daf7552b83b37d9ccd619143478e718e0b717c2838 |
| C5-D.1  | financial_overlap_events.csv          |   1458 | 635933e580eb2fd8c36be248cb170667fa6071cadfdcc6f439907aac232fabf4 |
| C5-D.1  | financial_overlap_flags.csv           |  33046 | 0001089536ed6e1d57448c5d3cb7d489f47ebf533b2c831dea3e00d631cb1da2 |
| C5-D.1  | financial_overlap_summary.csv         |    216 | 65749c9a479e8ed54bfa04120ee7dd0ba6eb761acd5aec61e364f6d0bd7e111c |
| C5-F.1  | sample_summary.csv                    |      6 | a382cd39d65195df025a93a286c13fe150985c58cb5883a212dd2252f75ac0b9 |
| C5-F.1  | sample_membership.csv                 |  22266 | 4579839b064e95e84bff9af06672e02cf6b8a63502e38888643ddf37451bed1f |
| C5-F.1  | coefficients.csv                      |    600 | ddd347275fd001239c75a6863222c1ee62456c1f593f97cd59d6fa076394dc12 |
| C5-F.1  | sentiment_coefficients.csv            |    180 | c17e1d3b8d8486fd57803ab8a0f3885089bc36561d381cfe3e0625bbe5d56651 |
| C5-F.1  | new_sentiment_comparison.csv          |     60 | d8c151a0080884156cfb7b75f45edd9f819b8467c5f63e489bd514dd2588db1e |
| C5-F.1  | coefficient_contrasts.csv             |    180 | ff112cadb9906988ee69ed54d8483729cccb1388d5dc60e0d1c64a3e1a19eee2 |
| C5-F.1  | joint_wald_tests.csv                  |    120 | dcf05d6976ff94723e49c7bc505f4daa3a8be922c853016769eda1e82e7ac7d3 |
| C5-F.1  | timing_contrasts.csv                  |     36 | c48252dc4542c31f2b08ac25bff75437cfb665f232bfd72a45fd7cb99fe3f67d |
| C5-F.1  | estimator_diagnostics.csv             |     60 | dd8a4e2cbfe9590c0e86f84804a02824bcc1aebe29f6eaeaaf36a62ae4ec3b95 |


Sample fingerprints (sorted filing IDs joined by newline, no trailing newline):


| sample   | sample_sha256                                                    |
|:---------|:-----------------------------------------------------------------|
| S0       | df11c2d813d1e8390c2e7a7f9742241c5a750706a56325d38d1a2e508485332c |
| S1       | 04a8151557cd38e717bfa1f3169364fe4a0361831d8fc6da0ecb8d63f4714eea |
| S2       | 1689d29e6886fe187b7f71dccf93410127b28fe1bd86ff151594313387137c06 |
| S3       | 5ece38ac05e3e1d290afacd63e881a9fa7626906c6aaa3f8a57a35b172382a9a |
| S4       | d82a83fbfc7f3e2e8ab4a7c497d2c1c3e18d9e6c3565fea35e1ad0f83243064b |
| S5       | 1a942a2a6549cd615f4406004baa4b8afd3c5010db8251aebecddec7596d37a9 |

