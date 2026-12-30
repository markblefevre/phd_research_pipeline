# Rahman (2023)

## Local filename

Rahman_Narrative_Tone_2023.pdf

**Source version:** Accepted manuscript of the 2023 article, 49 PDF pages, provided through Brunel University's repository under a CC BY-NC-ND 4.0 license. Manuscript and PDF page numbers coincide in this copy. Detailed results refer to this accepted manuscript.

## Citation

```bibtex
@article{rahman2023narrative,
  title={Narrative tone and earnings persistence},
  author={Rahman, Sheehan},
  journal={Journal of International Accounting, Auditing and Taxation},
  volume={52},
  pages={100562},
  year={2023},
  doi={10.1016/j.intaccaudtax.2023.100562}
}
```

Repository: https://bura.brunel.ac.uk/handle/2438/26875

## Research question

Do managers use annual-report tone to communicate the persistence of earnings? Is the relationship asymmetric for positive and negative words, for technology versus other firms, and for profitable versus loss-making firms?

The study directly connects financial disclosure sentiment to earnings quality. It is especially close to our proposed economic persistence and earnings recovery question, and extends the lexical-persistence analysis of Li (2008).

## Economic mechanism and hypotheses

The author adopts an investor expectations-adjustment interpretation: managers of firms with more sustainable earnings have incentives to signal their underlying earnings quality and align capital providers' expectations with managerial expectations.

- H1: Net tone is positively associated with earnings persistence.
- H2: Negativity has a stronger negative relationship with persistence than positivity.
- H3: The alignment is weaker in technology firms than in non-technology firms.

The first hypothesis refers broadly to persistence of current earnings, which is not intrinsically good for firms making losses. Additional analyses distinguish profit firms from loss firms. The author explicitly states that the empirical study identifies associations, not causation.

## Data

- Nonfinancial FTSE All-Share Index firms, United Kingdom, fiscal years 2005–2019.
- Annual reports from FAME and AnnualReports.co.uk; financial data from DataStream.
- Initial sample: 3,511 annual reports from 304 firms.
- 184 unreadable reports, followed by 30 with missing financial data, excluded.
- Final sample: 3,297 firm-years from 297 firms.
- Profit subsample: 2,899 firm-years; loss subsample: 398 firm-years.
- Sample requires earnings information at least two years ahead, which contributes to a much smaller final-year cohort.
- Additional analysis: 1,038 manually scored UK Interim Management Statements (IMS), 2008–2013, from Rahman (2019).
- Annual earnings: earnings before extraordinary items / total assets. Operating profit / total assets and EBIT / total assets are used in robustness checks.

## Methods

### 1. Text-level measures

Full annual report narratives, not isolated MD&A, are processed with CFIE-FRSE (WordStat8 used as fallback). Two finance-specific dictionaries are used separately: Henry (2008) and Loughran and McDonald (2011).

For each dictionary:

- Net tone = (P − N)/(P + N), where P and N count positive and negative words.
- Positivity = P / total words.
- Negativity = N / total words.

In the principal regressions the author states that the tone and positivity/negativity measures are standardized to mean zero and standard deviation one. Raw measures and a total-word denominator for net tone are considered in robustness checks.

Note: Equation 4 contains an apparent typographical error for the LM negative-word numerator (it prints POSITIVELM); the surrounding description and intended construct clearly refer to negative words.

This is a whole-document bag-of-words method and does not identify the economic issue to which a positive or negative expression refers. No semantic comparison with a prior report is used.

### 2. Earnings persistence (Equation 5)

Regress future earnings at t+1 and t+2 on current earnings, current tone, and their interaction:

EARN(t+h) = α + β1 TONE(t) + β2 EARN(t) + β3 [TONE(t) × EARN(t)] + controls + error.

The control variables include absolute accruals, returns, size, book-to-market, return and earnings volatility, age, business and geographic segments and dividends. Each is also interacted with current earnings. Industry and year fixed effects are included and standard errors are clustered two-way at firm and year levels.

The tone–earnings interaction estimates how the conditional persistence slope changes with tone. It is not simply a regression of future earnings on tone. The full slope depends on the other interacted variables.

### 3. Positivity and negativity (Equation 6)

Replace net tone with separate positivity and negativity variables and their interactions with current earnings. This permits the use of positive and negative expressions to have different associations and avoids assuming that net tone captures all relevant variation.

### 4. Heterogeneity (Equation 7 and Section 5)

Include technology-industry indicators and triple interactions to investigate differences by industry. Separately estimate the main regressions for currently profitable and currently loss-making observations.

For the manually scored interim-disclosure sample, use half-yearly outcomes and firm, year and half-year fixed effects in the basic tone models.

## Main findings

### 1. Net tone and earnings persistence (Table 3)

The interactions between tone and current earnings are positive across dictionaries and horizons.

| Interaction | t+1 coefficient | t+2 coefficient |
|---|---:|---:|
| Henry tone × current earnings | +0.0305** | +0.0315** |
| LM tone × current earnings | +0.0453*** | +0.0374*** |

** p < 0.05; *** p < 0.01.

These coefficients are changes in the persistence slope, not percentage-point changes in future ROA. There is an inconsistency in the manuscript's economic-magnitude discussion: it describes the main predictors as standardized but then multiplies the Table 3 coefficients by the raw tone standard deviations (0.283 and 0.281). If the regressors are indeed standardized, a one-standard-deviation raw-tone change corresponds to a one-unit standardized change, so that additional multiplication would be inappropriate. Do not reuse the reported SD-effect magnitudes without checking the final article or estimation data.

### 2. Positive versus negative language (Table 4)

| Interaction | t+1 coefficient | t+2 coefficient |
|---|---:|---:|
| Henry positivity × earnings | −0.0094 | −0.0201 |
| Henry negativity × earnings | −0.0525*** | −0.0470*** |
| LM positivity × earnings | −0.0104 | −0.0291 |
| LM negativity × earnings | −0.0494*** | −0.0240 |

*** p < 0.01; unmarked estimates are not statistically significant at 10%.

The negative-word interactions are negative and significant in three of four specifications; the positive-word interactions are not significant. This suggests that the net-tone finding may be driven mainly by negative language. The two-year LM result is weaker.

The manuscript compares signs and significance to motivate H2. A formal test of the difference between the positive and negative interactions is not reported in Table 4. A significant coefficient and an insignificant coefficient are not by themselves proof of a significant difference.

### 3. Technology firms (Table 5)

The author interprets stronger results for non-technology firms as evidence that alignment is weaker among technology firms. However, the net-tone triple interactions are insignificant across the specifications. In an interacted model, the technology slope is the sum of the baseline and triple-interaction coefficients; the triple interaction itself is the difference between slopes.

Consequently, the insignificance of the triple interaction does not establish a statistically different technology slope, nor a zero association in technology firms. The additional interim-sample results are mixed.

### 4. Profit firms versus loss firms (Table 6)

This is the most important result for our research reset.

Net-tone interactions (Panel A) in profit firms are positive and significant at 1%: Henry 0.0402 and 0.0477; LM 0.0483 and 0.0466 at one- and two-year horizons. Net-tone interactions in the loss subsample (Panel B) are not statistically significant.

Separating positive and negative word frequencies yields a more nuanced pattern (Panels C–D):

| Group and interaction | Henry t+1 | Henry t+2 | LM t+1 | LM t+2 |
|---|---:|---:|---:|---:|
| Profit, positivity × earnings | 0.0057 | −0.0064 | 0.0050 | −0.0135 |
| Profit, negativity × earnings | −0.0553*** | −0.0582*** | −0.0528*** | −0.0319 |
| Loss, positivity × earnings | −0.0921*** | −0.1978*** | −0.0875*** | −0.1371** |
| Loss, negativity × earnings | −0.0254 | −0.1117*** | −0.0599*** | −0.1240*** |

** p < 0.05; *** p < 0.01.

In the loss sample, a negative interaction means that a higher tonal component reduces the slope on a negative current earnings value. Holding other terms fixed, its interaction contribution to future earnings is positive. However, the overall marginal effect of tone also includes its main effect and the relevant model structure. A negative persistence interaction is not alone evidence that firms actually cross the zero-profit threshold, nor does it directly establish an increased probability of recovery.

The author interprets positivity in loss firms as a signal of less persistent losses. This is directly relevant to our question; we cannot claim that the relationship between positive language and potential earnings recovery after losses has not been considered.

The profit sample is much larger than the loss sample. Separate estimates do not establish cross-group coefficient differences without a direct test, and the distinction is profit/loss status rather than whether financial performance has deteriorated year over year.

### 5. Additional tests (Table 7 and Section 5.3)

The author uses manually scored interim management statements to test generalizability. The net-tone interactions with interim earnings are positive (0.0418 at one half-year, p < 0.10; 0.0572 at two half-years, p < 0.05). Negative-tone interactions are −0.0835 and −0.0742 (both p < 0.05), while positivity interactions are insignificant.

The manuscript reports qualitatively similar annual results when using raw tone scores, alternative tone denominators and different earnings proxies (including operating ROA), and alternative one-way or two-way clustering specifications. Detailed estimates for these checks are not tabulated.

## Relevance to my paper

**Priority: Essential close prior literature.**

Rahman is considerably closer to the proposed Paper 2 than a general reference on sentiment and short-window returns. The paper explicitly examines tone and persistence, compares positive and negative language, differentiates profit and loss firms and interprets some results as evidence of less persistent losses.

| Dimension | Rahman (2023) | Proposed Paper 2 |
|---|---|---|
| Main economic construct | Persistence of current earnings | Persistence and recovery of deterioration in operating performance |
| Text input | Current annual report | Consecutive annual MD&As |
| Measurement | Dictionary net tone, positivity and negativity | Semantically matched conditions and changes in their economic state |
| Heterogeneity | Profit/loss and technology classifications | Initial deterioration, condition trajectory and economic context |
| Outcome | Future earnings conditional on current earnings and tone interactions | Future operating performance and recovery conditional on abnormal decline |
| Incremental benchmark | Current financial variables and their interactions | Financial history, nonlinear mean reversion, numerical guidance, current-only semantic measures and aggregate novelty |

### Where our potential distinction lies

Rahman's tone cannot distinguish the substance of different equally negative narratives, such as a newly disclosed temporary supply interruption, structurally weakening demand or the worsening of a previously described production problem. A bag-of-words score may be similar even when the economic implications differ.

Our longitudinal approach could track the reported condition itself and classify whether it is emerging, recurring, worsening, improving or explicitly resolved. This permits a direct economic question rather than assuming that the sign of sentiment is the sign of future financial performance.

However, a current MD&A may explicitly describe prior events, so a current-document semantic classifier is a necessary comparator. Incremental evidence must come from correctly tracked changes across documents, not from using an LLM rather than a dictionary. Neither reported textual repetition nor disappearance is proof of an economic condition's persistence or resolution.

### Implications for an empirical design

1. Distinguish loss status from deteriorating profitability; an economically meaningful recovery question can include firms still reporting profits.
2. Measure recovery explicitly (e.g., future change in operating profitability conditional on deterioration, or movement toward an appropriately estimated normal level), not only a future-earnings-level regression.
3. Incorporate separate positivity and negativity baselines rather than relying solely on net tone. Our existing sentiment measure is not necessarily equivalent to dictionary frequencies; make the comparison fair and transparent.
4. Control for nonlinear mean reversion and financial histories (Fama and French, 2000); quantitative management guidance and other information available by the filing date should be considered.
5. Include a current-document semantic assessment, aggregate longitudinal textual change and finally matched condition transitions on a common sample.
6. Use formal coefficient contrasts or correctly specified interaction tests for differences across trajectories. Evaluate economic magnitudes and out-of-time incremental predictive performance, not only significance.
7. Do not infer intentional strategic reporting or a causal effect of tone on recovery from these observational associations.

## How I might cite it

- Rahman (2023) finds a positive association between current annual-report tone and earnings persistence in UK firms, more evident for currently profitable firms than for loss-making firms.
- Separate positive and negative word frequencies reveal asymmetries hidden within net tone: positive language is associated with a lower persistence slope among loss firms.
- Our proposed study would examine the substantive evolution of reported adverse conditions rather than the lexical distribution of the latest report.
- The latter distinction remains a candidate contribution until the directly relevant literature and current-only benchmarks have been assessed.

## Possible literature-review section

Primary: Narrative tone and earnings persistence; economic foundations of disclosure-based recovery prediction.

Secondary: Earnings-quality asymmetries, investor expectations adjustment, and lexical versus semantic measurement.

Related: Li (2008); Hayn (1995); Basu (1997); Dechow et al. (2010); Davis et al. (2012); Huang et al. (2014); Rahman (2019). These references should be prioritized by closeness to the proposed recovery outcome rather than treated as an automatic new retrieval list.

## Important page numbers

- pp. 1–4: Research question, main results and contribution.
- pp. 8–12: Earnings persistence, distinctions from Li (2008), hypotheses.
- pp. 12–17: UK sample, dictionary methods and financial variables.
- pp. 19–22: Main persistence models and results; Table 3 p. 40, Table 4 p. 41.
- pp. 22–24: Technology-industry interactions; Table 5 pp. 42–43.
- pp. 24–28: Profit/loss subsamples and implications; Table 6 pp. 44–45.
- pp. 28–31: Manual interim statement analysis and robustness; Table 7 pp. 46–48.
- pp. 31–32: Conclusions.
- Appendix A: Variable definitions; Appendix B: Interim narrative classification.

## Caveats / limitations

The source is an accepted manuscript and contains some minor notation and magnitude inconsistencies noted above. Sample size is modest relative to our Japanese panel, particularly for loss firms. Requiring two subsequent years of earnings may introduce survivorship/composition effects. English dictionary tone is sensitive to context and negation and does not reveal condition identity or temporal evolution. Inference is not causal, and some comparative interpretations are stronger than the formal tests establish. High fit in the loss subsample is not evidence of out-of-time predictive performance. The UK institutional setting and full-report scope differ from our Japanese MD&A.

## Assessment for the research reset

Rahman materially raises the bar for the proposed contribution. It shows that the association of current narrative tone with earnings persistence, including the discontinuation of losses, is already in the literature. We should neither ignore this overlap nor conclude that the question is exhausted: the potential gap is whether the evolution of semantically identified economic conditions adds information about differential recovery beyond the current report and established economic predictors.

The next stage should synthesize the literature around that narrower question before any further data processing or regression experiments. This paper is an essential comparator irrespective of journal ranking.
