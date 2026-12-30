# Frankel, Jennings & Lee (2016)

## Local filename

Frankel_Jennings_Lee_Unstructured_2015.pdf

**Source version:** May 2015 working paper, SSRN 2563940 (60 PDF pages). The published citation is given below. All numerical results, equations, table references and manuscript pagination in this note refer to the uploaded working paper, not a verified copy of the final journal article.

## Citation

```bibtex
@article{frankel2016unstructured,
  title={Using unstructured and qualitative disclosures to explain accruals},
  author={Frankel, Richard and Jennings, Jared and Lee, Joshua},
  journal={Journal of Accounting and Economics},
  volume={62},
  number={2-3},
  pages={209--227},
  year={2016},
  doi={10.1016/j.jacceco.2016.07.003}
}
```

Working paper: https://ssrn.com/abstract=2563940

## Research question

Do unstructured qualitative disclosures in MD&A contain information about the economic and accounting processes that generate accruals? Does the portion of accruals predicted from text exhibit greater persistence, and can MD&A text improve forecasts of future operating cash flows beyond conventional financial statement variables?

The paper treats narrative disclosure as a source of information about measurable firm fundamentals rather than simply as a source of sentiment or investor news. The economic relevance of the approach is assessed through accrual generation, earnings persistence and future cash flows.

This is especially relevant to the Paper 2 research reset: the authors connect a text-derived measure to the persistence of a financial outcome. Their question is not, however, whether changes in management's explanations distinguish temporary operating deterioration from persistent economic weakness.

## Data

- U.S. publicly traded firms, fiscal years 1994–2013.
- 71,847 firm-year observations with sufficient variables for the primary accrual model.
- MD&A sections extracted from SEC EDGAR 10-K filings using Python; accounting data from Compustat.
- 296,329 distinct retained words and two-word phrases; a term must appear in the MD&A of at least ten firms in each year.
- 54,110 firm-years in the persistence analysis (Table 5), requiring CRSP data for comparability with earlier earnings-quality research.
- 65,843 firm-years in the future cash-flow analysis (Table 9, Panel D).
- Additional analysis of 55,869 quarterly earnings conference-call transcripts from Factiva's FD Wire, 2002–2013, representing 18,232 firm-years.

## Methods

### 1. Text-predicted accruals

The authors use support-vector regression (SVR) to accommodate a very large number of textual predictors relative to the number of observations. The predictors are counts of individual words and two-word phrases drawn from the current MD&A. The target is current-year working-capital accruals scaled by lagged assets.

Two separate estimation schemes are used:

- Industry-specific SVR: estimate using firms in the same GICS industry in years t−5 through t−1.
- Annual pooled SVR: estimate using all firms in year t−1.

Apply the historically estimated coefficients to the current MD&A in year t. Average the two predictions to obtain BD Accruals (the authors' big-data accruals).

The model therefore has a time-ordered training design, but its main textual inputs are the current document, not the difference between successive documents. It learns patterns associated with a quantitative target without requiring researcher-defined semantic categories.

### 2. Incremental explanatory power

The baseline is a modified Dechow and Dichev (2002) working-capital accrual model, incorporating extensions by McNichols (2002) and Ball and Shivakumar (2005).

The main baseline (Equation 2) includes lagged and current operating cash flows, a negative-current-CFO indicator and interaction, changes in cash sales and property, plant and equipment, along with industry and year effects. Future cash flow is omitted from this baseline and introduced separately in Table 9, Panel B.

Equation 3 adds BD Accruals to determine whether information extracted from text explains accruals beyond established accounting variables.

### 3. Earnings persistence

Following Sloan (1996), Equation 4 regresses next-year ROA (net income in t+1 scaled by assets at the end of t) on current operating cash flow and current accruals. The authors then decompose accruals into:

- BD Accruals: the portion predicted using MD&A text.
- Non-BD Accruals: actual accruals minus BD Accruals.

Compare the estimated coefficients on these components in explaining next-year ROA. A formal F-test evaluates the difference between the coefficients.

They repeat this methodology for estimated discretionary and nondiscretionary accrual components (Equations 5–6). Table 5 includes industry and year fixed effects, firm-clustered standard errors and 1st/99th percentile winsorization of continuous variables.

Persistence in this study is consequently the relationship between current earnings components and subsequent earnings, not the duration of an individual reported economic condition.

### 4. Future cash flows

In Section 7.4 (Equation 10), train the SVR to predict next-year operating cash flow directly from the current MD&A. Test the resulting textual prediction alongside a conventional cash-flow prediction model based on current financial statement information.

The accounting benchmark follows Barth, Cram and Nelson (2001), incorporating operating cash flow, changes in accrual components and depreciation.

There is a notation inconsistency in the version supplied: Equation 10 uses CFO at t, while Table 9 Panel D labels that regressor CFO at t−1. Verify against the published version before reproducing the exact specification.

## Main findings

### 1. Narrative disclosures explain current accruals (Table 4)

| Model | Adjusted R² |
|---|---:|
| Accounting benchmark | 0.162 |
| Benchmark plus BD Accruals | 0.201 |

The increase is 3.9 percentage points, or approximately 24.1% relative to the baseline. The coefficient on BD Accruals is 0.370 (p < 0.01). Industry-specific regressions also yield incremental explanatory power, although the improvements are smaller.

These are explanatory-model fit statistics, not evidence of a 24.1% improvement in held-out forecasts of future earnings.

### 2. Text-predicted accruals are more persistent (Table 5)

The dependent variable is next-year ROA.

| Current-period component | Coefficient |
|---|---:|
| Operating cash flow, baseline | 0.635 |
| Total accruals, baseline | 0.472 |
| BD Accruals, decomposed model | 0.518 |
| Non-BD Accruals, decomposed model | 0.466 |

The difference between the two accrual coefficients is 0.052 (F = 7.85, p = 0.005). This is a direct test of differential persistence, not merely a comparison of which individual coefficients are significant.

The decomposition of discretionary and nondiscretionary accruals qualifies the interpretation:

| Component | Text-predicted | Residual | Equality-test p-value |
|---|---:|---:|---:|
| Discretionary accruals | 0.531 | 0.501 | 0.161 |
| Nondiscretionary accruals | 0.633 | 0.489 | < 0.001 |

The evidence of differential persistence is strong for nondiscretionary accruals but not statistically established for discretionary accruals. The manuscript's broad discussion of both components should therefore be qualified.

Importantly, adjusted R² is 0.495 both before and after the aggregate decomposition (to the reported precision). The result is evidence of heterogeneous persistence, not a large increase in model fit for next-year ROA.

### 3. Incremental information and construct validity (Tables 6–8)

- MD&A-based accrual predictions have less explanatory power following class-action litigation.
- Explanatory power is lower for less readable disclosures when readability is proxied by word count and file size. The reported evidence is not equally strong across all readability measures.
- The textual accrual measure is more useful when earnings are more volatile and harder to forecast from fundamentals.
- These associations are consistent with the measure capturing meaningful disclosure content, but they do not establish a causal effect of managerial disclosure choices.

### 4. Does the narrative explain innovations or mainly persistent levels? (Table 9, Panel C)

This is particularly important for the proposed Paper 2.

When lagged actual accruals are added to the accounting benchmark, adjusted R² rises from 0.162 to 0.202. Adding BD Accruals then increases it to 0.210, an improvement of only about 4.0% relative to the lag-augmented benchmark.

BD Accruals remain significant (coefficient 0.222, p < 0.01), so the text contains incremental information about changes in accruals. However, the much smaller improvement after accounting for past accruals indicates that much of the original explanatory contribution concerns persistent levels rather than innovations.

This does not test year-over-year changes in the text itself. It tests the current text-derived predictor against an augmented financial benchmark.

Other Table 9 robustness tests:

- Excluding phrases referring directly to accrual components leaves adjusted R² at 0.201 (Panel A), providing evidence against simple mechanical recitation as the entire explanation.
- Adding realized next-year cash flows to the accrual model produces adjusted R² of 0.207 without and 0.235 with the text measure (Panel B). This is an ex post accrual-explanation exercise, not an ex ante forecasting specification.

### 5. MD&A predicts future operating cash flows (Table 9, Panel D)

| Model | Adjusted R² |
|---|---:|
| Financial statement benchmark | 0.538 |
| Benchmark plus text-derived future CFO prediction | 0.566 |

The improvement is 2.8 percentage points, or 5.2% relative to the benchmark. The coefficient on the textual prediction is 0.358 (p < 0.01).

The text predictor is constructed using historically estimated SVR coefficients. Nevertheless, the reported adjusted R² of the second-stage regression should not be treated as a fully held-out economic forecasting performance measure.

### 6. Additional analyses

In the conference-call subsample (Table 10), the MD&A-derived and call-derived accrual predictions provide similar incremental explanatory power. Including both raises adjusted R² from 0.159 to 0.188.

The time-series analysis in Section 7.6 finds a positive trend in the incremental explanatory power of MD&A over the sample period. This is a change in the annual usefulness of the textual model, not a proposition-level longitudinal comparison of disclosures.

## Relevance to my paper

**Priority: High — direct economic precedent for the persistence and earnings-recovery direction.**

Frankel et al. demonstrate that narrative financial disclosures can contain information about the persistence of earnings components and about future cash flows. We therefore cannot claim originality for linking qualitative disclosure to earnings persistence or for using machine learning to extract predictive information about future fundamentals.

The distinction that remains potentially available is a different economic construct: the evolution of disclosed adverse business conditions and its association with the persistence of operating deterioration and subsequent recovery.

| Dimension | Frankel et al. | Proposed Paper 2 |
|---|---|---|
| Economic construct | Accrual generation and persistence | Persistence of adverse operating conditions and earnings recovery |
| Text inputs | Current MD&A word and phrase counts | Semantically matched propositions across successive MD&As |
| Target | Working-capital accruals; next-year net-income ROA and CFO | Subsequent operating profitability conditional on deterioration |
| Method | Supervised target prediction | Economically interpretable condition trajectories |
| Longitudinal element | Rolling estimation windows; historical accrual controls | Tracking the same disclosed business condition within a firm |
| Incremental information | Against financial statement benchmarks | Against financial history, current-only narrative and disclosure-change benchmarks |

### Potential extension using vertical pairwise comparison

Provisional research question:

> Can the evolution of management's explanations of poor financial performance help distinguish temporary earnings deterioration from persistent economic weakness?

Rather than labeling all text as new, revised or unchanged and interpreting those labels as economic states, track specific adverse conditions. Candidate distinctions include an emerging condition, a continuing condition, worsening or improving conditions, and explicit resolution.

Examples might include repeated demand weakness, escalation of input-cost pressures, or an explicitly resolved production disruption. These are hypotheses about disclosed circumstances; repetition does not prove economic persistence, and disappearance of a sentence does not establish resolution.

For a company with deteriorating profitability in year t, test whether disclosed condition trajectories help predict subsequent recovery beyond current performance, past performance and other information already available at filing. A current-only semantic baseline is indispensable because management may explicitly describe the history of a condition in the current annual report.

Neither the anticipated direction of the relationships nor the availability of sufficient observations is established. A newly disclosed problem can be highly persistent; a recurring problem may be cyclical. The proposed research has to distinguish such cases empirically and avoid claiming that disclosure causes economic recovery.

### Empirical implications for Paper 2

1. Establish a strong accounting-only recovery benchmark including historical profitability and the size of the deterioration; avoid relying solely on current financial levels.
2. Compare that benchmark with current-document tone and semantic content, aggregate textual change, and finally condition-level longitudinal measures.
3. Test incremental performance on a common sample and distinguish in-sample fit, formal coefficient contrasts and out-of-time predictive improvement.
4. Predefine recovery as an economic outcome (e.g., subsequent change in operating profitability conditional on current deterioration, or return toward pre-deterioration profitability). A regression of future earnings levels alone is not sufficient to establish differential recovery.
5. Use financial and narrative information available by the filing date; ensure outcome periods and training splits do not leak future disclosures or realizations. Assess whether quantitative earnings guidance already conveys the same information.
6. If contrasting categories, follow Table 5's example of testing coefficient differences directly and reporting economic magnitudes, rather than inferring differences from separate significance levels.
7. Preserve the existing frozen EDINET pipeline. These are design considerations for the literature-review stage, not instructions to run further regressions yet.

## How I might cite it

- Qualitative MD&A disclosures contain incremental information about accrual generation beyond conventional financial-statement variables (Frankel et al., 2016).
- Accruals predicted from MD&A text exhibit greater estimated persistence than residual accruals, particularly for nondiscretionary accruals.
- Current MD&A text can be useful in predicting future cash flows.
- The explanatory contribution of textual information is smaller when prior-period accruals are included, emphasizing the importance of strong historical financial benchmarks.
- Our proposed question differs by investigating the evolution of individually matched economic conditions and its relation to subsequent recovery, rather than using current-document lexical patterns to predict accruals. This distinction is a candidate contribution, not an established literature gap.

## Possible literature-review section

Primary: Narrative disclosures, earnings quality and persistence.

Secondary: Incremental information beyond financial statements; text-based forecasting; comparison of current-document and longitudinal analysis.

Related papers to follow: Sloan (1996); Dechow and Dichev (2002); Barth, Cram and Nelson (2001); Dechow, Ge and Schrand (2010); Li (2008). These are relevant for the earnings-quality and quantitative benchmark traditions; prioritize according to closeness to the recovery question.

## Important page numbers

Page numbers are manuscript pages, with PDF page numbers in parentheses.

- pp. 1–5 (PDF 3–7): Research motivation, model overview and contribution.
- pp. 9–14 (PDF 11–16): Accrual benchmark and historically trained SVR predictors.
- pp. 15–17 (PDF 17–19): Sample and principal accrual results; Table 4.
- pp. 18–21 (PDF 20–23): Persistence specification and findings; Table 5 on p. 50 (PDF 52).
- pp. 21–25 (PDF 23–27): Litigation, readability and earnings-volatility tests.
- pp. 26–28 (PDF 28–30): Additional accrual tests, particularly the role of lagged accruals.
- p. 29 (PDF 31): Future cash-flow prediction.
- Table 9, Panel C, p. 56 (PDF 58): Incremental text information after controlling for lagged accruals.
- Table 9, Panel D, p. 57 (PDF 59): Future operating cash-flow results.
- pp. 31–34 (PDF 33–36): Time-series analysis and conclusion.

## Caveats / limitations

- The paper establishes differential persistence of accounting accrual components, not the persistence of a particular adverse operating condition or earnings recovery after poor performance.
- A fitted lexical predictor can capture industry, firm, business-model or disclosure-style characteristics; predictive associations alone do not provide a semantic interpretation for individual phrases or identify managerial intent.
- The strongest persistence result is for nondiscretionary accruals; the discretionary contrast is insignificant.
- Statistical significance of differential slopes need not imply material gains in forecasting accuracy. The aggregate accrual decomposition produces essentially unchanged adjusted R² for next-year ROA.
- The paper does not establish incremental information beyond a matched current-only semantic model versus a longitudinal model, because it does not conduct that comparison.
- Historical SVR estimation helps address overfitting, but fiscal-year labels alone should not be assumed to guarantee information availability at a precise real-time prediction date.
- Sample, accounting standards, disclosure institutions and language differ from modern Japanese EDINET filings.
- The 2015 manuscript is not the final published version; confirm pagination, numerical specifications and any post-review changes before citing detailed results externally.
- Our proposed contribution remains provisional pending a broader review of economic persistence, earnings recovery and longitudinal disclosure research.

## Assessment for the research reset

The paper strengthens the economic foundation while raising the standard for originality. It shows that a text-to-persistence result is not novel by itself. It also supplies an instructive benchmark: the narrative measure contributes far less once historical accruals are taken into account.

The defensible next question is whether economically interpretable disclosure trajectories contain incremental information about recovery from deteriorating operating performance that current-report analysis and conventional financial predictors do not already capture. Establishing that distinction requires additional literature review before committing to a new empirical design.
