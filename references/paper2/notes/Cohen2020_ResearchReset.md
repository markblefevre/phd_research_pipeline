# Cohen, Malloy & Nguyen (2020) — Research Reset Supplement

## Local filename

Cohen_Malloy_Nguyen_2020_Lazy_Prices(1).pdf

**Source version:** NBER Working Paper 25084, September 2018, revised March 2019 (90 PDF pages). This supplements the existing Cohen2020.md literature note, rather than replacing it. The uploaded PDF is not the final published Journal of Finance version. The table numbers below refer to the displayed tables in this working paper.

## Citation

```bibtex
@article{cohen2020lazy,
  title={Lazy prices},
  author={Cohen, Lauren and Malloy, Christopher and Nguyen, Quoc},
  journal={The Journal of Finance},
  volume={75},
  number={3},
  pages={1371--1415},
  year={2020},
  doi={10.1111/jofi.12885}
}
```

## Research question

Do changes in successive periodic corporate reports reveal economically important information about future firm operations and stock returns that investors do not fully incorporate at the time of disclosure?

For the December 2026 research reset, the critical question is how far this paper already addresses the economic value of longitudinal comparisons, the nature or sign of the changes, future financial fundamentals, and the investor's ability to compare the current disclosure with the prior period.

## Data

- U.S. periodic filings from EDGAR, 1995–2014, covering 10-Ks and 10-Qs and variants.
- Approximately 86,965 annual and 258,271 quarterly filings before similarity-measure and other sample restrictions (Table I).
- Accounting and market data from Compustat and CRSP, analyst data from I/B/E/S.
- EDGAR download records as a proxy for investor attention to consecutive filings.
- Textual measures constructed for entire filings, particular filing sections and changed words/phrases.

Annual reports are compared with the preceding annual report; quarterly reports with the same fiscal quarter in the previous year.

## Methods

### 1. Four longitudinal similarity measures

- Cosine similarity of word-frequency vectors.
- Jaccard word-set similarity.
- Minimum edit distance.
- A side-by-side text-difference measure counting the words involved in additions, removals and modifications and normalizing relative to document size.

The last measure is particularly important when assessing our contribution. Cohen et al. already compare the content of additions, deletions and modifications at a lexical level. We should not imply their analysis is restricted solely to aggregate cosine scores.

### 2. Economic content of changes

The authors analyze negative sentiment, uncertainty and litigious language in changed text using Loughran and McDonald's financial dictionary. They also identify executive changes and examine the informativeness of particular filing sections.

They distinguish positive and negative changes, and test whether document similarity predicts returns beyond sentiment, changes in sentiment and document length (Table VI and Appendix Table A-9).

### 3. Future fundamentals

Section IV.E studies future firm operations rather than only market returns.

Table IX, as actually printed in this draft, includes regressions of operating income before depreciation, net income and sales, each scaled by lagged total assets, on lagged similarity. The narrative specifies a two-quarter-ahead horizon. Table notes report month, industry and firm fixed effects, 1% winsorization, and standard errors clustered at the month level.

Importantly, the displayed specification does not show current or historical accounting-performance controls beyond fixed effects. This is not the same as a conditional earnings-persistence or earnings-recovery model. It establishes the predictive association of textual change with future levels of operating outcomes.

### 4. Explicit comparisons in the current report

This is a significant result for our proposed question that was not adequately emphasized in our original notes.

The authors identify explicit references to comparative periods and financial variables in current filings. Table X Panel B matches a financial-variable term with a comparative expression within ten words.

They examine whether the return predictability of longitudinal textual similarity differs between firms whose current documents contain such comparisons and firms whose documents do not.

### 5. Investor attention and alternative outcomes

The authors also examine whether investors download both years of reports (Table VIII), distraction around other earnings announcements (Appendix A-10), and changes in future events, including subsequent earnings surprises, short interest, 8-Ks and bankruptcy (Appendix A-7).

## Main findings

### Real economic outcomes — Table IX (PDF p. 46)

| Similarity measure | Future operating income | Future net income | Future sales |
|---|---:|---:|---:|
| Cosine | +0.50 (t=1.96) | +0.48 (t=1.44) | +0.01 (t=1.95) |
| Jaccard | +0.68 (t=10.68) | +0.89 (t=10.48) | +0.01 (t=7.83) |
| Minimum edit distance | +0.65 (t=12.48) | +0.75 (t=10.89) | +0.02 (t=14.48) |
| Simple similarity | +0.51 (t=7.80) | +0.71 (t=8.41) | +0.01 (t=6.85) |

Dependent variables are multiplied by 100, as specified in the table. Higher similarity generally predicts more favorable future operating outcomes. The cosine estimates are notably weaker, and the cosine/net-income coefficient is not statistically significant. Do not repeat the narrative's broad claim that all measures significantly predict all outcomes without this qualification.

### Explicitly comparative statements — Table X (PDF p. 47)

For the value-weighted five-factor monthly alpha of the high-minus-low Jaccard similarity quintiles:

| Explicit comparative statements | Monthly alpha spread | t-statistic |
|---|---:|---:|
| Yes | 0.09 percentage points | 0.34 |
| No | 0.53 percentage points | 3.51 |

The results are consistent with the idea that direct comparison cues in the current report facilitate investors' processing of changes. They do not, by themselves, provide a formal test of the difference between the two spreads or demonstrate that investors use a particular economic proposition.

The main text reverses the references to Tables IX and X. Use the printed titles above when working with this PDF. Verify the final published version before citing table numbers externally.

### Other findings relevant to the reset

- The general text-change measure predicts delayed rather than immediate market responses; the immediate reaction is stronger among firms whose investors are proxied as comparing both reports (Appendix A-8).
- Sentiment and similarity contain distinct predictive information. The signed-direction and topic results mean that neither basic sentiment changes nor a simple negative-text-change strategy is a new contribution.
- Section IV.A and Tables V–VI document the relation between textual changes and negative sentiment, uncertainty, litigation and leadership changes, and incremental return associations.
- The main section-specific MD&A effect is less pronounced than the strongest risk-factor result. It would be misleading to apply the risk-factor portfolio alpha to our MD&A research.

## Relevance to my paper

This is both a foundational reference and a demanding competitive benchmark. It already establishes a core economic reason for using longitudinal text: changes in disclosures are signals of future operations and subsequent returns.

Merely showing that textual changes predict future earnings in Japanese companies, or that semantic similarity predicts better than lexical similarity, may amount to a modest extension. It would not necessarily answer a new economic question.

Our candidate distinction is between the extent of textual change and the trajectory of a specific economic condition.

Example (hypothetical):

| Previous disclosure | Current disclosure | Reported trajectory |
|---|---|---|
| Normal demand | Demand has weakened and reduced profits | Newly reported adverse condition |
| Weak demand reduced profits | Weak demand continues to reduce profits | Recurring adverse condition |
| Weak demand reduced profits | Demand has recovered | Improving condition |

The middle row may have little textual novelty yet contain economically important evidence of a persistent problem. Conversely, a high modification score may reflect a newly emerging shock or the resolution of a previous one.

**Potential research question:** Does the evolution of specific adverse operating conditions described by management help distinguish temporary deterioration in profitability from persistent economic weakness?

The proposed outcome should be earnings persistence or recovery conditional on financial history and current information, rather than merely a future earnings level. This is important because prior papers already show that aggregate similarity predicts future operating outcomes.

### Incremental information test

A credible design must compare:

1. Historical and current financial data, including published numerical management guidance where available.
2. Aggregate textual similarity and signed tone measures, including current and historical tone.
3. Current-report-only economic information, extracted using an equally capable model. It should capture explicit statements of recurrence, resolution and temporal comparison.
4. The same economic information augmented with genuine prior-report evidence.

Table X directly motivates the third benchmark. Current disclosures can already communicate changes relative to prior periods. The new method must demonstrate added value from comparing the actual earlier report, not simply interpreting explicit comparison phrases in today's narrative.

Assess whether prior/current economic subject correspondence is measurable and reproducible. A repeated negative phrase is not automatically a persistent problem, and removal of a statement is not automatically resolution. Distinguish actual reporting periods, segment/subject, causally attributed operating effect, and scope.

### Why the proposed question differs

Cohen et al.'s principal signal is similarity and they exploit its predictive relation with firm outcomes and investor attention. The candidate project would investigate the nature of recurring, worsening or resolving specific operating conditions and their ability to explain variation in earnings persistence.

This is a difference in the economic construct, not merely a difference in NLP technique. Whether it is novel relative to the broader literature remains unverified.

## How I might cite it

- Changes in successive corporate reports predict future operating outcomes and returns, despite limited aggregate immediate price response at filing.
- Sign and content of changes matter; a longitudinal disclosure study should benchmark against similarity, sentiment and their changes.
- Explicitly comparative statements and observable proxies for reading multiple filings are relevant to the information-processing interpretation.
- Aggregate textual similarity does not itself identify whether a particular adverse operating condition recurs, worsens or resolves.

The final point motivates our proposed extension and is a limitation of the specific similarity construct, not a claim that the authors never examine changed content.

## Possible literature-review section

Primary: Longitudinal corporate disclosure and the information content of changes.

Secondary: Earnings persistence, narrative information processing, investor attention and the incremental value of proposition-level comparison.

## Important page numbers

Printed manuscript page = PDF page minus 2.

- Manuscript pp. 12–14 / PDF pp. 14–16: similarity measures and section extraction.
- Manuscript pp. 20–22 / PDF pp. 22–24: changes in reporting behavior, direction/subject of changes and section-level return predictions.
- Manuscript pp. 23–25 / PDF pp. 25–27: investor attention and explicit period comparisons.
- Manuscript pp. 25–26 / PDF pp. 27–28: future operating outcomes.
- Table VI (PDF p. 42): sentiment/length controls.
- Table IX (PDF p. 46): real effects.
- Table X (PDF p. 47): explicitly comparative statements.
- Appendix Tables A-7 to A-9 (PDF pp. 71–74): future events, short-run announcement effects and tone changes.
- Appendix Table A-11 (PDF pp. 76–77): life-cycle controls and unexpected similarity.

## Caveats / limitations

- The uploaded paper is a working-paper version; verify final tables, effect sizes and numbering.
- Similarity is primarily lexical; however, the paper explicitly studies changed words, sign, sections and comparisons. Do not overstate the contrast with our method.
- Predictive relationships are not causal effects of text on future operations. Disclosure changes reflect the economic circumstances of firms.
- Reading prior/current filings is an attention proxy, not a direct measure of investor cognition.
- The no-comparative versus comparative portfolio results do not alone establish a statistically significant between-group difference.
- Real-outcome results refer to future levels; they do not isolate earnings recovery conditional on the firm's earnings history.
- The U.S. annual and quarterly filing setting differs from late-filed Japanese annual statutory reports.
- Our proposed contribution remains contingent on a reliable measure, independently observable outcomes and targeted verification against the literature on earnings persistence and recurring management explanations.

