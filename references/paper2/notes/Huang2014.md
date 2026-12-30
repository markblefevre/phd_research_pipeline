# Huang, Teoh & Zhang (2014)

## Local filename

Huang_Teoh_Zhang_Tone_Management_2011.pdf

**Source version:** November 2011 working paper (47 PDF pages). Published article citation below. Empirical details and page numbers refer to this manuscript and should be reconciled with the final publication before external citation.

## Citation

```bibtex
@article{huang2014tone,
  title={Tone management},
  author={Huang, Xuan and Teoh, Siew Hong and Zhang, Yinglei},
  journal={The Accounting Review},
  volume={89},
  number={3},
  pages={1083--1113},
  year={2014},
  doi={10.2308/accr-50684}
}
```

## Research question

Do managers strategically choose disclosure tone that is unusually optimistic or pessimistic relative to observable quantitative fundamentals, and does the market adequately discount that tone?

The authors distinguish tone that reflects actual firm performance from abnormal tone that could either communicate private information about future performance or influence investor perceptions strategically. The direction of the association with future fundamentals helps distinguish these competing interpretations.

## Data

- U.S. annual earnings press releases from PR Newswire and Business Wire, 1997–2007.
- Accounting data from Compustat, market data from CRSP and analyst forecasts from I/B/E/S.
- Main tone model: 18,436 observations. Outcome-specific samples differ.
- Firms lacking required financial variables or with stock prices below $1 are excluded. Non-return financial variables are winsorized at the 1% level annually.

The disclosure medium is annual earnings press releases, not annual MD&A. This difference matters: the release occurs at the earnings announcement and allows different managerial discretion and information timing.

## Methods

### 1. Financial tone

The authors use the Loughran and McDonald (2011) positive and negative word lists, including a simple rule that treats positive words immediately preceded by negation as negative.

TONE = (positive word frequency − negative word frequency) / total non-numerical words.

Unlike measures dividing by positive plus negative words, the denominator is the entire non-numerical text.

### 2. Abnormal positive tone (ABTONE)

Annual cross-sectional regressions estimate expected tone as a function of quantitative characteristics:

TONE = f(earnings, stock returns, size, book-to-market, return volatility, earnings volatility, firm age, business segments, geographic segments) + residual.

ABTONE is the residual (actual minus predicted tone). The authors interpret it as a proxy for discretionary tone. It is orthogonal to the included variables in the fitted model, not necessarily to all economic fundamentals.

The expected-tone model explains a relatively small fraction of tone variation (Table 1 adjusted R-squared 3.29%). This is an important caution for interpreting the residual as a pure strategic construct.

### 3. Economic validation

Regress earnings and operating cash flows one, two and three years ahead on ABTONE, controlling for current earnings, abnormal accruals (modified Jones model), size, book-to-market, returns and volatility.

Test whether abnormal tone is associated with settings where prior literature suggests incentives to influence reported performance or investor perceptions: meeting/beating earnings benchmarks, future earnings restatements, seasoned equity offerings, M&A and stock option grants.

### 4. Market reactions

Estimate cumulative stock-return regressions around the earnings release and over subsequent horizons:

- Immediate: trading days [-1,+1].
- One quarter: [+2,+61].
- Two quarters: [+2,+121].

Tone, abnormal accruals and earnings surprise are transformed to annual decile ranks scaled from zero to one in the return tests. Firm and year two-way clustered inference is used in the principal tables; industry and year controls are considered in robustness tests.

## Main findings

### Future fundamentals (Table 3)

Unusually positive tone is negatively associated with future earnings and cash flows at all three horizons, even after controlling for current performance and abnormal accruals.

| Outcome | t+1 ABTONE slope | t+2 | t+3 |
|---|---:|---:|---:|
| Earnings/starting assets | -0.2924 | -0.5376 | -0.7738 |
| Operating cash flows/starting assets | -0.5183 | -0.7578 | -0.7555 |

Using the reported ABTONE standard deviation of 0.007, the earnings slopes correspond to declines of approximately 0.20, 0.38 and 0.54 percentage points of assets, respectively. All six table slopes are negative and statistically significant at conventional levels; the exact reported t-statistics vary by outcome/horizon.

### Strategic settings (Tables 4–7)

ABTONE is positively associated with just meeting or beating earnings thresholds, future restatements and certain upcoming corporate transactions. The option-grant regressions are negative, consistent with incentives to depress rather than inflate tone around grants.

The working-paper discussion contains a sign inconsistency in its description of the option-grant magnitude (printed p. 27; PDF p. 28). Table 7 and the abstract support the negative association; do not repeat the inconsistent numerical sentence without checking the final version.

### Market reactions (Table 8)

| Return window | Scaled ABTONE rank coefficient | t-statistic |
|---|---:|---:|
| [-1,+1] | +0.74 percentage points | 2.77 |
| [+2,+61] | -2.44 percentage points | -2.42 |
| [+2,+121] | -4.70 percentage points | -2.95 |

These are regression coefficients for a full zero-to-one difference in annual rank, not single-SD estimates or realized tradable strategy profits.

The pattern is consistent with investors responding favorably to abnormal optimism initially and subsequently revising valuations as adverse fundamentals become apparent. The authors interpret the collection of evidence as consistent with strategic tone management.

## Relevance to my paper

This paper supplies an important alternative explanation for narrative optimism. Optimistic disclosure may contain genuine forward-looking information, but it may also coexist with persistent operating difficulties.

Kato and Goto (2021) use a related residual-tone approach for Japanese annual-report narratives, finding a positive association with future profitability. Huang et al. find a negative association in U.S. earnings press releases. The result need not be a contradiction: disclosure medium, timing, tone specification, sample and underlying incentives differ.

For the reset, we should distinguish three things:

1. Current linguistic tone.
2. Abnormal tone relative to observable current fundamentals.
3. The actual reported evolution of a specific economic condition, assessed by comparing consecutive disclosures.

The third is our potential comparative advantage.

A proposed question is whether management continues to describe previously identified adverse operating conditions as temporary, improving or under control when those conditions are still reported as adversely affecting performance. Such discrepancies might predict weaker future earnings recovery or forecast errors beyond conventional tone measures.

Crucially, persistence of an optimistic statement does not by itself imply opportunism. A previously favorable statement may remain correct despite deteriorating firm-wide performance in a different area. We must match the relevant business subject, time horizon and reporting scope.

### Implications for empirical design

- Use raw tone and residual/adjusted tone as serious benchmark variables, rather than treating them as interchangeable with direct economic interpretation.
- Compare against observable forecast levels and realized historical operating performance, since optimistic language could accurately reflect expected recovery.
- Construct a current-document-only LLM benchmark, then test whether proposition-level longitudinal evidence adds information.
- If claiming strategic reporting, investigate appropriate ex ante incentives, disclosure context and alternative explanations. A predictive association alone cannot establish intent.
- Separate prediction of future accounting outcomes from immediate or delayed market response; initial filing-window returns need not reveal the value of the underlying signal.

## How I might cite it

- Managers' discretionary use of optimistic language may reflect strategic reporting incentives rather than favorable future fundamentals.
- Abnormal positive tone in U.S. earnings press releases predicts weaker future earnings and operating cash flows, incremental to abnormal accruals.
- The distinction between narrative tone and underlying economic conditions motivates examining whether specific reported operating developments improve or deteriorate between disclosures.

The third point motivates our proposed design; Huang et al. do not test our proposition-level longitudinal construct.

## Possible literature-review section

Primary: Information content versus strategic use of narrative disclosures.

Secondary: Management credibility, abnormal tone, earnings prediction, investor response and quantitative/textual information consistency.

## Important page numbers

Printed manuscript page = PDF page minus 1 in this uploaded version.

- Manuscript pp. 2–7 / PDF pp. 3–8: economic motivation and competing interpretations of abnormal tone.
- Manuscript pp. 11–16 / PDF pp. 12–17: sample, dictionary tone, abnormal accruals and expected-tone specification.
- Manuscript pp. 18–19 / PDF pp. 19–20: future-performance regression and magnitudes.
- Manuscript pp. 20–27 / PDF pp. 21–28: strategic reporting settings.
- Manuscript pp. 28–30 / PDF pp. 29–31: immediate and delayed stock returns.
- Table 1 (PDF p. 39): abnormal-tone benchmark.
- Table 3 (PDF p. 42): future earnings and operating cash flow.
- Table 8 (PDF p. 47): immediate and delayed return results.

## Caveats / limitations

- ABTONE is a regression residual, not direct evidence of managerial intent. Omitted fundamentals, uncertainty and measurement error can contribute to it.
- The expectation benchmark is fitted in annual cross sections. A prospective prediction design should avoid using information unavailable at the relevant filing date or estimating on a held-out period.
- The time conventions for returns and risks should be carefully verified before transferring the model to late-filed annual reports; the table definitions and narrative are not perfectly aligned in this draft.
- The press-release setting differs from Japanese statutory MD&A in timeliness and incentives.
- The paper does not track individual economic propositions or claim that unresolved reported issues necessarily predict future underperformance.
- Its results do not establish the originality of our new question; they establish an important benchmark and a competing economic mechanism.

