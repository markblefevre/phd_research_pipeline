# Fama & French (2000)

## Local filename

Fama_French_Forecasting_Profitability_1999.pdf

**Source version:** CRSP Working Paper No. 456, revised February 1999, forthcoming in the Journal of Business (18 PDF pages). The published article citation appears below. Numerical results and page references in these notes refer to the uploaded working paper. It is explicitly marked as a draft not for quotation; use the final publication for external citations and exact estimates.

## Citation

```bibtex
@article{fama2000forecasting,
  title={Forecasting profitability and earnings},
  author={Fama, Eugene F. and French, Kenneth R.},
  journal={The Journal of Business},
  volume={73},
  number={2},
  pages={161--175},
  year={2000},
  doi={10.1086/209638}
}
```

Working paper: https://ssrn.com/abstract=40660

## Research question

Does firm profitability revert toward an economically meaningful expected level? Is the speed of that adjustment uniform, or does it depend on the sign and magnitude of the deviation? How much predictability in future earnings changes is explained by mean reversion in profitability?

**Importance for Paper 2:** This is a core economic foundation rather than a textual-analysis reference. A study of earnings recovery must explain why a firm's deterioration might reverse and what information distinguishes faster recovery from continuing weakness.

## Economic mechanism

Competition tends to erode unusually high economic returns as competitors imitate innovations, enter profitable markets or otherwise compete away rents. Firms with below-normal returns face incentives to redeploy assets, restructure, improve operations or exit.

The expected profitability level need not be identical across firms: risk, accounting measurement and persistent economic rents can generate differences. The authors also recognize that accounting conservatism could contribute to asymmetric mean reversion; the regressions do not isolate the causal effects of competition or managerial action.

The theory predicts mean reversion, but not a uniform return to a previous year's earnings level or recovery for every individual firm.

## Data

- NYSE, AMEX and NASDAQ firms available in Compustat.
- Annual cross-sectional regressions for 1964–1995 (32 years); about 2,304 firms per year.
- Financial and utility firms excluded because of the regulatory setting over much of the sample.
- Total book assets greater than USD 10 million and book common equity greater than USD 5 million, limiting influential observations caused by small denominators.
- Profitability is earnings before interest and extraordinary items, after taxes, divided by end-of-year total book assets. The paper's Table 1 provides precise Compustat construction.
- Annual earnings changes are scaled by assets at the end of the preceding year. Profitability changes use each year's own asset denominator.

## Methods

### 1. Estimating expected profitability (Equation 2)

For each year t, regress current profitability P(t) = Y(t)/A(t) on:

- Market value of the firm / book assets.
- A non-dividend-payer indicator.
- Dividends / book common equity.

The contemporaneous annual fitted value, E(P(t)), is a proxy for expected profitability. The deviation from expected profitability is DFE(t) = P(t) − E(P(t)).

This is a fitted cross-sectional benchmark, not a literal estimate of the firm's historical average or an observed equilibrium. It uses market valuation and dividends, which may reflect information about future profitability.

### 2. Linear partial adjustment (Equations 1 and 3)

Define CP(t) = P(t) − P(t−1).

CP(t+1) = a + b × DFE(t) + c × CP(t) + error.

A negative b is evidence of mean reversion: below-expected profitability predicts a subsequent increase, and above-expected profitability predicts a decrease, conditional on the remaining variables.

Table 1 first estimates separate coefficients on observed and expected profitability rather than imposing equality in absolute magnitude. Equation 3 instead assumes a common overall equilibrium level, omitting the firm-specific expected-profitability proxy.

### 3. Nonlinear partial adjustment (Equation 4)

Extend the model with sign-specific linear and squared terms for both DFE(t) and CP(t).

For a variable x, define x_negative = min(x, 0), x_negative_squared = x² when x is negative (0 otherwise), and x_positive_squared = x² when x is positive (0 otherwise).

The expanded regression includes DFE, its negative component and its sign-specific squares, together with CP and equivalent transformations. This allows profitability to adjust at different speeds when it is below versus above the expected level and when deviations are small versus large.

### 4. Earnings changes (Equation 5)

Replace the dependent variable with CE(t+1) = [Y(t+1) − Y(t)]/A(t). Include nonlinear terms for the prior earnings change and the deviation of profitability from its expected value.

This tests whether return toward normal profitability accounts for the reversal of earnings changes. The authors distinguish growth in earnings from growth in profitability; a growing firm may experience positive earnings growth without an increase in profitability.

### 5. Econometric strategy

Year-by-year cross-sectional regressions and Fama–MacBeth inference: estimate the annual slopes, then use their time-series means and standard errors. This retains cross-sectional power while allowing for contemporaneous residual correlation across firms. The authors report that Fama–MacBeth standard errors are typically two to five times naive pooled OLS standard errors.

They observe serial dependence in some annual slopes and use a conservative heuristic reliability threshold of about |t| = 2.8 instead of 2.0, rather than formally adjusting each standard error for autocorrelation. This is a working-paper choice, not a recommendation to copy that threshold into our study.

## Main findings

### 1. Profitability mean reversion (Table 1, Panel B)

| Variable | Mean coefficient | t-statistic |
|---|---:|---:|
| Current profitability | −0.40 | −18.00 |
| Estimated expected profitability | +0.37 | 13.55 |
| Lagged change in profitability | −0.09 | −4.72 |

The near-opposite coefficients on current and expected profitability support the partial-adjustment model. The working paper describes approximately 40% annual mean reversion. Under the simpler common-equilibrium specification the estimated rate is approximately 31%.

Without controlling for the deviation from expected profitability, the coefficient on the previous profitability change is −0.30 (t = −10.84), versus −0.09 with the deviation components included. Much of the apparent reversal of profitability changes is attributable to adjustment toward normal profitability.

Do not treat 40% as a known recovery rate for Japanese companies. It is an estimated average from the U.S. working-paper sample, and the nonlinear results explicitly reject a uniform economic description. The published abstract reports about 38%, so distinguish the versions.

### 2. Nonlinear adjustment (Table 1, Panel B, full specification)

| Deviation term | Coefficient | t-statistic |
|---|---:|---:|
| Negative deviation | −0.12 | −2.71 |
| Squared negative deviation | +1.02 | 4.52 |
| Squared positive deviation | −1.89 | −5.80 |

Mean reversion is stronger for more extreme deviations in either direction. The sign-specific linear coefficient suggests faster adjustment for below-normal profitability, although its t-statistic is just below the draft's conservative 2.8 criterion.

After incorporating nonlinear mean reversion, most lagged-profitability-change coefficients are weak; the squared negative change retains a t-statistic of 3.45.

### 3. Earnings changes also reverse (Table 2)

Using only the previous scaled earnings change yields a slope of −0.14 (t = −4.33). Allowing for sign and magnitude reveals much stronger reversals of negative and extreme changes.

In the specification without profitability mean-reversion terms but with nonlinear earnings-change terms, the negative earnings-change interaction has a coefficient of −0.42 (t = −7.64). In the full specification it remains −0.25 (t = −5.94). Thus profitability mean reversion does not explain all the predictability in earnings changes.

The authors note that unconditional expected earnings growth varies across firms; their profitability-change specification is economically cleaner than their earnings-change specification.

## Relevance to my paper

**Priority: Core economic reference.**

This paper provides a strong benchmark against which to evaluate our proposed question:

> Can the evolution of management's explanations of poor financial performance help distinguish temporary earnings deterioration from persistent economic weakness?

The key is not to demonstrate that poor earnings are followed by improved earnings on average. Mean reversion and asymmetric reversal are already established. Our prospective contribution is whether disclosed economic conditions help distinguish the variation in recovery AFTER accounting for these established patterns.

### Operational implications

- Distinguish a negative change in earnings, a current accounting loss, and profitability below expected levels. They are not interchangeable: a profitable company may experience a severe deterioration, and a loss-making company may already be recovering.
- Consider future operating profitability conditional on both the level of current profitability and its past change. Normalize appropriately for firm size and growth.
- Develop a strong nonlinear financial-history benchmark, including the size and sign of the initial deviation and the prior decline. An industry-year or historical benchmark may be useful if justified, but must be constructed without future information.
- Compare current-only linguistic/semantic controls and conventional textual novelty before adding longitudinal condition measures.
- A theoretically motivated test could interact a below-normal-profitability deviation with an indicator of a recurring or explicitly resolving adverse condition. In a partial-adjustment equation, the interaction changes the speed of adjustment. Sign expectations depend on coding and need independent economic justification.
- An alternative is a recovery-outcome specification among deteriorating firms, adjusting for severity, previous trends, current levels, industry shocks and known management guidance.
- An association with faster or slower recovery is predictive evidence, not proof that the narrative causes financial outcomes.
- Attrition, exit, delisting, changes in fiscal periods and absent future outcomes must be examined; a disappearing firm must not automatically be treated as either a recovery or a persistent loss.
- With only about ten fiscal years in our Japanese panel, the draft's 32-year Fama–MacBeth inference approach is not automatically suitable. A later design should address firm dependence and common industry/year shocks, rather than directly copy the working paper.

## How I might cite it

- Under competitive conditions, profitability tends to revert toward an expected level, and the adjustment is nonlinear.
- Earnings declines and large earnings changes exhibit greater reversal tendencies than smaller or positive changes, and profitability mean reversion accounts for part of those tendencies.
- A credible empirical test of differential earnings recovery requires controls for historical profitability, the initial deterioration, and asymmetric mean reversion.

## Possible literature-review section

Primary: Economic foundations of profitability persistence, mean reversion and earnings recovery.

Related: Freeman, Ohlson and Penman (1982); Brooks and Buckmaster (1976); Elgers and Lo (1994); Basu (1997); Hayn (1995).

## Important page numbers

- pp. 1–3 (PDF pp. 3–5): Competition, economic motivations, research question and cross-sectional strategy.
- pp. 3–7 (PDF pp. 5–9): Linear adjustment and construction of expected profitability.
- pp. 7–9 (PDF pp. 9–11): Nonlinear adjustment and discussion of alternative accounting explanations.
- pp. 9–12 (PDF pp. 11–14): Earnings-change predictability versus profitability mean reversion.
- Table 1 (PDF p. 17): Profitability regressions; Table 2 (PDF p. 18): Earnings changes.

## Caveats / limitations

The paper has no textual disclosures, proposition tracking or explicit classification of operating problems. It provides the benchmark, not evidence for our proposed textual mechanism. The sample period and market differ from modern Japan. The two-step expected-profitability proxy is contemporaneous and imperfect. Historical annual accounting data cannot automatically establish real-time forecasting availability. The results are associations consistent with economic competition and possible accounting effects, not a causal decomposition of the sources of recovery.

## Assessment for the research reset

This is essential reading for the economic narrative of Paper 2. Our question should concern heterogeneity in recovery, above and beyond known mean-reversion patterns. Originality and data feasibility remain to be established before new experimentation.
