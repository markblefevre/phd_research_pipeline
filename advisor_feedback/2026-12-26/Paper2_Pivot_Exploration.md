# Paper 2 — Research Reassessment and Pivot Exploration

**Mark Lefevre — EDHEC Executive PhD in Finance**  
**Date:** 2026-12-26  
**Status:** Exploratory research note for internal use; not a revised paper, advisor response, or commitment to a new research direction.

## 1. Why we are reconsidering the research

Following the December 20 research note, Hamid's feedback was that the main message and economic contribution of Paper 2 were still difficult to understand. He encouraged a simpler, more concrete account of what the research has taught us and why it matters to a finance researcher. He also raised the possibility that the original research question may not justify further investment.

The immediate objective is therefore **not to rescue the existing paper at all costs**. It is to work out whether the research has revealed a better economic question and, if so, whether we can investigate it with manageable effort.

Our original research asked how investors respond to unchanged, revised and newly introduced passages in Japanese annual-report MD&A disclosures. The subsequent empirical work has exposed limitations in that question, especially in treating textual novelty as news to investors and in measuring sentiment levels rather than changes in management's assessment.

This note records what we have learned, possible alternative questions, and several small exploratory exercises that could help us decide which direction, if any, to pursue.

## 2. What we have learned

### 2.1. Annual reports are predominantly revisions of earlier disclosures

The existing dataset contains 33,046 consecutive annual-report pairs from Japanese domestic firms. The primary event-study sample contains 22,266 filings from 4,103 firms over ten fiscal years.

In the primary sample:

| Text component | Mean share of substantive characters | Median characters per filing | Median sentences per filing |
|---|---:|---:|---:|
| Unchanged | 19.68% | 837 | 13 |
| Revised | 68.61% | 3,256 | 44 |
| New | 11.70% | 289 | 4 |

The shares exclude non-substantive and uncertain material and are means of filing-level shares; rounding accounts for the small difference from 100%.

The dominant form of substantive disclosure is a revision to existing material. Newly introduced passages are comparatively small. Approximately 60% of new components contain five sentences or fewer.

This does not establish that revisions are more economically important. However, it suggests that a study concentrating primarily on the sentiment of new passages may overlook changes in the much larger body of revised disclosures.

### 2.2. Textual novelty and economic change are not the same thing

Comparison with an independently constructed binary novel/persistent classification produced the following results in the primary sample:

| Original classification | Binary novel | Binary persistent |
|---|---:|---:|
| New candidate | 99.13% | 0.87% |
| Revised | 54.85% | 45.15% |
| Unchanged | 0.52% | 99.48% |

Of the sentences classified as novel by the binary method, 67.32% were revisions and 21.79% were new candidates under the more detailed taxonomy.

In a small audit, 39 of 40 strictly numerical-only revisions were classified as persistent by the binary method. The audit establishes a measurement distinction; it does not establish the economic materiality of those numerical changes.

Consider two hypothetical statements:

- Prior report: Management expects operating profit to increase by 20%.
- Current report: Management expects operating profit to decrease by 20%.

The two sentences are very similar linguistically, yet their economic messages differ substantially.

Conversely, a new paragraph about a previously announced acquisition is new relative to last year's report but is not necessarily new information to investors.

The existing taxonomy is useful for describing changes in disclosures. It is not, by itself, a measure of changes in economic prospects, first-time disclosure, or information surprises.

### 2.3. The annual report is often published well after the annual earnings announcement

The earnings-announcement matching work found:

- 22,255 of 22,266 primary-sample filings matched (99.95%).
- 22,242 matched announcements strictly preceded the annual-report filing.
- The median separation was 45 calendar days, or 31 trading sessions.

Consequently, information about realized annual earnings has normally been publicly available for several weeks before the annual report is filed.

This does not mean that the annual report is redundant. It does mean that the filing date cannot automatically be interpreted as the date on which investors first learn the information described in the report. Establishing prior disclosure of individual propositions would require comparing the annual report with the relevant earlier documents.

### 2.4. The original stock-return finding is suggestive, not strong enough to carry the paper

The December 20 research note reports a positive association between new-text sentiment and three-day abnormal returns of roughly 7–8 basis points per standard deviation of sentiment across baseline fixed-effects specifications.

There are important limitations:

- The coefficients for new, revised and unchanged sentiment cannot be statistically distinguished from one another by the reported equality tests.
- The association is near zero on the assigned filing day and weaker in the post-filing two-day window.
- Excluding observed overlapping financial announcements does not explain the timing pattern.
- The estimates are sensitive to extreme-return treatment and do not survive the reported multiple-testing corrections.
- The original whole-document sentiment-by-novelty interaction does not retain significance on the harmonized primary sample.

A defensible conclusion is that we observed a positive but fragile association. We have not established that investors respond more strongly to new text, or that the filing causes the observed price movements. Failure to reject coefficient equality also does not prove the coefficients are identical.

The return regressions need not be the primary outcome in a different research project.

### 2.5. We have measured the level of sentiment, not changes in expectations

The current component sentiment scores describe the current passages. They do not tell us whether management's assessment of a particular economic issue has improved, deteriorated, or stayed the same.

| Current statement | Broad sentiment | What the statement communicates |
|---|---|---|
| Sales declined significantly last year. | Negative | Past performance |
| We expect demand to recover next year. | Positive | Future outlook |
| We expect losses to narrow. | Negative or mixed | An expected improvement |
| We expect profit growth to slow. | Positive or mixed | An expected deterioration |

This distinction may be especially important for revised text. A company can move from a very unfavorable assessment to a moderately unfavorable one while maintaining negative sentiment. The economic direction of change is positive, even if the sentiment level is negative.

The existing human-validation work offers preliminary evidence that longitudinal classifications are feasible, but the exercise was small and stratified. It does not establish full-corpus accuracy, and it did not independently validate the direction of changes in expectations.

**The central possibility emerging from our work is that we might learn more by measuring changes in management's communicated economic outlook than by measuring textual novelty or sentiment alone.**

## 3. Candidate pivot A — Management outlook and forecast credibility

### Research question

**Can changes in what managers say about their business help us assess whether their numerical earnings forecasts are credible?**

One specific hypothesis is that deterioration in the communicated business outlook, despite relatively optimistic numerical guidance, is associated with subsequent downward forecast revisions or earnings shortfalls.

Hypothetical example:

| | Previous annual report | Current annual report |
|---|---|---|
| Assessment of demand | Demand remains strong. | Demand is weakening in key markets. |
| Earnings guidance | 10% expected growth | 10% expected growth |

The two numerical forecasts here are growth forecasts for their respective coming periods, not necessarily estimates of the same year's earnings. The example illustrates the potential contrast between narrative and numerical signals. We would test whether such a contrast predicts subsequent disappointment.

### Why it matters

Investors value firms based on expectations of future cash flows. Assessing the credibility of management's earnings guidance is an economically meaningful problem.

Japan is an attractive setting because listed companies commonly publish forecasts for the following fiscal year alongside annual results (kessan tanshin). We already have an unusually high earnings-announcement matching rate. J-Quants documents actual and forecast financial fields, although the availability, completeness and date coverage of our downloaded archive must be verified.

### How we could investigate it

At the annual-report publication date, identify:

1. The company's latest publicly disclosed numerical forecast for an explicitly identified fiscal period.
2. Comparable forward-looking narrative statements and the direction of change in management's assessment.
3. The actual earnings for that forecast period, subsequently reported.

One possible primary outcome is the signed forecast error:

```text
Forecast error = (actual operating profit - forecast operating profit)
                 / assets known at the annual-report filing date
```

A negative error indicates that actual operating profit fell below the forecast. The exact metric, accounting definitions, denominator, industries and treatment of missing values should be chosen before a confirmatory analysis. Other outcomes, such as subsequent downward guidance revisions, could prove useful but should not become an unlimited search for significant results.

A baseline model would use numerical guidance, past financial performance, historical forecast errors and firm characteristics known by the filing date. We would ask whether adding narrative changes improves our understanding of forecast errors or, preferably, predictions on held-out observations. Whole-document sentiment and ordinary sentiment changes would be appropriate text benchmarks.

This is primarily a predictive information-content question. A result would not establish that managers intentionally misled investors, that the narrative contains previously undisclosed information, or that investors failed to process it.

### Why this is a candidate, not yet a thesis contribution

Related research already exists on management forecast credibility in Japan, MD&A tone changes, forward-looking disclosures and forecast accuracy. The distinguishing possibility is to measure changes in management's assessment of comparable business issues and their relationship to the numerical outlook, rather than treating the overall tone or proportion of qualitative text as the signal.

We must check the literature carefully before claiming this distinction is original.

## 4. How to measure changes in management's outlook

This measurement question is worth exploring even before choosing a final pivot.

### 4.1. Identify statements containing an economic expectation

Distinguish forward-looking assessments from:

- Historical descriptions and routine numerical updates.
- General strategic objectives or aspirations.
- Statements of planned actions without a forecast of their results.
- Generic risk warnings and boilerplate.

This matters because a stated strategy is not necessarily an expectation about performance.

Examples of forward-looking subjects include demand, order volumes, sales, operating margins, input costs, pricing, business risks and capital expenditure. The first pilot should focus on a small number of subjects that can be interpreted reliably, rather than inventing a broad taxonomy prematurely.

### 4.2. Match the economic proposition, not merely the words

Use the existing retrieval and classification data to find candidate prior passages. Check whether the passages refer to the same:

- Business activity, product, geography or segment.
- Economic variable or underlying proposition.
- Comparison basis and relevant forecast horizon.

A comparable subject is necessary, but not always sufficient, for a valid assessment of change. Changes in segment boundaries, accounting definitions, mergers or fiscal-year endpoints may render statements incomparable.

### 4.3. Evaluate the direction of change directly

For each valid pair, classify the change in the communicated economic outlook:

- Improved.
- Deteriorated.
- Unchanged.
- Mixed.
- Indeterminate or not comparable.

Separate the expected level or direction of performance from the change in confidence or uncertainty. A higher expected input cost, for example, normally represents a deterioration in the economic outlook even though the numerical direction is upward. A more uncertain forecast is not necessarily a lower expected outcome.

Retain the Japanese source passages, dates, topic, target period, evidence for the classification, and confidence or comparability flag. Do not force a revised sentiment score where the evidence does not support one. A newly introduced proposition has no directly comparable prior expectation; it is not automatically an improvement or deterioration.

### 4.4. Distinguish a rolling outlook from a revision to the same forecast

The outlook expressed in a 2025 annual report may refer to fiscal year 2026, while a 2026 report may refer to fiscal year 2027. The difference describes a change in communicated outlook over successive reporting periods.

It does not necessarily describe a revision to the expected result of the same fiscal year.

A true revision to expectations for the same future period could be studied by comparing the annual results announcement, subsequent financial disclosures and annual report where the target fiscal-period dates match.

This distinction must be made explicit in any analysis.

### 4.5. Keep the interpretation modest

We observe management's communicated assessment, not its private beliefs. The text may reflect genuine expectations, strategic disclosure choices, or standardized wording. The measurement can identify what was communicated; independent evidence is needed to assess credibility and informativeness.

## 5. Candidate pivot B — Disclosure behavior following economic deterioration

### Research question

**Do managers update their annual-report narratives differently after bad economic outcomes than after good outcomes?**

Possibilities include examining whether firms suffering large declines in profitability or missing prior management forecasts:

- Explicitly acknowledge deterioration in existing business discussions.
- Retain prior positive statements.
- Replace explanations or introduce new subjects.
- Remove previously disclosed positive or negative statements.

The economic issue is whether management's narrative adequately reflects changing firm conditions and whether the response is asymmetric between good and bad performance.

This is closely related to Brown and Tucker (2011), who show that larger economic changes are associated with greater year-over-year MD&A modifications. An extension would need to demonstrate how the direction or nature of specific changes yields insight beyond overall modification intensity.

The existing taxonomy only classifies the current report relative to the prior report. Studying deletions would require matching in the reverse direction as well. A small reverse-matching pilot could establish feasibility before we invest in full-corpus processing.

A simple initial exercise would compare change types and assess representative passages after objectively measured positive and negative earnings developments. We should not infer opacity or deliberate concealment merely because wording remains unchanged; there may be legitimate reasons.

## 6. Candidate pivot C — Incremental disclosure beyond the earnings announcement

### Research question

**What economic information does the annual report add to information already disclosed in the earlier annual earnings announcement?**

Instead of treating novelty relative to last year's annual report as news, compare the current MD&A against earlier publicly available disclosures for the same firm and fiscal period.

Potential categories:

- Information already disclosed in the earnings announcement.
- Additional explanation of known financial results.
- An update to a previously disclosed outlook or assumption.
- A proposition not located in the earlier document(s).

This direction directly addresses the 45-day median announcement-to-filing lag. We could study whether the later document primarily provides explanations, updates, or previously unobserved propositions.

However, a statement not located in an earlier earnings release is not necessarily new to investors. It may have appeared in another timely disclosure, investor presentation or public information source. The strength of any claim depends on document coverage and accurate publication dates.

This is potentially interesting but likely more data-intensive because matching earnings-release dates does not establish that we have the full contemporaneous announcement texts. Check accessibility and text extraction on a small sample before committing.

## 7. Proposed exploratory work — small tests before deciding on a pivot

The work below consists of proposed feasibility tests, not results. The purpose is to decide where to spend research time, not to find a statistically significant replacement for the original result.

| Exercise | Scope | What it would tell us |
|---|---|---|
| E1 — Existing data inventory | Inspect J-Quants archive, date fields, numerical forecasts, actuals, revision records and fiscal-period identifiers. | Whether a credible forecast-error or guidance-revision panel can be constructed without a major new data acquisition. |
| E2 — Commentary on expectations | Read 50–100 existing matched passages, with a representative random component and a separately identified set likely to contain forward-looking text. | Whether substantive, comparable shifts in communicated outlook are common and can be identified consistently. |
| E3 — Quick forecast feasibility | Construct forecast and realized-outcome matches on a limited set of firms/years; summarize coverage, missingness and forecast-error distributions. | Whether Pivot A has a usable objective outcome with correct point-in-time alignment. |
| E4 — Disclosure response and deletions | Inspect matched passages surrounding a small set of good and bad financial outcomes, plus reverse-match a small selection of prior reports. | Whether Pivot B offers recurring, economically interpretable patterns and whether deletions can be measured. |
| E5 — Earlier disclosure comparison | Obtain and inspect a small set of actual earnings-release texts, compare them with subsequent annual MD&A. | Whether Pivot C is feasible given document access and whether the distinctions are meaningful. |

### 7.1. Sample and measurement discipline

- Begin with a small pilot. Do not run another full-corpus classification or sentiment stage.
- Keep the existing Stage 9 frozen dataset, source files, and previous analyses unchanged. Place exploratory work in a separate directory or stage.
- Record selection rules, random seeds, text IDs and sample dates. Keep a targeted forward-looking sample separate from a random sample: it can establish feasibility, but not population prevalence.
- When annotating passages for the expectation measure, avoid showing subsequent forecast errors or returns to reviewers or models.
- Read and retain actual Japanese examples, including ambiguous or failed matches. Develop the measurement rules from the text itself rather than starting from the desired regression coefficient.
- Use an independent second reader on a subset if feasible. Report class-specific disagreements, comparability rates and the frequency of indeterminate labels. Distinguish exploratory rubric development from validation on fresh examples.
- If using an LLM, require evidence from the supplied passages only. Do not allow knowledge of later outcomes or inference from company reputation. Consider masking company names and later dates where this does not destroy necessary context.
- Verify that forecast information was available at the filing date and that realized earnings occurred later. Do not use subsequently revised forecasts, restated financial figures or controls unavailable at that time as if they were known to investors.
- Document every exploratory outcome, including negative ones. If a direction appears promising, define the main hypothesis and evaluation approach before testing it on a fresh or held-out sample.

### 7.2. Decision criteria

A research direction should proceed only if it has:

1. **A clear economic question:** explainable to a finance researcher in one or two sentences.
2. **A plausible contribution:** clearly distinguishable from the closest existing research, not merely the use of Japanese text or a more elaborate model.
3. **A credible measurement:** grounded in actual passages and sufficiently reliable for the intended interpretation.
4. **An observable outcome or defensible empirical design:** identify the relevant financial event, forecast, realization or disclosure comparison accurately.
5. **Evidence worth pursuing:** economically interpretable patterns or incremental value relative to simple benchmarks, not merely one nominally significant result.
6. **Proportionate cost:** achievable in the remaining PhD time without committing to a large pipeline build before the case is persuasive.

The first pilot need not produce statistical significance. Its role is to establish whether the question, data and measurement are worth developing. Any go/no-go thresholds for a larger study should be set and recorded before examining the confirmatory results.

## 8. Current working priorities

| Direction | Preliminary view | Main unknown |
|---|---|---|
| A — Forecast credibility | First candidate to explore; clear economic outcome and potential use of existing data. | Can comparable changes in outlook be measured, and do they offer value beyond numerical guidance and established text measures? |
| B — Disclosure response to bad news | Worth a small parallel feasibility exercise. | Can we identify economically meaningful asymmetries beyond established disclosure-modification findings? |
| C — Incremental disclosure after earnings | Intellectually interesting; likely a larger data requirement. | Can the earlier public disclosure material be obtained with adequate completeness and timing? |
| No pivot / new research topic | A legitimate outcome. | Whether any candidate offers a sufficiently convincing research contribution for the time required. |

This ordering is provisional. It should change if the pilot or literature review indicates that another direction has a stronger contribution. The ability to reuse our existing infrastructure is a practical advantage, not a reason by itself to select a research question.

**Immediate next step:** inspect the existing forecast/actual data and read a small sample of matched Japanese passages. Conduct these two low-cost exercises before any decision to rebuild the pipeline, score the full corpus, or pursue a different paper. Also check a few real earlier earnings releases if accessible.

## 9. Literature to examine before committing

This is a preliminary reading list, not a comprehensive literature review or a claim of novelty.

- Brown, S. V., and J. W. Tucker (2011). “Large-Sample Evidence on Firms' Year-Over-Year MD&A Modifications.” *Journal of Accounting Research*, 49(2), 309–346. [Paper](https://bear.warrington.ufl.edu/tucker/2011_Brown_and_Tucker_MDA.pdf). Relevant to modification intensity and firm economic changes.
- Feldman, R., S. Govindaraj, J. Livnat, and B. Segal (2010). “Management's Tone Change, Post Earnings Announcement Drift and Accruals.” *Review of Accounting Studies*, 15, 915–953. [Article information](https://www.insead.edu/faculty-research/publications/journal-articles/managements-tone-change-post-earnings-announcement). Already studies MD&A tone changes and information beyond earnings surprises.
- Li, F. (2010). “The Information Content of Forward-Looking Statements in Corporate Filings—A Naïve Bayesian Machine Learning Approach.” *Journal of Accounting Research*. [DOI](https://doi.org/10.1111/j.1475-679X.2010.00382.x). Already studies forward-looking text and future earnings.
- Cohen, L., C. Malloy, and Q. Nguyen (2020). “Lazy Prices.” *Journal of Finance*, 75(3), 1371–1415. [Published paper repository](https://dash.harvard.edu/entities/publication/576a041c-19c4-47d8-b28d-2a5ef079f54f). Relevant to disclosure changes and subsequent financial outcomes and returns.
- Kato, K., D. J. Skinner, and M. Kunimura (2009). “Management Forecasts in Japan: An Empirical Study of Forecasts that are Effectively Mandated.” *The Accounting Review*. [Paper information](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=928871). Important foundation for the Japanese forecasting environment, forecast optimism and credibility.
- Kuroki, Y., K. Nakagawa, and K. Yakabi (2024). “Relationship Between Qualitative Expressions in MD&A and Managements' Forecast Accuracy.” Conference research. [Research record](https://kyushu-u.elsevierpure.com/en/publications/relationship-between-qualitative-expressions-in-mdampa-and-manage/). A particularly relevant overlapping idea; examine its measures and subsequent related publications before selecting Pivot A.
- Bank of Japan, Institute for Monetary and Economic Studies (2020). Discussion Paper 2020-J-16, concerning textual forward-looking disclosures and future firm performance using Japanese annual securities reports. [Japanese abstract](https://www.imes.boj.or.jp/research/abstracts/japanese/20-J-16.html). Another relevant precedent for studying Japanese narrative disclosures and future fundamentals.
- Japan Exchange Group. [Disclosure of earnings forecasts](https://www.jpx.co.jp/english/equities/improvements/forecast/index.html). Institutional background.
- J-Quants. [Financial Data — summary API documentation](https://jpx-jquants.com/en/spec/fin-summary); [J-Quants Pro financial-data field documentation](https://jpx.gitbook.io/j-quants-pro/api-reference/statements). Check actual archive schema and coverage rather than assuming that all forecast fields exist in the current dataset.

Internal empirical source: *Paper2_Advisor_Research_Note_2026-12-20_Reframed.pdf*, especially Sections 2–6, together with our advisor-feedback and exploratory discussions. The figures above reproduce the reported primary-sample results; no new regressions or validation have been run for this note.

## 10. Intended outcome of this exploration

By the time we discuss Paper 2 with Hamid in early January, we should be able to explain what we learned from the original work, which alternative questions appear worth investigating, and why. We should be prepared to drop a candidate if the literature, actual passages or available data do not support it.

The aim is not to turn this note into another polished academic argument. It is to develop our own judgment about whether there is an interesting and economically meaningful research project here.
