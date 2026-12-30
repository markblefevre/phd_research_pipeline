# Paper 2 — Research Reset

**Date:** 29 December 2026  
**Author:** Mark Lefevre — EDHEC Executive PhD in Finance  
**Purpose:** Internal working note for planning the research following Hamid Boustanifar's December 22 feedback. Not a manuscript section or a response for circulation.

## 1. Why we are resetting

Hamid's November 18 and December 22 feedback communicates the same central concern: Paper 2 needs a clear, economically meaningful contribution supported by a coherent set of empirical findings.

We responded to the November comments with extensive empirical work, including fixed-effects comparisons, earnings-announcement matching, timing and extreme-return diagnostics, human validation, component-size analyses and alternative novelty measures. This work clarified the evidence but did not establish a sufficiently compelling central economic finding.

The December research note concluded that there was a specification-sensitive three-day association between new-text sentiment and abnormal returns, rather than evidence of differential pricing or of information first reaching investors at filing. Although appropriately cautious, this conclusion does not explain what a finance researcher learns about markets or corporate disclosure. Repeated methodological qualifications cannot substitute for an economic contribution.

We also began exploring forecast credibility and additional annual-report sections. These explorations had potential, but attention drifted toward extraction, historical reporting structures and further significance checks rather than the economic question.

**Reset decision:** Pause the manuscript rewrite and further large-scale empirical work. Reassess the research question before committing to a direction. Do not abandon the project prematurely, but do not pursue the original question merely because substantial time has already been invested.

## 2. Research assets to preserve

The work already completed provides valuable infrastructure that may support a different research question.

| Research asset | Current status |
|---|---|
| Consecutive annual-report pairs | 33,046 longitudinal filing pairs |
| Primary return-regression sample | 22,266 filings; 4,103 firms; ten fiscal years |
| Frozen Stage 9 dataset | Preserve unchanged |
| Text analysis | Sentence-level longitudinal classification; component-level sentiment; whole-document novelty; independent binary classification |
| Human validation | Three readers completed 60 classifications each; update the preliminary validation reported to Hamid |
| Financial data | Stock returns, accounting variables, earnings announcements and management forecast data |
| Forecast matching | 23,957 matched initial operating-profit forecasts and actual outcomes in the exploratory dataset |
| Additional narrative text | Pilot investigation of 経営方針、経営環境及び対処すべき課題等 (management policies, business environment and issues to be addressed) |

Retain the frozen production datasets, the completed diagnostics, scripts and the NAS/local artifact inventory. Exploratory work should remain separate from production. Do not delete or overwrite artifacts during the reset.

## 3. What the original evidence establishes — and does not establish

### Disclosure composition

Mean substantive-character shares per filing:

- Unchanged: **19.68%**
- Revised: **68.61%**
- Newly introduced: **11.70%**

Of sentences classified as novel by the independently constructed binary classifier, 67.32% are revisions under the more detailed taxonomy. These results establish useful distinctions in how disclosure changes are measured, but do not by themselves demonstrate economic materiality or different market reactions.

### Return evidence

The December 20 research note reported positive new-text sentiment coefficients under both industry/year and firm/year fixed effects (approximately 7.1 and 8.1 basis points per standard deviation, respectively, for three-day abnormal returns). Direct coefficient-comparison tests failed to establish differences between categories.

- The association weakens in narrower event windows and after treatment of extreme returns.
- The filing-day association is close to zero.
- Excluding observed overlapping financial announcements does not eliminate the three-day association.
- The reported Holm-adjusted tests do not support the baseline new-text association at the conventional 5% threshold.
- The harmonized whole-document benchmark does not independently corroborate the principal association; binary results also do not establish the proposed differential relationship.
- The subsequent restriction to post-reporting-transition observations did not solve the empirical weakness.

These are results to preserve and report honestly, not problems to solve by searching for specifications with more significant coefficients.

**Verification note:** Later exploratory discussion included a different firm/year new-text coefficient from that in the research note sent to Hamid. Reconcile the model, sample, scaling and source output before quoting updated estimates. The figures above refer specifically to the submitted December research note.

## 4. Fundamental limitations of the original question

1. **Textual novelty is not investor news.** Annual securities reports were filed a median of 45 calendar days after the matched earnings announcement. A statement newly appearing in the MD&A may already be known to investors.
2. **Sentiment levels are not changes in expectations.** A forecast of a 5% decline is an improvement over a preceding forecast of a 20% decline, even if both statements have negative sentiment. The existing revised-text sentiment measure does not capture that improvement directly.
3. **Three categories are not an economic contribution by themselves.** Without convincing evidence about the economic implications of distinguishing revisions from introductions, the additional category may represent a methodological rather than a substantive contribution.

Nakatsuka and Suimon (2026) must be addressed directly if the original question is retained. The supplied final related-work section omits an explicit discussion of their study, although the advisor flagged it as particularly close to our work.

## 5. Candidate research directions

These are proposed directions for discussion, not approved research agendas or established findings.

### A. Retain the original textual novelty / filing-return question

**Question:** Do investors respond differently to sentiment in unchanged, revised and newly introduced passages of annual reports?

**Assessment:** Low priority without a fundamentally stronger economic argument or evidence. Much of the obvious robustness work is already complete. Do not allocate additional substantial resources solely to rescuing the original result.

### B. Changes in managerial assessments

**Question:** Do changes in management's expressed expectations provide economically meaningful information beyond the current tone of disclosure?

**Rationale:** The longitudinal corpus and sentence correspondence could distinguish a change in economic assessment from the overall tone of the current report. An economically motivated outcome could be future operating performance or another appropriately timed benchmark.

**Feasibility challenge:** Prior/current statements must be meaningfully comparable. The previous pilots identified correspondence, reporting-basis and contextual difficulties. Establish a reliable measurement procedure on a small sample before considering full-corpus scoring.

### C. Management disclosure and forecast credibility

**Candidate question:** Do management's explanations of past performance help predict the reliability of its future earnings forecasts?

**Illustration:** Two firms forecast ¥10 billion of operating profit and realize ¥8 billion. One provides a concrete explanation of the miss and corrective measures; the other repeats optimistic language without addressing the miss. Does the difference in narrative disclosures predict the accuracy of subsequent forecasts?

**Rationale:** This question starts from a recognizable economic problem and offers an observable outcome. The existing forecast-matching work and Japanese narrative corpus provide a useful starting point.

**Feasibility challenges:** Verify the closest finance/accounting literature, define forecast reliability separately from optimism, ensure all predictors are observable before the future outcome, account for prior errors and firm characteristics, and establish that the relevant narrative explanations can be identified consistently. The initial forecast-error distribution includes extreme observations; validate matching, denominators and eligibility before using it in inference.

**Provisional preference:** Explore B and C through a discussion of economic mechanisms and a small feasibility review. C is particularly attractive because of the observable benchmark. This does not constitute a decision to pursue C, nor evidence of a contribution relative to the literature.

## 6. Plan before the early-January advisor meeting

| Stage | Target | Deliverable |
|---|---|---|
| 1. Consolidate | December 30 | Preserve frozen datasets; consolidate prior results, diagnostics, and artifact inventory; no new regressions |
| 2. Formulate economic questions | December 31 | Two concrete candidate research questions, each with its mechanism, hypothesis and measurable outcome |
| 3. Literature and feasibility | January 1–2 | Closest high-quality papers; narrow feasibility assessments using existing data; explicit reasons to proceed or stop |
| 4. Advisor discussion | Early January | One- or two-page discussion note: what we learned, why the current direction is weak, alternative questions and their tradeoffs |
| 5. Decision | After discussion | Agree on whether to retain, pivot or discontinue the original project before large-scale implementation |

Dates are proposed working targets, not commitments to Hamid.

### Decision gates

Before progressing a candidate, we should be able to answer the following in ordinary English:

- What precise economic question are we asking, and why does it matter?
- What does the existing literature already establish?
- What could our evidence add that is economically important?
- What mechanism leads to a testable prediction?
- Can the key construct and outcome be measured reliably, at the correct point in time?
- What evidence would lead us to stop pursuing the idea?

If these cannot be answered satisfactorily, pause rather than expand the empirical work.

## 7. Working principles

- Start with an economic question, not a dataset, model, or regression result.
- Do not chase statistical significance through alternative specifications or sample restrictions.
- Do not initiate full-corpus extraction, reclassification or sentiment rescoring before a justified research design is established.
- Separate exploratory analyses from confirmatory tests, and preserve the complete record of results.
- Do not rewrite the introduction or literature review before selecting a viable direction.
- Use AI to assist with literature discovery, research design critique, coding, verification and editing. The researcher must own the economic intuition, interpretation and central argument.
- Preserve the NAS/local artifact inventory for eventual cleanup.
- Be willing to recognize sunk costs and discontinue an unpromising research question.

## 8. Immediate next step

Discuss the two candidate questions (B and C) in plain English, without coding or undertaking another round of regressions. Identify the mechanism, the principal hypothesis, the intended economic contribution and the most important feasibility obstacle for each.

The purpose of the early-January discussion is to agree on a promising direction with Hamid, not to defend the old paper or present new results prematurely.

## Reference materials

- Hamid's email, 18 November 2026 (2026.11.18 Hamid Feedback.docx).
- Hamid's detailed comments, 18 November 2026 (2026.11.18_Comments_on_Paper2(4).docx).
- Advisor research note originally dated 19 December, revised 20 December 2026 (Paper2_Advisor_Research_Note_2026-12-19(2).docx and corresponding PDF).
- Related-work section (Paper2_Related_Work_Final.tex).
- Hamid's email, 22 December 2026 (2026.12.22 Hamid Feedback.docx).
- Subsequent research discussions: forecast credibility, FC4/FC5 pilots, additional narrative section, reporting transition, human validation, and the existing Paper2_Pivot_Artifact_Inventory.md.

