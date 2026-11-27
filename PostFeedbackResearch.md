# Paper 2 — Post-Feedback Research
## From Textual Novelty to Economic Information Change

**Research record | November 19–26, 2026 (New York time)**  
**Status:** Exploratory research through Stage 10 D6; living document, not a manuscript or independent validation report.

## 1. Purpose and provenance

This note records research undertaken following Prof. Hamid Boustanifar's November 2026 feedback on Paper 2. It supplements, rather than replaces, the November 1 research design freeze and the existing roadmap. The production Stage 1–9 methodology remains frozen for these experiments. No new CAR regressions were conducted in Stage 10. The five pilot cases are purposively selected diagnostic examples, not an independent test sample.

Evidence basis: prior research discussion and advisor-feedback summary; local D3 diagnostics, D3c reference outputs, D4 reconstructed Japanese passages and manifest; original ABC manifest/API excerpts supplied by the researcher; D5 ZIP containing prompts, responses and run manifest. D5 and D6 response classifications, selected indices and token totals were recomputed from the archives for this note. D6 context budgets, overlap, prompt hashes and instruction equality were also checked. Earlier ABC outcomes are carried forward from prior research discussion, not independently re-audited here. The original advisor document and earlier regression artifacts should be consulted before preparing an external note.

## 2. Starting point and advisor feedback

Paper 2 asks whether markets respond to old or new textual information in Japanese statutory annual securities reports (EDINET MD&A, September 2016–September 2026). The existing method decomposes current disclosure language into unchanged, revised and new components using semantic retrieval and LLM classification. The sample funnel is 37,807 filings → 37,757 extracted → 33,046 longitudinal pairs → 32,126 market-eligible → 30,926 joint-window eligible → 22,266 complete cases (4,103 firms). Baseline regressions use firm and fiscal-year fixed effects and firm-clustered standard errors. The reported new-language coefficient is about 8.1 basis points per standard deviation (p=.030); the new–unchanged difference is not significant (p=.157). The whole-document novelty interaction survives Holm correction. These are pre-feedback results, not new findings of Stage 10.

Advisor requests (summarized, not quoted):

| Request | Status at this checkpoint |
|---|---|
| Clarify defensible economic contribution, including distinction from Nakatsuka and Suimon | Developing; candidate framing below |
| Compare firm/year and industry/year FE on identical samples and controls | Completion not verified |
| Independently validate LLM taxonomy | Pending; diagnostic pilot is not independent validation |
| Investigate day −1, 0 and +1 patterns; match earnings announcements, measure filing–earnings gaps and identify overlapping announcements | Completion not verified |
| Re-estimate excluding overlapping announcements under a stated rule | Completion not verified |
| Compare revised-text sentiment with matched prior sentiment; distinguish routine numeric updates from changes in management assessments | Stage 10 explores the measurement problem; full-sample tests pending |
| Clarify that deleted statements are not captured | To incorporate in manuscript |
| Report component length/share distributions; test sentiment × component-share interactions | Completion not verified |
| Whole-document and binary benchmarks on comparable samples, FE and controls; timing/extreme-return checks; map binary to three-way labels | Completion not verified |
| Send a concise research note before manuscript revision | This internal record supports that deliverable; advisor-facing version pending |

## 3. From revision classification to economic correspondence

The production taxonomy detects textual changes, not economic materiality. A changed reported number can be correctly labeled revised even when the update is routine. Conversely, a small textual change can convey a large economic development. The original label need not be wrong for the sentiment measure to be economically incomplete.

Four distinct constructs:

1. Textual correspondence: linguistic similarity between disclosures.
2. Structural correspondence: relative ordering and surrounding sequence consistency.
3. Economic correspondence: identity of the underlying metric, business, plan, project or economic subject, with attention to period and measurement basis.
4. Economic information change: factual changes in the subject's state, and their direction where economically interpretable.

Example: “We expect substantial losses” → “We expect modest losses.” Both statements are negative in tone, but the change in expectations is favorable. By contrast, comparing targets for different management plans is not a valid measurement of a revision to a single plan. Economic correspondence is therefore logically prior to measuring comparable economic change.

Important distinction: information new to the supplied prior text is not necessarily new to investors. Market surprise requires additional evidence about the contemporaneous public information set. Neither novelty nor economic direction alone measures surprise or materiality.

## 4. Revised-sentence audit and initial pilot (November 19)

A diagnostic revised-sentence sample of 250 was generated using seed `20261119` (`scripts/paper2/diagnose_revised_sentences.py`; output `data/interim/paper2/diagnostics/revised_sentence_audit`). Completion of independent annotation or population estimates is not established.

Five purposively selected revised cases were examined using `gpt-6-luna`:

- A: original matched sentence pair.
- B: indexed ±2 sentence neighborhoods on each side; these are not verified paragraph boundaries.
- C: B plus up to four additional ranked sentences from elsewhere in each MD&A, using deterministic Japanese character-trigram retrieval (not Ruri).

Ten A/B requests and five C requests completed. A/B/C used the same instructions and requested model, Responses API with `store=False`, and no explicit reasoning effort, temperature or output-token limit. Identical prompt/case/context hashes in the original manifests establish shared inputs where intended. Model aliases/defaults may drift over time.

| Case | Prior → current anchor indices (prior, current) | Prior/current sentence counts | A/B/C economic direction | A/B/C comparability |
|---|---|---|---|---|
| 001 Assets | 19,18 | 31/30 | Neutral / Neutral / Indeterminate | Comparable / Comparable / Comparable |
| 009 Recruitment | 15,20 | 28/105 | Mixed / Mixed / Adverse | Partial / Partial / Partial |
| 046 Targets | 93,136 | 135/164 | Indeterminate / Adverse / Adverse | Partial / Partial / Partial |
| 164 Merger | 54,5 | 99/91 | Neutral / Neutral / Neutral | Partial / Changed basis / Partial |
| 180 Carbon fiber | 20,19 | 71/75 | Favorable / Favorable / Favorable | Partial / Partial / Partial |

A/B/C demonstrated sensitivity to context but not accuracy improvement. Provisional adjudication was not independently human verified; it must not be treated as a gold standard. Some C proposition directions used invalid labels (e.g., increased/changed), highlighting the need to separate factual change from economic direction. Confidence scores are uncalibrated.

## 5. Condition D: structure-aware retrieval (November 26)

### D1 — Recover frozen retrieval evidence

Canonical source: `data/interim/paper2/alignment/persistent_novel/retrieval_pairs.jsonl` (8,150,429,023 bytes). Copied to local SSD `~/paper2_scratch/stage10/retrieval_pairs.jsonl` and full hashes matched. `stage10_pilot/extract_alignment.py` recovered five records after scanning 25,338; both NAS and local extraction yielded the same subset SHA-256:

`b2d0f34022e68c383e62b404491978bcc48b84a565b20b56fd362dc21de9e42a`

The existing retriever is `cl-nagoya/ruri-v3-310m`, top 10 baseline cosine candidates, top 3 reranked candidates, cosine plus IDF-weighted Jaccard with lambda .02. Missing candidate similarities are unobserved, not zero. The frozen splitter in `scripts/paper2/build_stage6e_pair_batches.py` was used to preserve exact indices and text (minimum 12 characters). D1 checked current text and prior candidate membership; D3b subsequently verified the prior source text.

### D2 — Alignment visualization

`stage10_pilot/plot_alignment.py` produced top-1 rerank scatter, sparse top-10 cosine heatmap and classifier top-3 scatter for each pair. Four cases exhibit strong diagonal organization; recruitment is heavily expanded and fragmented. Management targets and carbon fiber exhibit local disruptions; merger's original anchor is far from the main diagonal. This motivates local rather than globally monotonic alignment. Broad heatmap color ranges can obscure variation among high-similarity candidates.

### D3a — Structural consistency diagnostics

`stage10_pilot/diagnose_alignment.py` evaluated 4,650 candidate edges. For current index i and prior index j, displacement d=j−i. Support measures the fraction of nearby current sentences whose retrieved candidates follow approximately the same displacement, with strict local ordering and focal point excluded. Radii 2/5/10 and tolerances 0/1/2 were tested; reference radius 5, tolerance 1.

| Case | Original cosine | Top-1 support | Top-10 support |
|---|---:|---:|---:|
| 001 | .9623 | .8 | 1.0 |
| 009 | .8790 | .3 | .8 |
| 046 | .8746 | .1 | .3 |
| 164 | .9079 | 0 | .1 |
| 180 | .8688 | .5 | .7 |

Top-10 support can be inflated by candidate density (especially short prior documents). Case 164 had zero top-1 support across all nine settings. Structural evidence is a diagnostic, not proof of economic equivalence.

### D3b — Inspect competing passages

`stage10_pilot/inspect_candidate_passages.py` reconstructed source text with ±3 neighborhoods and two alternatives ranked by structural support and rerank score. No API calls. Findings:

- 001: asset level and drivers are correctly aligned; neighboring income/liability statements are different topics.
- 009: original recruitment fees/volume sentence is relevant; alternative revenue mix and productivity statements provide partial contextual evidence; no unique equivalent sentence established.
- 046: original prior 93 describes completed JGP2017. Prior 107–109 introduces JGP2020, the plan under reconsideration in current 134–138. Original numerical JGP2020 targets are referenced elsewhere; replacement targets are not disclosed in this passage.
- 164: original prior 54 is a relevant merger footnote. Prior 4–6 contains the corresponding opening accounting explanation. Current 4–5 clarifies exclusion of subsidiary performance before merger.
- 180: prior 20 concerns carbon fiber; structurally attractive prior 19 concerns turquoise hydrogen. The specific identity of the carbon-fiber project is plausible but not established.

### D3c — Local sequence alignment

`stage10_pilot/build_alignment_blocks.py` implements a sparse Smith–Waterman-inspired increasing-chain dynamic program. For a block B, score = sum(cosine − reference level) − gap penalty × skipped sentences. Local restart permitted. Separate blocks may be reordered but do not overlap; extraction is greedy, not a globally optimal partition. Within a block, matches are one-to-one and order preserving. Anchor-constrained paths use a common ±8 current-sentence window. Maximum 12 document blocks, minimum 3 matches per extracted block. Isolated original semantic matches remain available.

| Specification | Similarity reference | Gap penalty | Maximum step |
|---|---:|---:|---:|
| Permissive | .75 | .02 | 6 |
| Reference | .80 | .04 | 4 |
| Conservative | .85 | .06 | 3 |

These are exploratory settings, not calibrated thresholds. The similarity reference is a reward offset, not a hard filter.

| Case | Original prior | Best prior (ref.) | Original rank | Original/best score | Current matches / count | Best prior permissive/ref./conservative |
|---|---:|---:|---:|---|---|---|
| 001 | 19 | 19 | 1 | 2.5665 / 2.5665 | 30/30 | 19/19/19 |
| 009 | 15 | 18 | 4 | .4278 / .6215 | 19/105 | 18/18/20 |
| 046 | 93 | 108 | 5 | .1276 / 1.3466 | 122/164 | 108/108/108 |
| 164 | 54 | 6 | 5 | .1986 / .9729 | 84/91 | 6/6/6 |
| 180 | 20 | 19 | 2 | 1.6620 / 1.8037 | 71/75 | 19/19/19 |

Reference output reproduced visually on local Mac; local anchor-path hash matches the subsequent D4 input. Uploaded image hashes previously differed from manifest (possible upload processing); no claim of image byte-level reproduction. Objective values are not probabilities or economic scores. Four preferred anchors stable across settings, including the incorrect hydrogen match. Structure can improve candidate selection (046, 164) but cannot independently decide identity (180). The long asset alignment contains numerous different topics, so a computational block is not an economic passage.

### D4 — Reconstruct candidate passages

`stage10_pilot/build_d_passages.py` combines the original-anchor-constrained and structurally preferred paths under reference settings, includes intervening unmatched sentences and minimum ±2 padding; overlapping spans merged, disjoint spans kept separate. Zero API calls. All four D4 output hashes previously verified. The output source passages contain the candidate evidence identified manually in D3b, with additional irrelevant material.

| Case | Prior spans | Current spans | Prior/current sentences | Japanese characters | Provisional relevant prior/current indices |
|---|---|---|---|---:|---|
| 001 | 11–27 | 10–26 | 17/17 | 1,693 | 19–20 / 18–19 |
| 009 | 12–25 | 12–28 | 14/17 | 2,202 | 15,18,20 / 20–23 |
| 046 | 91–95;106–115 | 134–144 | 15/11 | 1,095 | 107–109 / 134–138 |
| 164 | 0–8;52–56 | 0–7 | 14/8 | 887 | 4–6,54 / 4–5 |
| 180 | 11–23 | 11–26 | 13/16 | 2,794 | 20 / 19, with context |

Mean 28.4 sentences and 1,734.2 source characters per case. The original D prompts included substantial metadata. Revised instructions would confound a direct ABC-versus-D comparison; hence D5 controls instruction version.

## 6. D5 — Controlled economic interpretation experiment

Note: D0/D1 below are experimental **conditions**, not Stage D1 retrieval extraction.

| Condition | Context | Instructions |
|---|---|---|
| B | ±2 neighborhoods | Original |
| B2 | ±2 neighborhoods | Revised |
| D0 | Structurally selected passages | Revised |
| D1 | Same passages plus alignment metadata | Revised |

`stage10_pilot/run_d5.py` generated 15 prompts offline, then submitted 15 requests with `--run --model gpt-6-luna --settings-json '{}'`. Revised instructions identical across B2/D0/D1. D0 and D1 have identical Japanese passages. B2 vs D0 changes both retrieval strategy and context length. B vs B2 tests the instruction/schema bundle conditional on comparable model and context, not individual prompt features. Single response per case/condition; no statistical inference.

Revised schema separates factual change from economic direction and requires indexed source evidence, subject selection, comparability, lifecycle, limitations and uncertainty. Validation checks JSON, selected indices, quotations, selected enums and proposition evidence; not a full strict schema or economic truth check. Invalid responses would be retained and flagged.

D5 archive verified: 15/15 completed, no recorded validation errors, all 15 `needs_more_context=true`; prompts SHA matches run manifest (`3a5298ca6a762990b040b35ebc0dfc61780104f6efd90b6b54abf3026340b17d`). Across ABC and D5, 30 completed experimental responses. No production pipeline modifications reported.

### 6.1 Direction and comparability

| Case | A | B | C | B2 | D0 | D1 |
|---|---|---|---|---|---|---|
| 001 | N | N | I | N | N | N |
| 009 | M | M | A | A | A | A |
| 046 | I | A | A | I | I | I |
| 164 | N | N | N | N | N | N |
| 180 | F | F | F | I | I | N |

N neutral; I indeterminate; M mixed; A adverse; F favorable. ABC carried forward from earlier review; D5 verified directly.

| Case | B2 comparability / lifecycle | D0 comparability / lifecycle | D1 comparability / lifecycle |
|---|---|---|---|
| 001 | Comparable / routine_update | Comparable / routine_update | Comparable / routine_update |
| 009 | Partial / expectation_revised | Partial / expectation_revised | Partial / expectation_revised |
| 046 | Partial / expectation_revised | Partial / expectation_revised | Partial / expectation_revised |
| 164 | Comparable / routine_update | Changed basis / new_to_matched_text | Changed basis / new_to_matched_text |
| 180 | Partial / plan_to_execution | Partial / indeterminate | Partial / plan_to_execution |

### 6.2 Evidence selection and interpretation

| Case | B2 prior/current selected | D0 prior/current selected | D1 prior/current selected |
|---|---|---|---|
| 001 | 19,20 / 18,19 | 19,20 / 18,19 | 19,20 / 18,19 |
| 009 | 15 / 20–22 | 15 / 20–23 | 15,20 / 20–23 |
| 046 | 91–94 / 134–138 | 108,109 / 134–138 | 108,109 / 134–138 |
| 164 | 54 / 4,5 | 4–6,54 / 4,5 | 4–6,54 / 4,5 |
| 180 | 20 / 19 | 18,20 / 17–19 | 20 / 19 |

- **001:** All select asset totals and drivers, ignoring unrelated profit growth. Neutral direction despite stated insufficient evidence exposes neutral/indeterminate ambiguity. Structure unnecessary for this simple case.
- **009:** All identify adverse realized performance and delayed consultant contribution. D0/D1 recover current segment revenue ¥901.507m (−2.1%) and profit ¥100.697m (−56%). D1 adds prior consultant productivity evidence but does not establish that productivity itself fell. Segment and consolidated metrics must not be conflated.
- **046:** Strongest diagnostic result. B2 recognizes different plan cycles but cannot recover the missing prior JGP2020 text. D0/D1 recover JGP2020 launch and subsequent decision to revisit targets (sales ≥¥260bn; operating profit ≥¥30bn). Adverse conditions are documented; eventual target revision magnitude/direction is not. Overall indeterminate is defensible for the target revision, not a denial of adverse conditions.
- **164:** D0/D1 recover prior accounting explanation plus footnote. Merger already disclosed; current report clarifies exclusion of March–August 2022 pre-merger subsidiary results. Excluded does not mean zero. Separate underlying reporting-basis change from current clarification of its consequences.
- **180:** All retain prior carbon-fiber evidence rather than the misleading hydrogen match. D0 explicitly abstains on lifecycle and direction; D1 neutral and plan_to_execution are less clearly supported given uncertain project identity. Completion of demonstration equipment is factual; same-project continuity and commercial implications are not established.

### 6.3 Token usage

| Condition | Input | Output (includes reasoning) | Total |
|---|---:|---:|---:|
| B2 | 5,808 | 7,122 | 12,930 |
| D0 | 11,588 | 7,804 | 19,392 |
| D1 | 15,688 | 8,527 | 24,215 |

D1 uses about 25% more total tokens than D0; D0 about 50% more than B2. D0 is the leading candidate, not a validated winner. Token counts are not dollar costs; pricing/cache effects not assessed.

### 6.4 Pre-result exploratory hypotheses and assessment

| Hypothesis | Finding |
|---|---|
| H1: improved interpretation instructions improve economic reasoning (B→B2) | Preliminary support; more caution in 046/180, but 164 comparability worsens. No independent scoring. |
| H2: structurally selected context improves economic identification/comparability (B2→D0) | Strongest qualitative support: 046 and 164; richer evidence in 009. Context length confounded. |
| H3: explicit structural metadata adds value (D0→D1) | Mixed; occasional additional evidence, no consistent superiority; higher tokens. |
| H4: additional context introduces irrelevant information risk | Not demonstrated in these five cases; revised instructions generally excluded distractors. Cannot conclude risk absent. |

### 6.5 D6 — Context-length-matched controls (November 26)

**Objective:** separate the effect of context selection from the effect of supplying more text. D5 did not identify these separately. D6 retains the five development cases, the original anchors, the same requested model (`gpt-6-luna`), default inference settings (`{}`), and the exact revised D5 instructions. The actual D5/D6 runners omit the explicit `store=False` used in ABC; no inference effect is established. Model alias/default drift cannot be ruled out.

| Condition | Context selection | Budget |
|---|---|---|
| B2 | Original ±2 sentence neighborhoods | Small benchmark |
| B3 | Symmetric whole-sentence expansion around original anchors | Matched to D0 |
| C2 | Opposite-year original anchor character-trigram cosine retrieval | Matched to D0 |
| D0 | Union of original and structurally preferred local paths, without path metadata | Reference |
| D1 | D0 text plus path metadata | Reference |

`stage10_pilot/run_d6.py` preserves B2 evidence in both controls, matches prior/current Japanese source-character budgets separately, uses whole sentences, retains indices and document order, chooses the nearest achievable budget (ties prefer undershooting), and flags deviations above 10%. C2 uses a ranked prefix of additional candidates, not a global subset optimization. B3 and C2 use no structural scores to rank sentences, but their target budgets are derived from D0. This is a controlled comparison of context-selection procedures, not a pure ablation of structure at exactly identical token counts.

Execution: `python stage10_pilot/run_d6.py` (offline preview), then `python stage10_pilot/run_d6.py --run`. Ten additional requests completed; all ten recorded zero implemented validation errors. All ten reported `needs_more_context=true` (25/25 across D5/D6). The 40 total responses across eight conditions include 15 ABC responses carried forward from prior review. D5/D6 prompts have exactly identical instructions across all 25 requests; the archived prompt hashes and D6 context CSV hash match the manifests. B3 and D0 inputs for case 001 are byte-for-byte identical. No new production modifications or CAR regressions reported.

#### Context budgets and overlap

| Case | D0 characters | B3 characters | C2 characters | B3 overlap with D0 | C2 overlap with D0 |
|---|---:|---:|---:|---:|---:|
| 001 | 1,693 | 1,693 | 1,757 | 34/34 | 22/34 |
| 009 | 2,202 | 2,219 | 2,200 | 27/31 | 19/31 |
| 046 | 1,095 | 1,092 | 1,118 | 11/26 | 12/26 |
| 164 | 887 | 914 | 894 | 12/22 | 12/22 |
| 180 | 2,794 | 2,812 | 2,816 | 26/29 | 19/29 |
| Total | 8,671 | 8,730 | 8,885 | 110/142 (77.5%) | 84/142 (59.2%) |

All 20 side-specific budget comparisons pass the 10% tolerance. Maximum absolute deviation 4.31%; mean absolute percentage deviation 1.54%. B3 and C2 receive 0.68% and 2.47% more source characters in aggregate than D0, respectively. Overlap measures recovery of D0 sentences, not recall of independently adjudicated economic evidence. Matching characters does not match tokenizer counts, formatting, sentence counts or relevance exactly.

Before viewing responses, expected B3≈D0 in 001 and possibly 180; B3 could reproduce much of 009; 046 and 164 were the critical displaced-context tests. These predictions were recorded after inspecting offline context budgets, not preregistered on independent data.

#### Consolidated directional classifications

| Case | A | B | C | B2 | B3 | C2 | D0 | D1 |
|---|---|---|---|---|---|---|---|---|
| 001 | N | N | I | N | N | N | N | N |
| 009 | M | M | A | A | A | A | A | A |
| 046 | I | A | A | I | I | I | I | I |
| 164 | N | N | N | N | N | N | N | N |
| 180 | F | F | F | I | N | N | I | N |

N neutral; I indeterminate; M mixed; A adverse; F favorable. The revised-instruction conditions show more categorical agreement in this pilot; agreement is not accuracy.

| Case | B3 comparability / lifecycle | C2 comparability / lifecycle | D0 comparability / lifecycle |
|---|---|---|---|
| 001 | Comparable / routine_update | Comparable / routine_update | Comparable / routine_update |
| 009 | Partial / expectation_revised | Partial / expectation_revised | Partial / expectation_revised |
| 046 | Partial / expectation_revised | Partial / expectation_revised | Partial / expectation_revised |
| 164 | Comparable / new_to_matched_text | Partial / new_to_matched_text | Changed basis / new_to_matched_text |
| 180 | Partial / indeterminate | Partial / indeterminate | Partial / indeterminate |

#### Selected evidence (prior / current sentence indices)

| Case | B3 | C2 | D0 |
|---|---|---|---|
| 001 | 19,20 / 18,19 | 19,20 / 18,19 | 19,20 / 18,19 |
| 009 | 15,20 / 20–23 | 15 / 20–22 | 15 / 20–23 |
| 046 | 93,94 / 134–138 | 108 / 109,134–138 | 108,109 / 134–138 |
| 164 | 54 / 4,5 | 4,54 / 4,5 | 4–6,54 / 4,5 |
| 180 | 18,20 / 18,19 | 20 / 19 | 18,20 / 17–19 |

- **001 — Assets:** B3 and D0 receive identical inputs and select identical evidence and classifications, although their wording differs. C2 also recovers the relevant evidence. No demonstrated structural benefit for this easy case; one identical-input repeat cannot establish model reliability. Neutral versus indeterminate remains unresolved.
- **009 — Recruitment:** B3 recovers prior placement performance and consultant productivity, delayed contribution and current segment revenue (−2.1%) and profit (−56%). D0 recovers the quantitative outcomes but not prior productivity; D1 recovers both. C2 does not select the segment outcome sentence. This favors coherent local context when explanatory information is sequentially organized. Distinguish retrieved evidence from evidence actually selected by the LLM.
- **046 — Management targets:** B3 retains JGP2017 as the available prior context and recognizes the mismatch; C2 and D0 recover prior JGP2020 introduction (108). D0 also selects the reference to the location of original targets (109); C2's selected current 109 is not the same as prior 109. No new replacement targets disclosed in the relevant current passage. Lexical retrieval can solve the core identity problem without structural modeling; D0 offers additional surrounding evidence.
- **164 — Merger accounting:** B3 relies on prior footnote 54. C2 retrieves/selects prior 4 and 54; D0 selects 4–6 and 54. D0 recovers fuller evidence of the earlier transition to standalone reporting. C2's partial_match is economically defensible: the current disclosure clarifies omitted pre-merger results, rather than establishing a new change of reporting basis. Do not treat changed_basis as a gold label. Separate comparability of financial figures from change in the reporting basis across disclosures.
- **180 — Carbon fiber:** All revised conditions retain the carbon-fiber topic and uncertainty over specific project continuity; none selects hydrogen as the corresponding project. B3/C2 neutral versus D0 indeterminate is an unresolved directional-taxonomy issue. The fact of equipment completion does not establish same-project progression or commercial valence.

#### Pre-result D6 hypotheses and assessment

| Hypothesis | Comparison | Exploratory finding |
|---|---|---|
| H5 | B3 vs B2 | Expanded local context useful in 009; not uniformly necessary. |
| H6 | D0 vs B3 | Preliminary support in 046 and 164 for displaced evidence recovery beyond approximately equal context length; not universal. |
| H7 | D0 vs C2 | Mixed; lexical retrieval also recovers JGP2020 and merger evidence. Structural superiority not established. |
| H8 | C2 vs B3 | Case-dependent; lexical retrieval helps displaced subjects, contiguous context helps sequential explanations. |

These are qualitative assessments, not statistical tests. D6 weakens the stronger interpretation of D5 H2: structure is a useful candidate retrieval mechanism, not uniquely responsible for improved economic interpretation. No independent adjudication, repeated-run distribution, or population-level accuracy estimates are available.

#### Computational usage

| Condition | Input tokens | Output tokens (includes reasoning) | Total | Relative to D0 |
|---|---:|---:|---:|---:|
| B2 | 5,808 | 7,122 | 12,930 | 66.7% |
| B3 | 11,415 | 6,853 | 18,268 | 94.2% |
| C2 | 12,985 | 7,181 | 20,166 | 104.0% |
| D0 | 11,588 | 7,804 | 19,392 | 100.0% |
| D1 | 15,688 | 8,527 | 24,215 | 124.9% |

API-reported usage across five cases per condition. C2 uses more input tokens than D0 despite similar character budgets; formatting and fragmentation may contribute (not separately tested). These totals exclude local retrieval/structural computation and do not establish dollar costs.

**Decision after D6:** stop iterative experimentation on the original five cases. Retain B3, C2 and D0 as competing candidate methods for independent validation, with B2 as a low-context benchmark. Provisionally exclude D1 from the main validation experiment because of its higher token use and lack of consistent incremental benefit. Do not declare D0 the winner. The economic contribution is the identification of comparable economic information before directional measurement, regardless of which retrieval algorithm ultimately performs best.

## 7. Emerging research contribution

**Candidate proposition:** Reliable measurement of directional economic information change in consecutive corporate disclosures first requires establishing economic correspondence and comparability.

Possible paper title: *Beyond Textual Novelty: Measuring Economic Information Change in Corporate Disclosures*. The contribution should not be framed as another sentiment-model horse race or as novelty of sequence alignment itself. The potential contribution is the combination of longitudinal structure-aware retrieval, economically grounded passage selection, comparability assessment, factual change and directional interpretation, and subsequent incremental market-reaction tests. Literature originality remains unverified; review Brown and Tucker (2011), Cohen, Malloy and Nguyen (2020), Nakatsuka and Suimon (2026), and relevant cross-document financial NLP/alignment literature before claiming novelty. Previously discussed candidate NLP papers require bibliographic verification.

Two separate questions now have preliminary answers:

1. Can structural consistency identify more plausible sentence alignments? Yes in diagnostic examples, but not universally; carbon fiber is a counterexample.
2. Can these alignments recover economically comparable passages? Candidate evidence recovery is demonstrated, and D5 shows improved subject selection in some cases. D6 supplies preliminary evidence of improved displaced-context recovery relative to expanded neighborhoods at matched character budgets, but not consistent superiority over lexical retrieval. Independent accuracy remains untested.

Candidate architecture: frozen semantic retrieval → competing context-selection procedures (B3, C2, D0; B2 benchmark) → LLM economic interpretation without path scores → independently validated proposition-level measures → document-level aggregation → market reaction tests. Do not force economic identity or directional labels when evidence is insufficient.

## 8. Future economic hypotheses and empirical design

These are proposed hypotheses, not results:

- M1: structure-aware retrieval improves economic subject identification over semantic-only alternatives at equal context budgets.
- M2: aligned passages improve comparability assessment.
- M3: comparable passages improve evidence-grounded directional measurement.
- E1: directional economic change is associated with CAR.
- E2: directional economic change adds explanatory power beyond sentiment and textual novelty.
- E3: economic comparability moderates the informativeness of economic-change measures (direction of effect to be justified and specified before tests).
- E4: developments unexpected relative to the public information set elicit stronger reactions than routine updates or confirmations; requires separate expectations/event-timing evidence.

Candidate model: CAR_it = alpha + beta1 Sentiment_it + beta2 Novelty_it + beta3 EconomicChange_it + gamma'X_it + firm FE + fiscal-year FE + error_it. Compare on a common sample with firm-clustered SE; retain existing event windows, controls and appropriate alternatives. This estimates association, not causality. Consider component-specific effects, coverage/abstention, and incremental fit on held-out data. Do not optimize extraction or labels against CARs. Define aggregation, sign, magnitude, duplicate propositions and denominator before empirical testing; no document-level economic-change measure exists yet.

## 9. Next steps and decision gates

| Stage | Planned task / decision |
|---|---|
| D6 | Complete: B3/C2 versus D0 at matched per-document character budgets. No consistent winner; retain competing methods. |
| D7 | Freeze candidate methods, prompts, schemas and parameters. Clarify neutral vs indeterminate, economic identity vs numerical comparability, lifecycle vs market novelty, and what triggers needs_more_context. |
| D8 | Independent human validation on a new representative sample (with optional separate stratified challenge set); blind to conditions and CARs; record inter-rater agreement and adjudication; evaluate evidence fidelity, subject identity, retrieval recall, comparability, direction, uncertainty, irrelevant inclusions. Quantify uncertainty and coverage/abstention. Include repeat model runs on subset. |
| D9 | Scale only after measurement-validity gate; benchmark runtime/token cost and failure rates; preserve exact versions and hashes. |
| D10 | Predefine document-level economic-change construction and distinguish direction from magnitude/materiality. Deduplicate overlapping anchors and propositions. |
| D11 | Common-sample CAR regressions and robust inference; integrate advisor-requested earnings overlap/event timing, FE comparisons and benchmark analyses. |

Do not continue tuning indefinitely on the same five cases. They are development examples, not held-out observations. D6 was the final planned engineering experiment on these cases; confirmatory evaluation requires new data. Proposed D8 sample: 100 randomly selected revised sentences plus a separate challenge set of 25 structurally consistent and 25 structurally inconsistent cases. Sample definitions, size/power justification, firm clustering, sampling weights where appropriate and adjudication protocol must be frozen before evaluation; this is a proposal, not an executed sample. Evaluate retrieval recall separately from interpretation conditional on supplied evidence. Avoid showing reviewers condition identities or CARs. D7 must specify budget rules applicable to unseen cases and define abstention versus neutral, subject identity versus reporting comparability, lifecycle versus prior market knowledge, and triggers for additional context. Consider whether this becomes a revised Paper 2 or a distinct Paper 3 after discussing scope and feasibility with Hamid. Preserve current Paper 2 results regardless.

## 10. Reproducibility and artifact index

Paths relative to repository root `5 Pipeline`, unless specified. Environment `paper2`; source corpus `~/paper2_stage4/mdna`. Original source and frozen production artifacts should not be overwritten.

| Phase | Script / main artifacts |
|---|---|
| ABC | `stage10_pilot/{pilot_cases.json,pilot_prompts.jsonl,context_neighborhoods.jsonl,build_pilot.py,extract_context.py,run_ab.py,run_c.py,schema.json,adjudication_draft.csv,README.md,README_C.md}`; `ab_results/`, `c_results/` (manifests and responses; C retrieval evidence) |
| D1 | `stage10_pilot/extract_alignment.py`; `d_results/retrieval_subset.jsonl` |
| D2 | `stage10_pilot/plot_alignment.py`; `d_results/heatmaps/` |
| D3a | `stage10_pilot/diagnose_alignment.py`; `d_results/diagnostics/` (candidate_diagnostics.csv, anchor_candidates.csv, case_summary.csv, manifest, plots) |
| D3b | `stage10_pilot/inspect_candidate_passages.py`; `d_results/passage_inspection/` (candidate_passages.md/jsonl, manifest) |
| D3c | `stage10_pilot/build_alignment_blocks.py`; `d_results/alignment_blocks/` (anchor_paths.csv, blocks.csv, summary.csv, manifest, five plots) |
| D4 | `stage10_pilot/build_d_passages.py`; `d_results/reconstructed_passages/` (aligned_passages.md/jsonl, context_sizes.csv, d_prompts.jsonl, manifest) |
| D5 | `stage10_pilot/run_d5.py`; `d_results/d5_experiment/` (prompts.jsonl, responses.jsonl, run_manifest.json); archive `stage10_d5_results.zip` |
| D6 | `stage10_pilot/run_d6.py`; `d_results/d6_experiment/` (prompts.jsonl, context_sizes.csv, manifest.json, responses.jsonl); archive `stage10_d6_results.zip` |

All `d_results/` entries are under `stage10_pilot/`.

Selected provenance hashes:

- Frozen sentence builder: `d0ad1858739173d64ae34c78b69f5204bee4ef29a9f2e7b773038fcdf162d3af`
- D3c anchor paths: `18b48ef2203f5e39ddc7f78748391c57c96587432f7d2253dbbbee81f92c7823`
- D4 aligned passages JSONL: `d75ab9765ae710fc1ba31714474a5f7febd3dc2a4dd9e1c7d8bce600ee1b1cf7`
- D4 prompts: `5299b566178ea1b0b7dfc142de7aca65560afb6ca1124381477870d2bae2de77`
- ABC prompt: `653f79f5faf328958926c0f2a7590437d67e1b409335737e40fbc6aa45e8a3c6`
- ABC cases: `a6b3b063a319e7772350147fbe283fe1b3d6a627488af3a69b07d91b19b84a53`
- ABC context: `36a031bcb2483ae09483d41d8ad1814190893fbb6a6fdfc2e196d043096cc730`

- D6 prompts: `d6b62f4057677bf23af173f1f731a13f07942453d0f7513f25c4c8ee9874c085`
- D6 context sizes: `17491b422430fdc220775f024ac7115cf05c17c6750221de19514436e4e9f0cf`
- D6 manifest (archive-derived): `043293666865f18fa751a7d141c01418dfcad22e1bd9027bb407fb2a96af63b6`
- D6 responses (archive-derived): `9cd189d3872d521786a819439272efade1c5db2ca8e84c92bc6c0cfaa5d12750`
- D6 script (manifest-recorded): `45dd0920933342351164449360e1569f49464d4f919f2d036cf1fb273919790a`
- D5 responses (archive-derived): `8ed0a51c66a9bf7a0a14abf70e348bcf76b6f02f6d841781e79e4c0a22f87ae6`

D4 run timestamp 2026-11-27 04:15:06 UTC corresponds to November 26 in New York. D5 and D6 manifests and exact outputs are archived. No need to rerun paid requests to review existing evidence.

## 11. Checkpoint conclusion

Stage 10 has evolved from examining revised-language sentiment into investigating a prior measurement problem: determining which disclosures are economically comparable and what changed between them. Five diagnostic cases establish feasibility and expose failure modes. D6 shows that expanded local context and lexical retrieval can also recover important economic evidence. B3, C2 and D0 should enter a controlled larger validation study with B2 as a benchmark; no claim of population-level accuracy, causal market effect or established literature novelty is warranted. The advisor's original empirical and validation requests remain a parallel priority. Next action: D7 methodology and taxonomy freeze, followed by D8 independent evaluation, and an advisor-facing note that clearly separates evidence from hypotheses.
