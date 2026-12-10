# Paper 2 — Comment 4: Human Annotation Protocol

**Version:** 0.4 — compact presentation amendment after sampling and before annotation  
**Date:** 10 December 2026  
**Status:** Main sample drawn on 10 December 2026 (15 filing pairs, 60 target sentences per reader). Sampling and reference rule retained from the confirmed generation run. Presentation amended before distribution; reader consent and technical review remain prerequisites. This revision records the change after sampling, not a claim that the compact format was prespecified before the draw.

## 1. Objective and scope

Assess whether independent Japanese-proficient readers can reproduce the production sentence-level disclosure-change classifications underlying Paper 2. Document agreement, disagreements and representative classification errors. Provide actual prior- and current-year Japanese disclosure examples, with English translations, production labels and associated sentiment scores, for the manuscript.

The task concerns factual disclosure change relative to the previous annual MD&A, not economic materiality, sentiment, market surprise, or whether information was previously available to investors. This exercise does not modify the frozen classifier, sentiment scores, regression dataset or empirical specifications. Comments 3 and 5 and exploratory Stage 10 research are outside its scope.

## 2. Production reference and sampling frame

The reference classifier is the repaired Stage 6E five-way GPT-6 Luna classification, using `configs/paper2/prompts/disclosure_change_pair_classifier_5way_v2.md` (SHA-256 `dda8bc260b7c2054ccf4e5822e78e7509d43379dd3d7d964edaa8ff08adc319f`). The production sentence artifact is:

`data/interim/paper2/alignment/disclosure_change_5way_v1/collected_repaired_prompt_v2/disclosure_change_5way_sentences.csv`

The full classification population contains 3,463,989 sentences across 33,046 longitudinal pairs. The validation population comprises the sentences belonging to the 22,266 primary regression filings (4,103 firms, ten fiscal years). All filing IDs reconcile with the frozen Stage 9 dataset at `data/interim/paper2/regressions/stage9/regression_dataset.csv`, selecting `is_true(baseline_eligible)` using the existing Stage 9 helper.

- Frozen dataset SHA-256: `3119bef5e16e042422f7133fea3ae0ab6530bb6cd3f2d54429e64516de30344c`
- Primary sample SHA-256 (sorted current filing IDs joined by newline, UTF-8): `df11c2d813d1e8390c2e7a7f9742241c5a750706a56325d38d1a2e508485332c`

| Production label | Full population | Primary regression population | Realized allocation |
|---|---:|---:|---:|
| unchanged | 523,131 | 376,202 | 15 |
| revised | 1,451,245 | 1,034,378 | 15 |
| new_candidate | 227,437 | 185,248 | 15 |
| non_substantive | 1,261,976 | 883,623 | 15 |
| uncertain | 200 | 163 | 0 |
| Total | 3,463,989 | 2,479,614 | 60 |

The primary regression population is chosen to validate classifications directly relevant to the paper's principal empirical results. Findings do not automatically generalize to excluded filings. The model's `uncertain` stratum is omitted from the main draw for feasibility and may be examined separately as a diagnostic. Human readers may nevertheless choose `uncertain` for any sampled sentence. Population-wide estimates must explicitly state that the 163 model-uncertain sentences are outside the main validation estimand (denominator 2,479,451 before any predeclared accessibility exclusions).

## 3. Annotators and independence

Planned readers: two native Japanese speakers without specialist finance training (participation subject to consent), and the researcher, who has finance expertise and Japanese proficiency but was involved in developing the methodology. All three should annotate the same items separately. Participation is voluntary; explain the purpose, workload and planned anonymized reporting, obtain consent, and confirm any applicable institutional research-ethics requirements before collecting data. Use pseudonymous reader IDs in research outputs. Do not claim that the researcher is independent of classifier development.

Readers must not see production classifications, classifier confidence or reasons, production retrieval hints, sentiment scores, stock returns, sampling strata or other readers' answers. Do not disclose the class allocation to readers before annotation. The researcher should use the same blinded materials, without consulting source labels; where feasible, the sample-generation process should avoid exposing the answer key to the researcher until annotation is locked. Record any inadvertent unblinding. Readers may ask general questions about the synthetic examples before annotation, but must not discuss actual sampled items before submitting their independent annotations.

## 4. Annotation unit and context

The unit is one indexed current-year sentence, as segmented by the frozen production splitter. Preserve its exact text and index; do not manually resegment or silently correct it. The emailed materials should display the target sentence prominently, its surrounding current-year context, and provide access to the complete current- and prior-year MD&A for the corresponding pair. The task is not to classify an entire paragraph or filing.

The initial Word package was impractically long (reported page count up to 628). Before distribution, the same blinded questions and response workbooks were converted to a compact package without redrawing or consulting the private key. Display the target and one neighboring indexed sentence on either side where available. Provide up to three prior-year search suggestions obtained independently of production retrieval: Unicode NFKC normalization, lowercasing, retention of alphanumeric characters, character bigrams, log term frequency and smoothed inverse document frequency computed over the prior-year sentence collection, and cosine similarity. Select up to three positive-similarity matches, resolving ties by original sentence index, and display them in original document order, not ranked order. No model classification, confidence, production retrieval candidate, or outcome enters this search. Provide the complete indexed and original prior/current MD&A in a searchable UTF-8 BOM text file per filing group in `Reference/`. Standard Find (Ctrl+F / Command+F) remains available.

Suggestions are navigation aids, not answers or proof of absence. Readers should inspect other relevant passages, especially before choosing new, and consider paraphrases, synonyms and split/merged sentences. If they cannot establish a defensible answer, record uncertainty rather than infer novelty from a failed search. The shared lexical suggestions can anchor human decisions and affect inter-reader agreement; report this limitation explicitly. The exercise evaluates label agreement under assisted human comparison, not unaided document retrieval accuracy.

## 5. Classification definitions

Apply the production taxonomy, using exactly one label for each target sentence. The examples below are synthetic training illustrations, not empirical validation findings.

### 5.1 Non-substantive (`non_substantive`)

Classify this first. Headings, document-navigation language, generic introductions, filing disclaimers, cross-references, isolated dates, fragments and generic accounting caveats without company-specific substantive information belong here, even if identical to the previous year. Standard wording alone is not sufficient for exclusion: meaningful company-specific accounting policies, assumptions, risks, forecasts, business descriptions and other financial or operational information remain substantive.

Example: a standalone heading `経営成績等の状況` is non-substantive even when repeated.

### 5.2 Unchanged (`unchanged`)

Substantive facts are substantially the same as those disclosed in the previous MD&A. Paraphrasing, harmless formatting and changed sentence boundaries are not factual changes.

Example: `当社は国内で事業を展開しております。` → `当社の事業は国内で展開されています。` (same factual claim, assuming context confirms this).

### 5.3 Revised (`revised`)

A comparable prior disclosure exists, but one or more substantive facts change: reported figures, amounts, rates, quantities, directions, drivers, status, forecasts, policies, scope or specific initiatives. Any changed reported numerical value is revised, including routine annual updates with identical templates. A changed initiative within an already-discussed strategic response is revised rather than automatically new.

Example: `売上高は前年同期比5％増加しました。` → `売上高は前年同期比8％増加しました。` (revised; no materiality judgment required).

### 5.4 New (`new_candidate`)

A substantive current-year claim has no defensible corresponding disclosure anywhere in the complete prior-year MD&A. A poor search match does not establish novelty. This label does not mean new information to the market or a new event in an absolute sense.

Example: `新たに米国に子会社を設立しました。` may be new if no comparable disclosure exists in the prior MD&A; a prior discussion of the same expansion or strategic response may instead support revised.

### 5.5 Uncertain (`uncertain`)

Use when text is ambiguous, corrupted or genuinely insufficient to distinguish categories after considering context, or when the reader cannot confidently resolve the comparison (including difficulty understanding terminology or locating a defensible counterpart within the available time). Record the reason. The latter reader-specific limitations are an operational extension to the production ambiguity rule and must be reported separately where possible. Uncertain is a substantive annotation outcome, not a missing response.

### 5.6 Mixed claims and decision sequence

1. Decide whether the target contains substantive information; if not, select non-substantive.
2. Search for comparable disclosure in the complete prior MD&A.
3. If comparable facts are unchanged, select unchanged; if substantive facts differ, select revised; if no defensible counterpart exists, select new.
4. For mixed claims, preserve the production rule: revised when at least one substantive claim changes against an existing comparable disclosure; new when the central substantive claim is absent from the prior report. If both rules plausibly apply, record the mixed nature and reasoning; use uncertain if no defensible single label can be chosen. Do not invent a new precedence rule.
5. Use uncertain where appropriate; never force a guess to complete an item.

No assessment of positive/negative tone, materiality, stock-price impact or investor expectations is required. Each sentence receives an independent judgment, even if adjacent sentences concern the same topic.

## 6. Reader instructions and interface

Prepare a short plain-Japanese guide with a brief explanation of MD&A, the definitions above, examples and a concise neutral glossary of frequently used accounting/financial terms. The guide should explain that readers need not assess financial performance or know how to invest. Glossary explanations should not provide item-specific classification answers.

Email-based compact package (no website, server, macros or software development for readers): `AnnotationGuide_JP.docx`, `AnnotationMaterials_JP.docx`, `AnnotationResponses.xlsx`, and the `Reference/` folder of 15 group-specific text files (`G01.txt`–`G15.txt`). The numbered Word materials highlight each target, show neighboring sentences and independent lexical suggestions as specified in Section 4, and point to the corresponding full-text reference file. Question IDs match the workbook. Verify that the files open, Japanese text is searchable and dropdowns work on readers' devices. Send only each individual reader folder (e.g., zipped), with its own workbook and all reference files, and ask readers to return only their own workbook by email. Do not send the parent directory, presentation manifest, private key, or other readers' responses. No hidden answer key or production labels, confidence, retrieval hints or outcomes in any distributed file.

Minimum annotation record:

| Field | Meaning |
|---|---|
| reader_id | Pseudonymous ID assigned in the workbook |
| item_id | Opaque question identifier, prefilled |
| human_label | One of five Japanese dropdown choices mapped to production codes |
| prior_evidence_indices | Prior sentence number(s) when a counterpart is identified; short references only |
| notes | Brief reason required for uncertain or mixed cases; otherwise optional |
| uncertainty_reason | Coded later from notes, where feasible: ambiguity, terminology, search/time, other |
| completion_status | Derived from submitted answers; blank is uncompleted, not uncertain |

No compulsory confidence rating or per-sentence timing. Ask only for approximate total time and any incomplete items. Readers save the workbook periodically. No default labels. Keep the form short. No live coaching on sampled items.

## 7. Workload and preparation

The researcher elected to skip the formal calibration exercise to reduce time. No separate calibration sample will be generated. Use only the synthetic worked examples in the Japanese guide for familiarization, and perform a technical check of the Word and Excel files before distribution. This is not empirical calibration: reader workload and comprehension have not been measured in advance.

Firm design constraint: approximately four hours total per reader, including instructions and breaks. Do not expect unpaid readers to exceed this budget.

| Activity | Planning allowance |
|---|---:|
| Read Japanese guide and worked examples | 20 min |
| Independent annotation | Up to 200 min |
| Breaks and saving/returning responses | 20 min |
| Total | 240 min |

Realized sample: 15 randomly selected filing pairs, four targets per pair (60 sentences). The time budget implies roughly 13 minutes per filing group, but this is a planning assumption, not a measured rate. Do not expand, replace or reduce the drawn sample based on agreement or observed difficulty. Readers may stop at the time limit; retain completed answers, distinguish missing from uncertain, and report completion rates and limitations. Randomize group order separately by reader where practical to reduce systematic fatigue effects. Do not provide item-specific assistance during independent annotation.

## 8. Main sampling and blinding

The confirmed generation run fixed the sampling design and consensus rule before drawing. The draw used a two-stage probability sample: first, m=15 filing pairs uniformly without replacement from M=22,266 eligible primary regression pairs (no accessibility exclusions); second, one uniformly selected sentence from each available principal production label within each selected filing. No requirement that all four labels be present, no replacement of missing strata, and no selection of easy sentences. Model-uncertain sentences were excluded. The realized sample contains 60 sentences, 15 per principal production label. The presentation amendment in Section 4 occurred after this draw; neither sample selection nor consensus rule changed. Finalize the reader-facing format and analysis plan before independent annotation and unblinding.

For this allocation, a sentence in filing f and model-label stratum h with N_fh eligible sentences has inclusion probability pi_fh = (m/M) / N_fh and inverse-probability weight w_fh = (M/m) * N_fh. Record all eligible within-filing label counts and exact sampling probabilities. This is not a self-weighting sentence sample: equal filing selection favors sentences in shorter within-filing strata. Use these weights for sentence-population estimates; report unweighted sample results separately. Sampling multiple sentences within filings reduces coverage of distinct disclosures and can induce dependence; report number of filings, firms, years and realized label counts, without asserting that they represent all sectors equally. If the same firm appears more than once, record this rather than resampling.

Use the recorded random seed 20261210, stable sentence keys (`curr_docID`, `current_sentence_index`), exact production segmentation, and checks for uniqueness, pairing and text reconstruction. Preserve the answer key and sampling manifest separately from all reader files. Question order was randomized within filing groups, and filing-group order separately for each reader; do not disclose the allocation or group-level category composition, so readers cannot infer labels by elimination. Opaque question IDs must not encode the stratum. Provide the same underlying disclosures to each reader. Lock all independent annotations and the human reference before joining to model labels. Record source fingerprints, inclusion probabilities, exclusions, seed, instructions and software versions. No production changes or new API calls.

## 9. Human reference and adjudication — confirmed rule

The two native Japanese readers are the primary independent linguistic assessments. The researcher's assessment supplies a complementary financially informed view and must be separately identifiable. Given the readers' limited finance experience, the researcher's role is restricted to the confirmed tie-break rule below.

Confirmed procedure: if both native readers respond and agree, use that label as the primary reference; if both respond and disagree, use the researcher's independently recorded label as a tie-break only if it matches one of theirs. If either native reader's response is missing, all three differ, or no matching tie-break is available, retain the case as unresolved. Human uncertain is a valid response, not missing. No additional adjudication rule is introduced. Do not automatically treat the researcher as correct. Distinguish unanimous, native-reader agreement, researcher-assisted resolution and unresolved cases. Keep the original independent ratings unchanged. Report unresolved cases and the sensitivity of conclusions to their treatment; never silently discard them. Construct and lock the human reference blind to the model labels and outcomes before unblinding.

## 10. Analysis and reporting

Keep the analysis proportionate to a finance paper. The main outputs are:

- Native-reader raw agreement and Cohen's kappa, measured on the validation sample before adjudication.
- A human-reference versus production-label confusion matrix with counts, including human uncertain and unresolved outcomes where relevant.
- Per-class precision (reference agreement within a model-label stratum) and recall (share of human-reference cases captured by the model), plus population-weighted overall agreement. Use the two-stage inverse-probability weights in Section 8 for population agreement, precision and recall (ratios of weighted cell totals). The estimand excludes any predeclared inaccessible pairs and model-uncertain sentences; recompute eligible population counts before the main draw if exclusions apply. The earlier denominator of 2,479,451 is the pre-exclusion reference only. Clearly identify the estimand and any unresolved/missing responses; report bounds or sensitivity rather than silently treating unresolved cases as correct or excluding them. Unweighted counts describe the grouped, approximately balanced sample, not natural category prevalence.
- Brief qualitative analysis of mistakes, especially revised versus new and substantive versus non-substantive, distinguishing clear model errors from genuine ambiguity. Use the original documents and production retrieval/classifier evidence only after reference judgments are locked.

Optional: design-aware uncertainty estimates that account for filing-level sampling and weighting, if useful and feasible. Do not apply simple Wilson or pooled binomial intervals to this grouped, unequal-probability sample. With few filing pairs, emphasize descriptive results and limited precision rather than adding complex inference. No requirement to report Fleiss' kappa, Krippendorff's alpha or a battery of statistical tests. Report the researcher's independent agreement as supplementary where useful. Do not overstate validity: the human reference is a judgment, not infallible ground truth; agreement is not evidence of economic materiality or market information novelty.

## 11. Manuscript examples and sentiment provenance

Select illustrative correct cases and genuine errors after the independent reference has been locked. Disclose that examples are illustrative and not frequency estimates. Include actual prior/current Japanese passages, accurate English translations, production and human labels, and a short explanation. For a new classification, explain why no comparable prior disclosure was identified rather than inventing a prior sentence.

Retrieve sentiment from the existing Stage 8E production audit records at `data/interim/paper2/sentiment/three_component_stage8e/raw_components/{unchanged,revised,new}/{curr_docID}.json`. The full production run `20261019T021943726283Z_4f2fbd28` scored or resumed 89,946 nonempty components across 33,046 pairs. Verify exact mapping to the stored scored narrative unit before displaying its score; distinguish narrative-unit scores from component-level aggregates. The production pipeline does not inherently assign an independent sentiment score to every sentence or prior-year comparison passage. Do not invent such scores; indicate unavailable/not scored or clearly label any separately calculated quantity. Preserve production values for misclassified examples rather than presenting a hypothetical corrected sentiment as a production score.

## 12. Deliverables and remaining checks

Retain the English protocol and Japanese guide in `advisor_feedback/`; retain the final frozen sampling manifest, separate answer key, anonymized independent annotations, adjudication records, analysis outputs and manuscript examples under `data/interim/paper2/validation/comment4/` (subdirectories `reader_package`, `private`, `responses`, `results`). Track generation and analysis scripts in `scripts/paper2/`. Keep private data and reader responses out of Git. All outputs remain outside frozen Stages 1–9. Summarize conclusions in `AdvisorFeedbackResearch.md` once the investigation is complete. Do not send reader identities or identifying personal details to the advisor unless appropriate and agreed.

Preserve `private/validation_manifest.json` and the original answer key unchanged. The compact conversion generated `reader_package/presentation_revision_manifest.json` (after renaming the compact output directory); retain it as the provenance of the revised package, including original and compact file fingerprints and byte-identical response workbooks. The oversized initial reader packages were removed after review; do not claim their files remain available. The original manifest records the earlier presentation and source-document versions; the amendment and revision manifest explain the change. The generator remains `scripts/paper2/build_comment4_validation.py`, with `--compact-existing` used for this conversion. Do not rerun sampling for this study.

Before distribution:

- Confirm voluntary reader participation, consent and applicable institutional requirements.
- Verify the compact Word layout, Japanese text search, Excel dropdowns, matching IDs and presence of all 15 reference files per reader. Confirm the four-hour limit and explain that unfinished items remain blank.
- Preserve the presentation revision manifest and distribute only each individual reader's folder. Keep the private key and model-containing manifest unopened until annotations and human reference are locked.

**Next step:** distribute the reviewed compact packages and collect independent responses. No separate calibration, new sample draw or new production API calls.
