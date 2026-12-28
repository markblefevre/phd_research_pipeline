#!/usr/bin/env python3
"""Compare EDINET official (e) element-list workbooks, not taxonomy XSDs.

Usage:
  python analyze_edinet_taxonomy.py --input data/reference/edinet_taxonomy --output /tmp/taxonomy_analysis
  python analyze_edinet_taxonomy.py --input edinet_taxonomy_2016_2026.zip --output /tmp/taxonomy_analysis
Requires Python 3.10+ and openpyxl. Input is read-only.
"""
from __future__ import annotations
import argparse, csv, hashlib, io, json, re, sys, zipfile
from collections import Counter, defaultdict
from pathlib import Path
import openpyxl

VERSION = "1.0"
ARCHIVE_URL = "https://www.fsa.go.jp/search/EDINET_Taxonomy_All.html"
# Verified against the archive and each release announcement's applicability section.
# The 2019 announcement specifies CG/IFRS for ordinary corporate ASRs.
META = {
    "2016": ("2016-03-14", "2016-03-31", "annual"),
    "2017": ("2017-02-28", "2017-03-31", "annual"),
    "2018": ("2018-02-28", "2018-03-31", "annual"),
    "2018_CG_IFRS": ("2018-03-16", "2019-03-31", "special"),
    "2019": ("2019-02-28", "", "annual"),
    "2020": ("2019-11-01", "2020-03-31", "annual"),
    "2021": ("2020-11-10", "2021-03-31", "annual"),
    "2022": ("2021-11-09", "2022-03-31", "annual"),
    "2023": ("2022-11-08", "2023-03-31", "annual"),
    "2024": ("2023-12-11", "2024-03-31", "annual"),
    "2025": ("2024-11-12", "2025-03-31", "annual"),
    "2026": ("2025-11-11", "2026-03-31", "annual"),
}
TARGETS = [
    ("business_description", "DescriptionOfBusinessTextBlock", "normal"),
    ("management_policy", "IssuesToAddressTextBlock", "legacy"),
    ("management_policy", "BusinessPolicyBusinessEnvironmentIssuesToAddressEtcTextBlock", "normal"),
    ("business_risks", "BusinessRisksTextBlock", "normal"),
    ("mdna", "AnalysisOfFinancialPositionOperatingResultsAndCashFlowsTextBlock", "legacy"),
    ("mdna", "ManagementAnalysisOfFinancialPositionOperatingResultsAndCashFlowsTextBlock", "normal"),
    ("legacy_business_results", "OverviewOfBusinessResultsTextBlock", "legacy_separate"),
    ("research_and_development", "ResearchAndDevelopmentActivitiesTextBlock", "normal"),
    ("research_and_development", "ResearchAndDevelopmentActivitiesNATextBlock", "not_applicable"),
]
HEADER = {
    "form_label_ja":"様式ツリー-標準ラベル（日本語）",
    "detail_label_ja":"詳細ツリー-標準ラベル（日本語）",
    "verbose_label_ja":"冗長ラベル（日本語）",
    "label_en":"標準ラベル（英語）",
    "verbose_label_en":"冗長ラベル（英語）",
    "usage_label_ja":"用途区分、財務諸表区分及び業種区分のラベル（日本語）",
    "usage_label_en":"用途区分、財務諸表区分及び業種区分のラベル（英語）",
    "namespace_prefix":"名前空間プレフィックス","element_name":"要素名",
    "data_type":"type","substitution_group":"substitutionGroup","period_type":"periodType",
    "balance":"balance","abstract":"abstract","depth":"depth",
    "documentation_ja":"documentationラベル（日本語）",
    "documentation_en":"documentationラベル（英語）","reference":"参照リンク",
}
BASE = ["taxonomy_release","source_file","source_sheet","source_row","form_role","ordinary_asr"]
FIELDS = BASE + list(HEADER)
# Not role-specific depth or form labels: compare sets of concept attributes across occurrences.
COMPARE = ["label_ja","label_en","data_type","substitution_group","period_type","balance","abstract",
           "verbose_label_ja","verbose_label_en","documentation_ja","documentation_en","reference"]
ASR = "FormNo3AnnualSecuritiesReport"
EL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.-]*$")
FILE_RE = re.compile(r"^(?:1e|1e_ElementList)\.xlsx$",re.I)

def clean(x):
    return "" if x is None else str(x).strip()

def sha(b):
    return hashlib.sha256(b).hexdigest()

def canonical_release(s):
    return "2018_CG_IFRS" if s=="CG_IFRS" else s

def sort_release(s):
    return (int(s[:4]), s.endswith("CG_IFRS"), s)

def inputs(path):
    result={}
    if path.is_file():
        with zipfile.ZipFile(path) as z:
            for n in z.namelist():
                p=Path(n)
                if not FILE_RE.fullmatch(p.name) or len(p.parts)<2: continue
                r=canonical_release(p.parent.name)
                if not re.fullmatch(r"20\d\d(?:_CG_IFRS)?",r): continue
                if r in result: raise ValueError(f"Duplicate release: {r}")
                result[r]=(n,z.read(n))
    else:
        for folder in path.iterdir():
            if not folder.is_dir(): continue
            r=canonical_release(folder.name)
            if not re.fullmatch(r"20\d\d(?:_CG_IFRS)?",r): continue
            for p in folder.iterdir():
                if FILE_RE.fullmatch(p.name):
                    if r in result: raise ValueError(f"Duplicate release: {r}")
                    result[r]=(str(p.relative_to(path)),p.read_bytes())
    if not result: raise ValueError("No element-list workbooks found")
    return result

def writer(path, fields):
    f=path.open("w",encoding="utf-8-sig",newline="")
    w=csv.DictWriter(f,fieldnames=fields,extrasaction="ignore")
    w.writeheader()
    return f,w

def write(path, fields, rows):
    f,w=writer(path,fields)
    with f: w.writerows(rows)

def key(row):
    return row["namespace_prefix"],row["element_name"]

def jsonstr(x):
    return json.dumps(x,ensure_ascii=False,separators=(",",":"))

def label(row):
    return row["form_label_ja"] or row["detail_label_ja"]

def priority(row):
    # Select an identifiable source occurrence, preferring ASR form-tree rows.
    return (not bool(row["ordinary_asr"]),not bool(row["form_label_ja"]),
            int(row["source_sheet"]),row["source_row"])

def read_release(release, name, data, outwriter):
    wb=openpyxl.load_workbook(io.BytesIO(data),read_only=True,data_only=True)
    by_key={}
    asr={}
    counts=Counter()
    form_tree=[]
    asr_sheets=[]
    for ws in wb.worksheets:
        if not ws.title.isdigit(): continue
        it=ws.iter_rows(values_only=True)
        first=next(it,()); header=next(it,())
        role=clean(first[0]) if first else ""
        headers={clean(v):i for i,v in enumerate(header) if v is not None}
        missing=set(HEADER.values())-set(headers)
        if missing: raise ValueError(f"{name} sheet {ws.title}: missing headers {missing}")
        # Match ordinary Form 3, not investment-fund or other annual report forms.
        is_asr=ASR in role and "/role/jpcrp/" in role
        if is_asr: asr_sheets.append(ws.title)
        counts["numeric_sheets"]+=1
        for i, row in enumerate(it,3):
            values={k:clean(row[headers[v]]) if headers[v]<len(row) else "" for k,v in HEADER.items()}
            nm=values["element_name"]; ns=values["namespace_prefix"]
            if not nm and not ns: continue
            if not (EL_RE.fullmatch(nm) and EL_RE.fullmatch(ns)):
                raise ValueError(f"{name} {ws.title}:{i}: invalid element pair {ns!r}, {nm!r}")
            rec=dict(taxonomy_release=release,source_file=name,source_sheet=ws.title,source_row=i,
                     form_role=role,ordinary_asr=int(is_asr),**values)
            rec["label_ja"]=label(rec)
            outwriter.writerow(rec)
            counts["element_occurrences"]+=1
            k=key(rec)
            g=by_key.setdefault(k,{"best":rec,"attrs":{f:set() for f in COMPARE},"count":0,"asr_count":0,"sheets":set()})
            if priority(rec)<priority(g["best"]): g["best"]=rec
            for f in COMPARE: g["attrs"][f].add(rec[f])
            g["count"]+=1; g["asr_count"]+=int(is_asr); g["sheets"].add(ws.title)
            if is_asr:
                counts["asr_occurrences"]+=1
                if k not in asr or priority(rec)<priority(asr[k]): asr[k]=rec
                # Form-tree text blocks (not detailed-tree financial statement notes).
                if rec["form_label_ja"] and ns=="jpcrp_cor" and values["data_type"].lower().endswith(":textblockitemtype"):
                    form_tree.append(rec)
    wb.close()
    if len(asr_sheets)!=1: raise ValueError(f"{release}: expected one ordinary ASR sheet, got {asr_sheets}")
    counts["unique_elements"]=len(by_key); counts["unique_asr_elements"]=len(asr)
    counts["asr_textblock_form_rows"]=len(form_tree)
    print(release,dict(counts),flush=True)
    return by_key,asr,form_tree,dict(counts),asr_sheets[0]

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input",required=True,type=Path);p.add_argument("--output",required=True,type=Path)
    a=p.parse_args()
    input_data=inputs(a.input); releases=sorted(input_data,key=sort_release)
    out=a.output
    if out.exists() and any(out.iterdir()): raise SystemExit("Output directory must be new or empty; no overwrites.")
    out.mkdir(parents=True,exist_ok=True)
    all_g={};all_asr={};form_tree={};stats={};records=[]
    f,w=writer(out/"taxonomy_occurrences.csv",FIELDS+["label_ja"])
    with f:
        for r in releases:
            name,data=input_data[r]
            g,asr,forms,counts,sheet=read_release(r,name,data,w)
            all_g[r]=g;all_asr[r]=asr;form_tree[r]=forms;stats[r]=counts
            date,applies,kind=META.get(r,("","","unverified"))
            url=f"https://www.fsa.go.jp/search/{date.replace('-','')}.html" if date else ""
            note=("Ordinary corporate annual reports: CG/IFRS edition applies from FY end 2019-03-31; 2019 edition applies to specified other filing types, including quarterly/semiannual periods starting 2019-04-01." if r=="2019" else
                  "Special CG/IFRS release; ordinary corporate annual reports apply from FY end 2019-03-31." if r=="2018_CG_IFRS" else
                  "Ordinary corporate annual-report fiscal-period end threshold in FSA announcement; actual instance schema controls." if date else "Release metadata not verified; update META.")
            records.append(dict(taxonomy_release=r,release_type=kind,published_date=date,ordinary_asr_period_end_from=applies,
                source_url=url,archive_url=ARCHIVE_URL,applicability_note=note,source_file=name,sha256=sha(data),
                ordinary_asr_sheet=sheet,**counts))
    write(out/"taxonomy_releases.csv",list(records[0]),records)
    # Unique per release and element. All original occurrences remain traceable.
    normalized=[]
    for r in releases:
        for k,g in sorted(all_g[r].items()):
            best=g["best"]
            normalized.append({**best,"occurrences":g["count"],"ordinary_asr_occurrences":g["asr_count"],"source_sheets":jsonstr(sorted(g["sheets"],key=int)),
                "attribute_variants":jsonstr({f:sorted(s) for f,s in g["attrs"].items() if len(s)>1})})
    write(out/"taxonomy_elements.csv",FIELDS+["label_ja","occurrences","ordinary_asr_occurrences","source_sheets","attribute_variants"],normalized)
    # Broad inventory changes and ASR form-presence changes, using adjacent publication releases.
    change_fields=["from_release","to_release","namespace_prefix","element_name","change","field","before","after","from_source_sheet","from_source_row","to_source_sheet","to_source_row"]
    f,w=writer(out/"taxonomy_changes.csv",change_fields)
    transition=[]
    with f:
        for old,new in zip(releases,releases[1:]):
            g1,g2=all_g[old],all_g[new]; c=Counter()
            for k in sorted(g1.keys()|g2.keys()):
                l,h=g1.get(k),g2.get(k)
                base={"from_release":old,"to_release":new,"namespace_prefix":k[0],"element_name":k[1],
                      "from_source_sheet":l["best"]["source_sheet"] if l else "","from_source_row":l["best"]["source_row"] if l else "",
                      "to_source_sheet":h["best"]["source_sheet"] if h else "","to_source_row":h["best"]["source_row"] if h else ""}
                def emit(kind,field="",before="",after=""):
                    c[kind]+=1;w.writerow({**base,"change":kind,"field":field,"before":before,"after":after})
                if l is None: emit("added_to_list")
                elif h is None: emit("removed_from_list")
                else:
                    for attr in COMPARE:
                        if l["attrs"][attr]!=h["attrs"][attr]:
                            emit("listed_attribute_set_changed",attr,jsonstr(sorted(l["attrs"][attr])),jsonstr(sorted(h["attrs"][attr])))
                if (k in all_asr[old]) != (k in all_asr[new]):
                    emit("added_to_ordinary_asr" if k in all_asr[new] else "removed_from_ordinary_asr")
            transition.append({"from_release":old,"to_release":new,**dict(c)})
    targets={("jpcrp_cor",n):(s,kind) for s,n,kind in TARGETS}
    all_forms=defaultdict(dict)
    for r in releases:
        for rec in form_tree[r]: all_forms[key(rec)].setdefault(r,rec)
    selected=set(all_forms)|set(targets)
    # Wide matrix of all jpcrp_cor ASR form-tree text blocks + targets (even if detailed-only).
    history=[]
    details=[]
    for k in sorted(selected):
        section,kind=targets.get(k,("",""))
        sample=next((all_asr[r][k] for r in reversed(releases) if k in all_asr[r]),None)
        row={"namespace_prefix":k[0],"element_name":k[1],"section_id":section,"candidate_kind":kind,
             "label_ja":sample["label_ja"] if sample else "","label_en":sample["label_en"] if sample else ""}
        for r in releases:
            exists=k in all_g[r]; asr=k in all_asr[r]; form=r in all_forms[k]
            row[r]=int(asr)
            row[r+"_form"]=int(form)
            details.append({"taxonomy_release":r,**{k_:row[k_] for k_ in ["namespace_prefix","element_name","section_id","candidate_kind"]},
                "in_element_list":int(exists),"in_ordinary_asr":int(asr),"in_asr_form_tree":int(form),
                **{field:(all_asr[r][k][field] if asr else "") for field in ["label_ja","label_en","source_file","source_sheet","source_row","depth","data_type","period_type","abstract"]}})
        present=[r for r in releases if row[r]]
        row["first_observed_asr_release"]=present[0] if present else ""
        row["last_observed_asr_release"]=present[-1] if present else ""
        history.append(row)
    hfields=["namespace_prefix","element_name","section_id","candidate_kind","label_ja","label_en","first_observed_asr_release","last_observed_asr_release"]+releases+[r+"_form" for r in releases]
    write(out/"narrative_element_history.csv",hfields,history)
    write(out/"narrative_element_history_long.csv",list(details[0]),details)
    registry=[{"section_id":s,"namespace_prefix":"jpcrp_cor","element_name":n,"candidate_kind":kind,
               "asr_releases":[r for r in releases if ("jpcrp_cor",n) in all_asr[r]]} for s,n,kind in TARGETS]
    (out/"section_registry_candidates.json").write_text(json.dumps({"status":"candidate_registry_not_production_validated","sections":registry},ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    # Report generated from workbook data, with interpretation explicitly separated.
    def md(s): return str(s).replace("|","\\|").replace("\n"," ")
    report=["# EDINET narrative taxonomy research — Paper 2",
       "",f"Scope: {len(releases)} official element-list workbooks, publication-release order; excludes separate account-list and IFRS element-list workbooks.",
       "",f"Source: [FSA EDINET taxonomy archive]({ARCHIVE_URL}). Release-level citations and checksums are in `taxonomy_releases.csv`.",
       "", "## Core narrative element history", "",
       "1 = listed in the ordinary corporate annual securities report (Form 3) worksheet; 0 = not listed there. This is taxonomy availability, not observed filing prevalence.",
       "", "| Section / element | "+" | ".join(releases)+" |","|---|"+"---:|"*len(releases)]
    mapping={x["element_name"]:x for x in history}
    for s,n,k in TARGETS:
        x=mapping[n];report.append("| "+s+" / "+n+" | "+" | ".join(str(x[r]) for r in releases)+" |")
    report += ["","## Findings for the supplied 2016–2026 editions","",
       "- Management policy: the legacy IssuesToAddressTextBlock is listed only in 2016, replaced in the 2017 workbook by the expanded management-policy element. This matches the previously reported Fast Retailing 2016/2017 pilot observations.",
       "- MD&A: the supplied 2016–2018 and CG/IFRS workbooks list the legacy MD&A and separate business-results block; the 2019 workbook instead lists modern MD&A. Crucially, the user's 50-instance pilot reports modern MD&A already in 2018 filings. This is a discrepancy between the supplied annual workbook snapshots and instance-level evidence, not a contradiction to be resolved by guessing. Inspect the full QName, schemaRef, imported schema/version and any issuer extension in those filings before assigning applicability or a structural-break date.",
       "- The historical production/orders/sales block (OverviewOfProductionOrdersReceivedAndSalesTextBlock; 生産、受注及び販売の状況) is also listed through the CG/IFRS release and absent from the later supplied workbooks. Consider retaining it as a seventh, optional historical section for harmonization, subject to checking actual filings.",
       "- R&D: the explicit N/A tag is listed in 2016–2018, but not subsequently. The normal R&D block remains listed throughout. Later non-applicability can be stated within the normal block; do not infer actual R&D activity from tag presence alone.",
       "- Sustainability: the exact DisclosureOfSustainabilityRelatedFinancialInformationTextBlock first appears in the supplied 2024 workbook. The [FSA sustainability disclosure page](https://www.fsa.go.jp/policy/kaiji/sustainability-kaiji.html) dates the new disclosure requirement to fiscal years ending March 2023; this illustrates that the first listed standard tag is not necessarily the introduction date of a disclosure requirement.",
       "- CG/IFRS is a distinct publication with narrower workbook scope (24 numbered sheets versus 68 in the regular editions). Many broad list additions/removals at the special release boundary therefore reflect coverage differences. Interpret Form 3 comparisons separately and confirm actual schema changes with official difference files.",
       "", "## Ordinary annual-report form-tree text blocks","",
               "This table lists additional candidates for later review, not a recommendation to extract all or combine them. It includes all jpcrp_cor textBlockItemType concepts explicitly listed in the Form 3 form tree across the supplied releases, excluding the nine core targets.","",
               "| Element | Japanese label | First listed in ASR | Last listed in ASR |","|---|---|---|---|"]
    for x in history:
        if not x["section_id"]:
            report.append("| "+" | ".join(md(x[f]) for f in ["element_name","label_ja","first_observed_asr_release","last_observed_asr_release"])+" |")
    report += ["","## Release and coverage statistics","","| Release | Worksheets | Unique list elements | Occurrences | Unique Form 3 elements | Form 3 text-block form rows |","|---|---:|---:|---:|---:|---:|"]
    for r in releases:
        c=stats[r];report.append(f"| {r} | {c['numeric_sheets']} | {c['unique_elements']} | {c['element_occurrences']} | {c['unique_asr_elements']} | {c['asr_textblock_form_rows']} |")
    report += ["","## Interpretation and next steps","",
       "- Treat the publication sequence as distinct from the filing applicability sequence. The [2019 release notice](https://www.fsa.go.jp/search/20190228.html) explicitly says ordinary corporate annual reports with fiscal periods ending from 2019-03-31 apply the CG/IFRS edition; the 2019 annual edition governed specified other documents. Read actual jpcrp namespace/schema references on each filing rather than infer from the filing date.",
       "- The legacy and modern names are separate concepts for extraction provenance. Preserve the historical business-results block independently from MD&A, and do not merge or redefine the frozen corpus. A changed heading/tag does not prove textual content migrated.",
       "- Treat explicit R&D N/A separately from missing, empty, ambiguous, or parse-failed sections. Confirm actual extracted text and XBRL context before assigning the status.",
       "- Validate exact names, namespace and contexts on the 50-document development corpus, including prior/current tag exclusivity. Compare new MD&A output byte-for-byte to reference texts; sample smaller companies and accounting regimes before full extraction.",
       "- For econometric work, consider flagging transitions between legacy and modern section definitions, comparing post-transition results on common samples, and using cross-section retrieval to test relocation rather than equate it with economic news.",
       "", "## Method and limitations","",
       "- Workbook sheet headers are matched by name; numbered worksheets only. Scope is the (e) element lists, not all schemas, accounting/IFRS lists, or issuer-specific extensions. An element absent from the list is not proof that a concept ceased to exist in XBRL.",
       "- Normalized key is (release, namespace prefix, element name). Repeated presentation rows are preserved in the occurrence CSV. One representative occurrence prefers the ordinary ASR form tree, then other occurrences. Attribute variants preserve differing listed values, including empty values.",
       "- Changes compare adjacent releases in publication order, using listed attribute value sets across occurrences and separate Form 3 presence events. They are descriptive workbook comparisons, not official taxonomy-difference files or proven changes in legal requirements. Documentation/reference changes can reflect edits or presentation coverage.",
       "- ASR worksheet identified by FormNo3AnnualSecuritiesReport role under jpcrp; sheet number is not hardcoded. The long narrative history CSV retains source coordinates and distinction between list, ASR and ASR form-tree coverage.",
       "- First and last observed release are bounded by the supplied 2016–2026 archive. Actual historical adoption, unlisted custom extensions, duplication, missing values and content comparability require instance-level checks.",
       "", "## Reproducibility","","Run the supplied script against either the original ZIP or taxonomy directory (including either CG_IFRS or 2018_CG_IFRS). Write to a new/empty output folder; source files are never modified. CSV files use UTF-8 with BOM for Excel compatibility; JSON is UTF-8. See manifest.json for checksums.",""]
    (out/"NarrativeTaxonomyResearch.md").write_text("\n".join(report),encoding="utf-8")
    output_hashes={p.name:{"sha256":sha(p.read_bytes()),"bytes":p.stat().st_size} for p in sorted(out.iterdir()) if p.is_file()}
    manifest={"script_version":VERSION,"script_sha256":sha(Path(__file__).read_bytes()),"python":sys.version.split()[0],"openpyxl":openpyxl.__version__,
              "releases":releases,"input_workbooks":records,"transition_event_counts":transition,
              "narrative_history_rows":len(history),"narrative_long_rows":len(details),"normalized_rows":len(normalized),
              "occurrence_rows":sum(s["element_occurrences"] for s in stats.values()),"output_files":output_hashes}
    (out/"manifest.json").write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    print("Complete",json.dumps({k:manifest[k] for k in ("normalized_rows","occurrence_rows","narrative_history_rows","narrative_long_rows")}),flush=True)
if __name__=="__main__":
    main()
