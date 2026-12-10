#!/usr/bin/env python3
"""Paper 2, Comment 4: generate compact blinded validation email packages.

Run from repository root, after freezing the protocol. No API calls, no
recursive source search, no production writes. Requires pandas, python-docx,
openpyxl and the existing Stage 9 and Stage 6E helpers.
Use --compact-existing to reformat existing legacy reader packages without
resampling or accessing the private answer key.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.metadata
import json
import math
import unicodedata
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from docx import Document
from docx.enum.text import WD_COLOR_INDEX
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.worksheet.datavalidation import DataValidation

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / 'data/interim/paper2'
STAGE9 = BASE / 'regressions/stage9/regression_dataset.csv'
SENTENCES = BASE / 'alignment/disclosure_change_5way_v1/collected_repaired_prompt_v2/disclosure_change_5way_sentences.csv'
SPLITTER = ROOT / 'scripts/paper2/build_stage6e_pair_batches.py'
GUIDE = ROOT / 'advisor_feedback/Comment4AnnotationGuide_JP.md'
PROTOCOL = ROOT / 'advisor_feedback/Comment4AnnotationProtocol.md'
PROMPT = ROOT / 'configs/paper2/prompts/disclosure_change_pair_classifier_5way_v2.md'
OUTPUT = BASE / 'validation/comment4'
EXPECTED_DATA = '3119bef5e16e042422f7133fea3ae0ab6530bb6cd3f2d54429e64516de30344c'
EXPECTED_SAMPLE = 'df11c2d813d1e8390c2e7a7f9742241c5a750706a56325d38d1a2e508485332c'
EXPECTED_PROMPT = 'dda8bc260b7c2054ccf4e5822e78e7509d43379dd3d7d964edaa8ff08adc319f'
FULL = {'unchanged':523131,'revised':1451245,'new_candidate':227437,'non_substantive':1261976,'uncertain':200}
PRIMARY = {'unchanged':376202,'revised':1034378,'new_candidate':185248,'non_substantive':883623,'uncertain':163}
LABELS = {'non_substantive':'具体的情報なし','unchanged':'内容に変更なし','revised':'内容に変更あり','new_candidate':'新しい内容','uncertain':'判断困難'}
STRATA = tuple(k for k in LABELS if k != 'uncertain')
READERS = ('R01','R02','R03')  # R01/R02 native readers; R03 researcher
M_DRAW = 15
SEED = 20261210
MIN_CHARS = 12
FONT = 'Yu Gothic'
FIELDS = ['prev_docID','curr_docID','current_sentence_index','current_sentence','label','regression_group','confidence','prior_index_used','reason','top1_prior_index','top2_prior_index','top3_prior_index']
REFERENCE = ('Use the agreed label if R01 and R02 both respond and agree. If both respond and disagree, use R03 only if its independently recorded label matches one of them. Otherwise unresolved. If either native response is missing, unresolved. Human uncertain is a valid label, blank is missing. Preserve all ratings; lock reference before joining model labels. Report unresolved/missing explicitly, with bounds or sensitivity for population agreement; do not silently drop them.')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for buf in iter(lambda: f.read(8*1024*1024), b''):
            h.update(buf)
    return h.hexdigest()


def source_path(value):
    p = Path(value)
    return p if p.is_absolute() else ROOT / p


def load_frame():
    sys.path.insert(0, str(ROOT))
    from src.mdna_analysis.stage9 import is_true
    print('Verifying frozen Stage 9 dataset...', flush=True)
    require(digest(STAGE9) == EXPECTED_DATA, 'Frozen Stage 9 hash mismatch')
    cols = ['curr_docID','prev_docID','edinetCode','fiscalYear','industry_s17','industry_s33','baseline_eligible','prev_outputPath','curr_outputPath']
    raw = pd.read_csv(STAGE9, usecols=cols, dtype={'curr_docID':str,'prev_docID':str,'edinetCode':str}, low_memory=False)
    d = raw.loc[is_true(raw.baseline_eligible)].copy()
    require(len(raw)==33046 and raw.curr_docID.is_unique and raw.curr_docID.notna().all(), 'Unexpected Stage 9 population')
    require(not d[cols].isna().any().any() and d.curr_docID.is_unique, 'Missing or duplicate baseline data')
    require((len(d),d.edinetCode.nunique(),d.fiscalYear.nunique(),d.industry_s17.nunique(),d.industry_s33.nunique()) == (22266,4103,10,17,33), 'Baseline sample dimensions mismatch')
    sample_hash = hashlib.sha256('\n'.join(sorted(d.curr_docID)).encode()).hexdigest()
    require(sample_hash == EXPECTED_SAMPLE, 'Baseline sample hash mismatch')
    return raw, d.set_index('curr_docID', drop=False)


def scan_classification(all_ids, baseline_ids, selected_ids):
    """One chunked parse, retaining complete classification rows only for drawn pairs."""
    print('Scanning production sentence CSV (read-only)...', flush=True)
    full_counts, base_counts = Counter(), Counter()
    full_ids, base_ids = set(), set()
    pieces = []
    n = 0
    for c in pd.read_csv(SENTENCES, usecols=FIELDS, dtype=str, keep_default_na=False, chunksize=200000):
        require(c.curr_docID.ne('').all() and c.label.isin(FULL).all(), 'Missing ID or unknown classification label')
        full_counts.update(c.label)
        full_ids.update(c.curr_docID)
        b = c.loc[c.curr_docID.isin(baseline_ids)]
        base_counts.update(b.label)
        base_ids.update(b.curr_docID)
        chosen = b.loc[b.curr_docID.isin(selected_ids)]
        if not chosen.empty:
            pieces.append(chosen.copy())
        n += len(c)
        print(f'  {n:,} sentences read', flush=True)
    require(dict(full_counts)==FULL and dict(base_counts)==PRIMARY, 'Production population counts mismatch')
    require(full_ids==all_ids and base_ids==baseline_ids, 'Production filing population mismatch')
    require(bool(pieces), 'No classifications found for selected filings')
    rows = pd.concat(pieces, ignore_index=True)
    require(set(rows.curr_docID)==selected_ids, 'Selected filing missing from classification')
    require(rows.current_sentence_index.str.fullmatch(r'\d+').all(), 'Invalid production sentence index')
    rows.current_sentence_index = rows.current_sentence_index.astype(int)
    require(not rows.duplicated(['curr_docID','current_sentence_index']).any(), 'Duplicate production sentence index')
    return rows


def reconstruct_and_sample(frame, rows, ids, rng):
    sys.path.insert(0, str(ROOT/'scripts/paper2'))
    from build_stage6e_validation_sample import load_production_splitter
    split, normalize = load_production_splitter(SPLITTER)
    groups, key, filing_records = [], [], []
    for i, curr in enumerate(ids, 1):
        f = frame.loc[curr]
        prev = str(f.prev_docID)
        paths = {k:source_path(str(f[f'{k}_outputPath'])) for k in ('prev','curr')}
        for k, p in paths.items():
            require(p.is_file() and p.stem == str(f[f'{k}_docID']), f'Source path missing or mismatched for selected filing {curr}: {p}')
        texts = {k:p.read_text(encoding='utf-8-sig') for k,p in paths.items()}
        seqs = {k:split(t,min_chars=MIN_CHARS) for k,t in texts.items()}
        require(bool(seqs['prev']) and bool(seqs['curr']), f'Empty split text in {curr}')
        group_rows = rows.loc[rows.curr_docID.eq(curr)].sort_values('current_sentence_index')
        require(group_rows.prev_docID.eq(prev).all(), f'Prior ID mismatch in {curr}')
        require(group_rows.current_sentence_index.tolist()==list(range(len(seqs['curr']))), f'Full sentence index/count mismatch in {curr}')
        for row in group_rows.itertuples(index=False):
            expected = seqs['curr'][row.current_sentence_index]
            require(expected==row.current_sentence, f'Exact sentence mismatch: {curr} C{row.current_sentence_index}; investigate, do not redraw')
        counts = Counter(group_rows.label)
        targets=[]
        for label in STRATA:
            sub=group_rows.loc[group_rows.label.eq(label)]
            if sub.empty:
                continue
            r=sub.iloc[rng.randrange(len(sub))].to_dict()
            r.update(group_id=f'G{i:02d}', stratum_size=len(sub), filing_probability=M_DRAW/len(frame), conditional_sentence_probability=1/len(sub), inclusion_probability=M_DRAW/len(frame)/len(sub), weight=len(frame)*len(sub)/M_DRAW)
            targets.append(r)
        rng.shuffle(targets)
        require(bool(targets), f'No principal category in {curr}; investigate, do not redraw')
        for r in targets:
            r['item_id']=f'Q{len(key)+1:03d}'
            key.append(r)
        # Reader materials receive only explicit public text/index/ID fields.
        groups.append({'group_id':f'G{i:02d}', 'prior':seqs['prev'], 'current':seqs['curr'], 'raw_prior':texts['prev'], 'raw_current':texts['curr'], 'targets':[{'item_id':r['item_id'],'index':int(r['current_sentence_index'])} for r in targets]})
        filing_records.append({'group_id':f'G{i:02d}','curr_docID':curr,'prev_docID':prev,'edinetCode':str(f.edinetCode),'fiscalYear':str(f.fiscalYear),'industry_s17':str(f.industry_s17),'prev_path':str(f.prev_outputPath),'curr_path':str(f.curr_outputPath),'prev_sha256':digest(paths['prev']),'curr_sha256':digest(paths['curr']),'prior_sentence_count':len(seqs['prev']),'current_sentence_count':len(seqs['curr']),**{f'n_{k}':counts[k] for k in LABELS}})
    require(len({r['item_id'] for r in key})==len(key) and len(key)<=M_DRAW*4, 'Invalid target count')
    return groups, key, filing_records


def japanese_doc(title):
    d=Document()
    d.core_properties.title=title
    d.core_properties.author='Research materials'
    d.core_properties.subject=''
    d.core_properties.keywords=''
    section=d.sections[0]
    section.page_width=Cm(21); section.page_height=Cm(29.7)
    section.top_margin=Cm(1.8); section.bottom_margin=Cm(1.8)
    section.left_margin=Cm(2); section.right_margin=Cm(2)
    for name in ['Normal','Title','Heading 1','Heading 2','Heading 3','List Bullet','List Number']:
        s=d.styles[name]; s.font.name=FONT
        s._element.get_or_add_rPr().rFonts.set(qn('w:eastAsia'),FONT)
    s=d.styles['Normal']; s.font.size=Pt(10.5)
    s.paragraph_format.space_after=Pt(3); s.paragraph_format.line_spacing=1.15
    footer=section.footer.paragraphs[0]
    footer.alignment=2
    field=OxmlElement('w:fldSimple'); field.set(qn('w:instr'),'PAGE'); footer._p.append(field)
    return d


def rich(p,text):
    for j, part in enumerate(re.split(r'\*\*(.*?)\*\*',text)):
        if part:
            p.add_run(part).bold=bool(j%2)


def guide_doc(path):
    d=japanese_doc('企業の年次報告書の文章比較 — 説明資料')
    lines=GUIDE.read_text(encoding='utf-8').splitlines()
    i=0
    while i<len(lines):
        line=lines[i].strip(); i+=1
        if not line: continue
        if line.startswith('|'):
            table_lines=[line]
            while i<len(lines) and lines[i].strip().startswith('|'):
                table_lines.append(lines[i].strip()); i+=1
            cells=[[x.strip() for x in x.strip('|').split('|')] for x in table_lines]
            cells=[r for r in cells if not all(re.fullmatch(r'[:\- ]+',x) for x in r)]
            t=d.add_table(rows=0,cols=len(cells[0])); t.style='Table Grid'
            for j,row in enumerate(cells):
                for cell,value in zip(t.add_row().cells,row):
                    rich(cell.paragraphs[0],value)
                    if j==0:
                        for run in cell.paragraphs[0].runs: run.bold=True
            continue
        if line.startswith('# '): d.add_heading(line[2:],0)
        elif line.startswith('## '): d.add_heading(line[3:],1)
        elif line.startswith('### '): d.add_heading(line[4:],2)
        elif line.startswith('- '): rich(d.add_paragraph(style='List Bullet'),line[2:])
        elif re.match(r'^\d+\. ',line): rich(d.add_paragraph(),line)
        else: rich(d.add_paragraph(),line.replace('（独立評価用・案）','（独立評価用）'))
    d.save(path)


GROUP_HEAD = re.compile(r'^(G\d{2}) — (判定対象|前年度（文番号付き）|当年度（文番号付き）|前年度（原文全文）|当年度（原文全文）)$')
QUESTION = re.compile(r'^(Q\d{3})（当年度 C(\d+)）$')


def parse_materials(path):
    groups = []
    g = None
    section = None
    for p in Document(path).paragraphs:
        text = p.text
        head = GROUP_HEAD.fullmatch(text) if p.style.name == 'Heading 1' else None
        if head:
            group_id, section = head.groups()
            if section == '判定対象':
                g = {'group_id': group_id, 'targets': [], 'prior': [], 'current': [], 'raw_prior': [], 'raw_current': []}
                groups.append(g)
            require(g is not None and g['group_id'] == group_id, f'Unexpected group heading: {path.name}')
            continue
        if g is None:
            continue
        if section == '判定対象' and p.style.name == 'Heading 2':
            m = QUESTION.fullmatch(text)
            require(m is not None, 'Unexpected question heading')
            g['targets'].append({'item_id': m[1], 'index': int(m[2]), 'context': []})
        elif section == '判定対象' and text.startswith('C'):
            m = re.fullmatch(r'C(\d+)  (.*)', text, re.S)
            require(m is not None and g['targets'], 'Invalid question context')
            g['targets'][-1]['context'].append((int(m[1]), m[2]))
        elif section in ('前年度（文番号付き）', '当年度（文番号付き）'):
            prior = section.startswith('前')
            key = 'prior' if prior else 'current'
            pattern = r'P(\d+)  (.*)' if prior else r'C(\d+)  (?:Q\d{3}  )?(.*)'
            m = re.fullmatch(pattern, text, re.S)
            require(m is not None and int(m[1]) == len(g[key]), f'Invalid indexed text in {g["group_id"]}')
            g[key].append(m[2])
        elif section in ('前年度（原文全文）', '当年度（原文全文）'):
            # Page-break-only paragraphs were added between filing groups.
            if p._p.xpath('.//w:br[@w:type="page"]') and not text.strip():
                continue
            g['raw_prior' if section.startswith('前') else 'raw_current'].append(text)
    require(len(groups) == 15 and len({g['group_id'] for g in groups}) == 15, 'Expected 15 distinct filing groups')
    ids = []
    for g in groups:
        require(all(g[k] for k in ('prior','current','raw_prior','raw_current')), 'Incomplete source material')
        for t in g['targets']:
            ids.append(t['item_id'])
            ix = t['index']
            require(0 <= ix < len(g['current']), 'Target index out of range')
            expected = [(j, g['current'][j]) for j in range(max(0,ix-2),min(len(g['current']),ix+3))]
            require(t['context'] == expected, 'Target context differs from indexed current text')
    require(len(ids) == 60 and len(set(ids)) == 60, 'Expected 60 distinct questions')
    return groups


def ngrams(text):
    # Independent, label-free lexical matching; no production retrieval input.
    text = unicodedata.normalize('NFKC', text).lower()
    text = ''.join(c for c in text if c.isalnum())
    return Counter(text[i:i+2] for i in range(len(text)-1))


def search_candidates(prior, targets):
    bags = [ngrams(s) for s in prior]
    df = Counter(k for b in bags for k in b)
    weights = {k: math.log((1+len(bags))/(1+n))+1 for k,n in df.items()}
    def vec(b):
        return {k:(1+math.log(n))*weights[k] for k,n in b.items() if k in weights}
    vs = [vec(b) for b in bags]
    norms = [math.sqrt(sum(v*v for v in b.values())) for b in vs]
    result = []
    for text in targets:
        q = vec(ngrams(text)); norm = math.sqrt(sum(v*v for v in q.values()))
        scores = [(sum(v*b.get(k,0) for k,v in q.items())/(norm*n) if norm and n else 0, i) for i,(b,n) in enumerate(zip(vs,norms))]
        # Return candidates in original document order, not similarity rank.
        result.append(sorted(i for s,i in sorted(scores, key=lambda x:(-x[0],x[1]))[:3] if s>0))
    return result


def raw_lines(value):
    return value.splitlines() if isinstance(value, str) else value


def write_reference(path, g):
    parts = [g['group_id']+' — 参照資料', '前年度（文番号付き）']
    parts += [f'P{i}  {t}' for i,t in enumerate(g['prior'])]
    parts += ['', '当年度（文番号付き）']
    parts += [f'C{i}  {t}' for i,t in enumerate(g['current'])]
    parts += ['', '前年度（原文全文）', *raw_lines(g['raw_prior']), '', '当年度（原文全文）', *raw_lines(g['raw_current'])]
    path.write_text('\n'.join(parts)+'\n', encoding='utf-8-sig')


def compact_doc(path, groups):
    d = japanese_doc('文章比較 — 判定用資料（簡易版）')
    d.styles['Normal'].paragraph_format.space_after = Pt(2)
    d.add_heading('文章比較 — 判定用資料',0)
    d.add_paragraph('太字・黄色の当年度の文を判定し、Excelの同じ問題番号に回答してください。前年度の参考候補は、文字の一致を手がかりに機械的に選んだものです。正しい対応箇所とは限りません。候補にない箇所も確認してください。')
    d.add_paragraph('参照資料フォルダ（Reference）にグループごとの全文があります。Wordまたはテキストエディタで開き、Ctrl+F（MacではCommand+F）で検索できます。対応箇所が十分に確認できないときは、無理に新しい内容とせず「判断困難」を選んでください。')
    for i,g in enumerate(groups):
        if i: d.add_page_break()
        d.add_heading(g['group_id']+' — 判定対象',1)
        d.add_paragraph('全文参照：Reference/'+g['group_id']+'.txt')
        candidates = search_candidates(g['prior'], [g['current'][t['index']] for t in g['targets']])
        for t, inds in zip(g['targets'], candidates):
            ix = t['index']
            d.add_heading(t['item_id']+f'（当年度 C{ix}）',2)
            for j in range(max(0,ix-1),min(len(g['current']),ix+2)):
                text = g['current'][j]
                p = d.add_paragraph(); p.add_run(f'C{j}  ').bold=True
                r = p.add_run(text)
                if j==ix: r.bold=True; r.font.highlight_color=WD_COLOR_INDEX.YELLOW
            p = d.add_paragraph(); p.add_run('前年度の参考候補（文書順・正解ではありません）').bold=True
            if not inds: d.add_paragraph('候補なし。全文を参照してください。')
            for j in inds:
                p=d.add_paragraph(); p.add_run(f'P{j}  ').bold=True; p.add_run(g['prior'][j])
    d.save(path)
    heads=[p.text.split('（')[0] for p in Document(path).paragraphs if p.style.name=='Heading 2']
    require(heads==[t['item_id'] for g in groups for t in g['targets']], 'Compact question order mismatch')


def compact_guide(source, target):
    d=Document(source)
    n=0
    for p in d.paragraphs:
        if p.text.startswith('お送りするWordの資料には、'):
            p.text='判定用のWord資料には、グループごとに当年度の対象文とその前後の文章、前年度の参考候補が記載されています。色や太字で示した判定対象の文を読み、同じ問題番号のExcelの回答欄に分類を入力してください。Referenceフォルダにはグループごとの前年度・当年度の全文があります。'; n+=1
        elif p.text.startswith('3. 具体的な内容がある場合は、'):
            p.text='3. 具体的な内容がある場合は、前年度の参考候補を確認してください。候補は文字の一致を手がかりに選んだもので、正しい対応箇所とは限りません。必要に応じてReferenceフォルダの該当グループの全文をWordまたはテキストエディタで開き、Ctrl+F（MacではCommand+F）で検索してください。新しい内容と判断する前には、候補以外の関連箇所も確認してください。十分に確認できなければ「判断困難」を選んでください。'; n+=1
    require(n==2,'Guide format changed; inspect without opening answer key')
    d.save(target)


def verify_workbook(path, reader, groups):
    w=load_workbook(path, read_only=True)
    try:
        require(w.sheetnames==['回答'], 'Unexpected workbook sheets')
        s=w['回答']; require(s['B1'].value==reader,'Reader ID mismatch')
        require(s['B2'].value is None, 'Workbook already has elapsed time; stop')
        rows=list(s.iter_rows(min_row=5,values_only=True))
        require([(r[0],r[1]) for r in rows]==[(g['group_id'],t['item_id']) for g in groups for t in g['targets']], 'Workbook question mismatch')
        require(all(all(v is None for v in r[2:5]) for r in rows),'Workbook already contains annotations; stop')
    finally: w.close()


def compact_existing():
    SOURCE = OUTPUT / "reader_package"
    DEST = OUTPUT / "reader_package_compact"
    require(not DEST.exists(), f'Output already exists: {DEST}')
    # Source of this revision is only the previously distributed-format blind files.
    os.umask(0o077)
    stage=Path(tempfile.mkdtemp(prefix='.compact_',dir=OUTPUT))
    canonical=None; source_hashes={}
    try:
        for reader in READERS:
            print('Repackaging',reader,flush=True)
            src=SOURCE/reader; out=stage/reader; out.mkdir(); (out/'Reference').mkdir()
            groups=parse_materials(src/'AnnotationMaterials_JP.docx')
            by_group={g['group_id']:g for g in groups}
            if canonical is None: canonical=by_group
            else: require(by_group==canonical,'Readers have different underlying source material')
            verify_workbook(src/'AnnotationResponses.xlsx',reader,groups)
            for f in ('AnnotationMaterials_JP.docx','AnnotationGuide_JP.docx','AnnotationResponses.xlsx'):
                source_hashes[f'{reader}/{f}']=digest(src/f)
            compact_guide(src/'AnnotationGuide_JP.docx',out/'AnnotationGuide_JP.docx')
            compact_doc(out/'AnnotationMaterials_JP.docx',groups)
            shutil.copy2(src/'AnnotationResponses.xlsx',out/'AnnotationResponses.xlsx')
            require(digest(src/'AnnotationResponses.xlsx')==digest(out/'AnnotationResponses.xlsx'),'Workbook changed')
            for g in groups: write_reference(out/'Reference'/f'{g["group_id"]}.txt',g)
        files={str(p.relative_to(stage)):digest(p) for p in sorted(stage.rglob('*')) if p.is_file()}
        manifest={'created_utc':datetime.now(timezone.utc).isoformat(),'revision':'compact presentation only; no redraw; independent character-bigram TF-IDF cosine search aids, top three nonzero matches in document order; no production retrieval or labels accessed','source_reader_package_sha256':source_hashes,'compact_reader_package_sha256':files,'script_sha256':digest(Path(__file__)),'readers':list(READERS),'filings':15,'questions':60,'original_package_preserved':True,'response_workbooks_byte_identical':True,'complete_reference_text':'indexed prior/current and original text copied from blinded Word materials; UTF-8 BOM text files','question_context':'one neighboring sentence on either side in compact view; full context in Reference','search_assistance_limitation':'lexical candidates may anchor human judgments; not independent retrieval evaluation; document this change before annotation'}
        (stage/'presentation_revision_manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        require(not DEST.exists(),'Output appeared during generation')
        stage.rename(DEST)
    finally:
        if stage.exists(): shutil.rmtree(stage)
    print('Complete: 15 filing pairs, 60 unchanged questions per reader.')
    print('Original reader packages and private artifacts unchanged.')
    print('Distribute only individual reader folders under:',DEST)
    print('Review compact Word page count and search usability before sending.')




def workbook(path, reader, groups):
    w=Workbook(); s=w.active; s.title='回答'
    w.properties.creator='Research materials'; w.properties.title='文章比較 — 回答'
    s.append(['参加者番号',reader]); s.append(['作業時間（分）',None])
    s.append(['約4時間以内で終了してください。未回答は空欄のまま、判断困難には理由を記入してください。'])
    s.merge_cells('A3:E3'); s.row_dimensions[3].height=30
    s.append(['グループ','問題番号','分類','前年度の文番号','備考'])
    for g in groups:
        for t in g['targets']:
            s.append([g['group_id'],t['item_id'],None,None,None])
    last=s.max_row
    for cell in s[4]:
        cell.fill=PatternFill('solid',fgColor='26465B'); cell.font=Font(name=FONT,bold=True,color='FFFFFF',size=11)
        cell.alignment=Alignment(vertical='center')
    s.row_dimensions[4].height=24
    for row in s.iter_rows(min_row=5,max_row=last):
        s.row_dimensions[row[0].row].height=30
        for cell in row:
            cell.font=Font(name=FONT,size=11,color='1E425A' if cell.column>=3 else '222222')
            cell.alignment=Alignment(vertical='center',wrap_text=True)
            if cell.column>=3: cell.fill=PatternFill('solid',fgColor='EDF5FA')
        row[3].number_format='@'; row[4].number_format='@'
    for col,width in {'A':14,'B':14,'C':23,'D':24,'E':48}.items(): s.column_dimensions[col].width=width
    s['A3'].alignment=Alignment(wrap_text=True,vertical='center')
    s['B2'].fill=PatternFill('solid',fgColor='EDF5FA')
    dv=DataValidation(type='list',formula1='"'+','.join(LABELS.values())+'"',allow_blank=True)
    dv.showErrorMessage=True; dv.errorStyle='stop'; dv.error='一覧から分類を選んでください。'; dv.showDropDown=False
    s.add_data_validation(dv); dv.add(f'C5:C{last}')
    s.freeze_panes='C5'; s.sheet_view.showGridLines=False
    w.save(path)
    # Reopen and assert no hidden sheets, no prefilled responses or unexpected IDs.
    check=load_workbook(path)
    require(check.sheetnames==['回答'] and check.active.sheet_state=='visible','Unexpected response workbook sheet')
    require([check.active.cell(i,2).value for i in range(5,last+1)]==[t['item_id'] for g in groups for t in g['targets']],'Workbook question ID mismatch')
    require(all(check.active.cell(i,j).value is None for i in range(5,last+1) for j in (3,4,5)),'Prefilled response detected')
    check.close()


def write_csv(path,records):
    with path.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(records[0])); w.writeheader(); w.writerows(records)


def git_commit():
    try: return subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
    except (OSError,subprocess.CalledProcessError): return None


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--confirm-protocol',action='store_true',help='Confirm fixed 15-filing design, seed, no exclusions, and native-first consensus rule in script; no redraw.')
    ap.add_argument('--compact-existing',action='store_true',help='Reformat existing blank legacy reader packages; no resampling or private reads.')
    args=ap.parse_args()
    if args.compact_existing:
        if args.confirm_protocol: ap.error('Choose --compact-existing OR --confirm-protocol, not both.')
        compact_existing()
        return
    if not args.confirm_protocol: ap.error('Read protocol and reference rule, then pass --confirm-protocol to freeze and draw.')
    for p in [STAGE9,SENTENCES,SPLITTER,GUIDE,PROTOCOL,PROMPT]: require(p.is_file(),f'Required source missing: {p}')
    require(hashlib.sha256(PROMPT.read_text(encoding='utf-8-sig').encode()).hexdigest()==EXPECTED_PROMPT,'Production prompt hash mismatch')
    readers=OUTPUT/'reader_package'; private=OUTPUT/'private'
    for dest in (readers,private):
        require(not dest.exists() or (dest.is_dir() and not any(dest.iterdir())),f'Output directory already contains files: {dest}; no overwrite or redraw')
    raw,frame=load_frame()
    rng=random.Random(SEED)
    ids=rng.sample(sorted(frame.index.tolist()), M_DRAW)
    rows=scan_classification(set(raw.curr_docID),set(frame.index),set(ids))
    print('Reconstructing and checking every current sentence in the selected filing pairs...',flush=True)
    groups,key,filings=reconstruct_and_sample(frame,rows,ids,rng)
    print('Fingerprinting sentence CSV for provenance (sequential read)...',flush=True)
    source_hash=digest(SENTENCES)
    OUTPUT.mkdir(parents=True,exist_ok=True)
    os.umask(0o077)
    stage=Path(tempfile.mkdtemp(prefix='.building_',dir=OUTPUT))
    try:
        rp=stage/'reader_package'; pr=stage/'private'; rp.mkdir(); pr.mkdir()
        orders={}
        for i,reader in enumerate(READERS):
            order=list(groups); random.Random(SEED+100+i).shuffle(order)
            orders[reader]=[g['group_id'] for g in order]
            folder=rp/reader; folder.mkdir()
            print(f'Generating blinded reader package {reader}...',flush=True)
            guide_doc(folder/'AnnotationGuide_JP.docx')
            compact_guide(folder/'AnnotationGuide_JP.docx',folder/'AnnotationGuide_JP.docx')
            compact_doc(folder/'AnnotationMaterials_JP.docx',order)
            (folder/'Reference').mkdir()
            for g in order:
                write_reference(folder/'Reference'/f'{g["group_id"]}.txt',g)
            workbook(folder/'AnnotationResponses.xlsx',reader,order)
            # Reopen both Word files and verify target headings in materials.
            Document(folder/'AnnotationGuide_JP.docx')
            d=Document(folder/'AnnotationMaterials_JP.docx')
            heads=[p.text.split('（')[0] for p in d.paragraphs if p.style.name=='Heading 2' and p.text.startswith('Q')]
            require(heads==[t['item_id'] for g in order for t in g['targets']], 'Materials question order mismatch')
        write_csv(pr/'validation_answer_key.csv',key)
        write_csv(pr/'validation_selected_filings.csv',filings)
        manifest={'created_utc':datetime.now(timezone.utc).isoformat(),'protocol_version':'0.3; frozen design decisions in this manifest','seed':SEED,'filing_draw_size':M_DRAW,'filing_population':len(frame),'sentence_population_excluding_model_uncertain':sum(PRIMARY[k] for k in STRATA),'realized_items':len(key),'realized_counts':dict(Counter(r['label'] for r in key)),'selected_filing_ids':ids,'reader_group_orders':orders,'reader_roles':{'R01':'native reader','R02':'native reader','R03':'researcher'},'reference_rule':REFERENCE,'calibration':'skipped; synthetic guide examples only','accessibility_exclusions':[],'sampling':'SRSWOR filings; one uniformly drawn sentence per available principal production label per filing; no replacement or redraw','inclusion_probability':'(15/22266)/N_fh','weight':'(22266/15)*N_fh','search':'Independent character-bigram TF-IDF cosine suggestions: top three nonzero matches in prior document order; no production retrieval hints or labels; complete original and indexed prior/current text in searchable Reference files. Possible anchoring bias.','max_minutes_per_reader':240,'missing_treatment':'blank = incomplete; human uncertain is a valid response; unresolved reference reported explicitly','source_sha256':{str(p.relative_to(ROOT)):digest(p) for p in [SPLITTER,GUIDE,PROTOCOL,Path(__file__).resolve(),ROOT/'scripts/paper2/build_stage6e_validation_sample.py']},'stage9_sha256':EXPECTED_DATA,'baseline_sample_sha256':EXPECTED_SAMPLE,'classification_csv_sha256':source_hash,'production_prompt_normalized_sha256':EXPECTED_PROMPT,'full_counts':FULL,'baseline_counts':PRIMARY,'git_commit':git_commit(),'python':sys.version,'packages':{k:importlib.metadata.version(k) for k in ['pandas','python-docx','openpyxl']},'reader_package_sha256':{str(p.relative_to(rp)):digest(p) for p in sorted(rp.rglob('*')) if p.is_file()}}
        (pr/'validation_manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        # Publish only after all packages validate. Existing empty dirs are allowed.
        for dest in (readers,private):
            require(not dest.exists() or (dest.is_dir() and not any(dest.iterdir())),f'Output appeared during generation: {dest}')
        for dest in (readers,private):
            if dest.exists(): dest.rmdir()
        pr.rename(private); rp.rename(readers)
    finally:
        shutil.rmtree(stage,ignore_errors=True)
    print(f'Complete: {len(groups)} filing pairs; {len(key)} target sentences per reader.')
    print('Distribute only each individual reader folder under:', readers)
    print('Private key and manifest created. Do not open before independent answers and reference are locked.')
    print('Review Word layout, Japanese search, and Excel dropdowns before distribution. No production outputs changed.')


if __name__=='__main__':
    main()
