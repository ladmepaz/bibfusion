"""Canonicalización de identificadores de obras citadas (SR / SR_ref).

Unifica las variantes de un mismo trabajo citado que quedan en las tablas
All_* de BibFusion y propaga el identificador canónico a All_Articles,
All_Citation, All_ArticleAuthor y All_Affiliation. Ver issue #84.

Uso:
    python canonical_ids.py IN_DIR OUT_DIR

IN_DIR es la carpeta all_data_wos_scopus. OUT_DIR recibe las tablas
canónicas, SR_canonical_map.csv y la carpeta audit_issue84/.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
import unicodedata
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd


# Solo para Colab: carpeta de la ejecución de BibFusion y salida opcional.
CARPETA_EJECUCION = ""
CARPETA_SALIDA = ""


# Umbrales de similitud de títulos y ventanas de año
TITLE_SAME = 0.90
TITLE_WORK = 0.85
TITLE_CONFLICT = 0.60
TITLE_IDENTICAL = 0.95
PREPRINT_MAX_YEARS = 3
YEAR_WINDOW = 1
WOS_TRUNC_LEN = 19
ANONYMOUS = {"ANONYMOUS", "ANON", "ANONYM"}
MERGE_PREPRINTS = True
PREPRINT_MAX_SURNAME_AMBIGUITY = 2
PREPRINT_MAX_AMBIGUITY_2INI = 10
COMMON_SURNAME_AMBIGUITY = 10


VENUE_NOISE = {"P", "PROC", "PROCEEDINGS", "C", "CONF", "CONFERENCE", "INT", "INTERNATIONAL",
               "ANNU", "ANNUAL", "SYMP", "SYMPOSIUM", "WORKSHOP", "ED", "EDITION", "VOL", "SER", "SERIES"}
PREPRINT_RE = re.compile(r"\b(ARXIV\w*|SSRN|BIORXIV|MEDRXIV|CHEMRXIV|PSYARXIV|SOCARXIV|TECHRXIV|PREPRINTS?|CORR|"
                         r"RESEARCH SQUARE|NBER|CEPR|NAT BUR EC RES|NATIONAL BUREAU OF ECONOMIC RESEARCH|NATL BUREAU EC RES|WORKING PAPERS?|WORK PAP|DISCUSSION PAPERS?|"
                         r"DISCUSS PAP)\b")

MANUAL_NEVER_MERGE: List[Tuple[str, str]] = []
MANUAL_FORCE_MERGE: List[Tuple[str, str]] = []

VENUE_STOP = {
    "OF", "THE", "AND", "IN", "ON", "FOR", "TO", "A", "AN", "BY", "WITH",
    "DE", "LA", "EL", "DEL", "LOS", "LAS", "Y", "EN", "ET", "DU", "DES",
    "DER", "DIE", "DAS", "UND", "FUR",
}
NULLS = {"", "nan", "none", "null", "na", "n/a", "<na>"}


_PUNCT_MAP = str.maketrans({
    "‐": "-", "‑": "-", "‒": "-", "–": "-", "—": "-",
    "−": "-", "‘": "'", "’": "'", "‛": "'", "´": "'",
    "`": "'", "“": '"', "”": '"', " ": " ",
})


_CYR = dict(zip("АБВГДЕЁЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯІЇЄҐ",
                ["A", "B", "V", "G", "D", "E", "E", "ZH", "Z", "I", "I", "K", "L", "M", "N", "O", "P", "R",
                 "S", "T", "U", "F", "KH", "TS", "CH", "SH", "SHCH", "", "Y", "", "E", "YU", "YA", "I", "I",
                 "YE", "G"]))
_GRK = dict(zip("ΑΒΓΔΕΖΗΘΙΚΛΜΝΞΟΠΡΣΤΥΦΧΨΩΆΈΉΊΌΎΏ",
                ["A", "V", "G", "D", "E", "Z", "I", "TH", "I", "K", "L", "M", "N", "X", "O", "P", "R", "S",
                 "T", "Y", "F", "CH", "PS", "O", "A", "E", "I", "I", "O", "Y", "O"]))
_TRANSLIT = {ord(k): v for k, v in {**_CYR, **_GRK}.items()}
_TRANSLIT.update({ord(k.lower()): v for k, v in {**_CYR, **_GRK}.items() if k.lower() != k})
_TRANSLIT[ord("ς")] = "S"


def ascii_up(s: str) -> str:
    s = re.sub("[ΟOο][Υυύ]", "OU", s.translate(_PUNCT_MAP))
    s = s.translate(_TRANSLIT)
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")
    return s.upper()


def clean(v) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    s = str(v).strip()
    return "" if s.lower() in NULLS else s


def norm_sr(v) -> str:
    s = clean(v)
    if not s:
        return ""
    s = ascii_up(s)
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"\s*,\s*", ", ", s)
    s = s.strip(" ,")
    head, sep, tail = s.partition(",")
    toks = head.split()
    k = len(toks)
    while k > 1 and len(toks[k - 1]) == 1 and toks[k - 1].isalpha():
        k -= 1
    if len(toks) - k >= 2:
        head = " ".join(toks[:k] + ["".join(toks[k:])])
    out = head + sep + tail
    return re.sub(r"(?<=[A-Z0-9])\+$", "", out)


def norm_title(v) -> str:
    s = clean(v)
    if not s:
        return ""
    s = ascii_up(s).replace("&", " AND ")
    s = re.sub(r"[^A-Z0-9 ]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def norm_doi(v) -> str:
    s = clean(v).lower()
    s = re.sub(r"^https?://(dx\.)?doi\.org/", "", s)
    s = re.sub(r"^doi\s*:?\s*", "", s)
    s = re.sub(r"\s+", "", s).strip(" .;,)>]}")
    if not re.match(r"^10\.\d{4,9}/\S+$", s) or "(issn)" in s:
        return ""
    return s


TITLE_STOP = {"THE", "A", "AN", "OF", "IN", "ON", "FOR", "TO", "AND", "WITH", "BY", "FROM",
              "AT", "AS", "INTO", "VIA", "ITS", "OR", "IS", "ARE", "BE"}


def _content(t: str) -> Set[str]:
    out = set()
    for w in t.split():
        if w in TITLE_STOP:
            continue
        if len(w) > 4 and w.endswith("S"):
            w = w[:-1]
        out.add(w)
    return out


def valid_title(t: str) -> bool:
    """Filtra títulos que son restos de parseo (páginas, nombres sueltos)."""
    if not t or t.startswith("PP ") or re.fullmatch(r"[\d ]+", t):
        return False
    return len(t) >= 15 or len(t.split()) >= 3


def tsim(a: str, b: str) -> float:
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    s, l = (a, b) if len(a) <= len(b) else (b, a)
    if len(s) >= 18 and l.startswith(s):
        return 0.96
    ts, tl = s.split(), l.split()
    if len(ts) >= 2 and len(s) >= 10 and tl[: len(ts)] == ts:
        return 0.92
    ca, cb = _content(s), _content(l)
    m = min(len(ca), len(cb))
    if m >= 3 and len(ca & cb) / m >= 0.8 and len(ca & cb) / len(ca | cb) >= 0.6:
        return 0.92
    sm = SequenceMatcher(None, a, b, autojunk=False)
    if sm.real_quick_ratio() < 0.5:
        return 0.0
    seq = sm.ratio()
    ta, tb = set(a.split()), set(b.split())
    jac = len(ta & tb) / max(1, len(ta | tb))
    return max(seq, 0.5 * seq + 0.5 * jac)


def best_sim(A, B) -> float:
    best = 0.0
    for x in A:
        for y in B:
            v = tsim(x, y)
            if v > best:
                best = v
                if best == 1.0:
                    return best
    return best


@dataclass
class Key:
    surname: str = ""
    initials: str = ""
    year: Optional[int] = None
    venue_raw: str = ""
    venue: Tuple[str, ...] = ()
    locators: frozenset = frozenset()
    disamb: str = ""
    venue_alts: Tuple[Tuple[str, ...], ...] = ()
    preprint: bool = False


def _author_key(raw: str) -> Tuple[str, str]:
    a = ascii_up(raw).replace(".", " ")
    a = re.sub(r"[^A-Z\s\-']", " ", a)
    toks = [t for t in a.split() if t]

    toks = [t for i, t in enumerate(toks) if i == 0 or t != toks[i - 1]]
    if len(toks) >= 3 and toks[-1] == toks[0]:
        toks = toks[:-1]
    if not toks:
        return "", ""
    inits = []
    if len(toks) > 1 and toks[-1].isalpha() and len(toks[-1]) <= 3:
        inits.insert(0, toks.pop())
        while len(toks) > 1 and len(toks[-1]) == 1 and toks[-1].isalpha():
            inits.insert(0, toks.pop())
    if not inits and len(toks) == 2 and toks[-1].isalpha() and len(toks[-1]) >= 4:
        inits = [toks.pop()[0]]
    surname = "".join(re.sub(r"[^A-Z]", "", t) for t in toks)
    return surname, "".join(inits)


def _venue_toks(v: str, locs: set) -> Tuple[str, ...]:
    toks = []
    raw_toks = re.sub(r"[^A-Z0-9 ]", " ", v).split()
    for i, t in enumerate(raw_toks):
        if len(t) == 1 and t.isalpha() and i == len(raw_toks) - 1 and i > 0:
            toks.append(t)
            continue
        if t in VENUE_STOP or t in VENUE_NOISE:
            continue
        if re.fullmatch(r"[VP]\d+", t) or re.fullmatch(r"\d{3,6}", t):
            if not re.fullmatch(r"(18|19|20)\d{2}", t):
                locs.add(t)
            continue
        if re.fullmatch(r"\d{1,2}(ST|ND|RD|TH)?", t) or re.fullmatch(r"(18|19|20)\d{2}", t):
            continue
        toks.append(t)
    return tuple(toks)


_ARXIV_ALIAS = re.compile(r"^\s*(ARXIV|CORR\b|COMPUTING RESEARCH REPOSITORY)")


def venue_alternatives(raw: str) -> Tuple[Tuple[Tuple[str, ...], ...], frozenset]:
    """Formas comparables de la fuente: completa y parte previa a ':'."""
    v = ascii_up(raw)
    locs: set = set()
    if " | " in v or "|" in v:
        first, _, _ = v.partition("|")
        a1, l1 = venue_alternatives(first)
        a2, _ = venue_alternatives(v.replace("|", " "))
        return tuple(x for i, x in enumerate(a1 + a2) if x not in (a1 + a2)[:i]), l1
    if _ARXIV_ALIAS.match(v):
        ids = re.findall(r"(\d{4})\.?(\d{4,5})", v)
        locs.update("AX" + a + b for a, b in ids)
        return (("ARXIV",),), frozenset(locs)
    alts = [_venue_toks(v, locs)]
    if ":" in v:
        pre = _venue_toks(v.split(":", 1)[0], set())
        if pre and (len(pre) >= 2 or len(pre[0]) >= 8):
            alts.insert(0, pre)
    alts = tuple(a for i, a in enumerate(alts) if a and a not in alts[:i])
    return alts, frozenset(locs)


def venue_tokens(raw: str) -> Tuple[Tuple[str, ...], frozenset]:
    alts, locs = venue_alternatives(raw)
    return (alts[0] if alts else ()), locs


def parse_sr(sr: str) -> Key:
    k = Key()
    m = re.search(r"\s*\[((?:DOI|T):[^\]]*)\]\s*$", sr)
    if m:
        k.disamb = m.group(1)
        sr = sr[: m.start()]
    sr = re.sub(r"\[[^\]]*\]", " ", sr)
    parts = [p.strip() for p in sr.split(",")]
    if not parts:
        return k
    if re.fullmatch(r"(18|19|20)\d{2}", parts[0]):
        k.year = int(parts[0])
        k.venue_raw = ", ".join(parts[1:])
    else:
        k.surname, k.initials = _author_key(parts[0])
        if len(parts) > 1 and re.fullmatch(r"(18|19|20)\d{2}", parts[1]):
            k.year = int(parts[1])
            k.venue_raw = ", ".join(parts[2:])
        else:
            k.venue_raw = ", ".join(parts[1:])
    k.venue_alts, k.locators = venue_alternatives(k.venue_raw)
    k.venue = k.venue_alts[0] if k.venue_alts else ()
    k.preprint = bool(PREPRINT_RE.search(ascii_up(k.venue_raw)))
    return k


_NAME_ONLY = re.compile(r"^[A-Z][A-Z'\- ]*?\s+(?:[A-Z]\.\s*-?\s*)+$")


@dataclass
class RawRef:
    surname: str
    initials: str
    year: Optional[int]
    title: str
    venue: Tuple[str, ...]


def parse_raw_refs(text: str) -> List[RawRef]:
    """Parsea referencias crudas de Scopus; los segmentos 'APELLIDO I.' son coautores."""
    out, pending = [], []
    for seg in ascii_up(clean(text)).split(";"):
        seg = re.sub(r"\s+", " ", seg).strip()
        if not seg:
            continue
        if "," not in seg and _NAME_ONLY.match(seg):
            pending.append(seg)
            continue
        parts = [p.strip() for p in seg.split(",")]
        head = parts[0]
        rest = parts[1:] if _NAME_ONLY.match(head) else parts
        authors = pending + ([head] if _NAME_ONLY.match(head) else [])
        pending = []
        if not authors:
            continue
        ym = re.search(r"\(((?:18|19|20)\d{2})\)\s*$", seg)
        year = int(ym.group(1)) if ym else None
        title = rest[0] if rest and not re.fullmatch(r"\(?\d{4}\)?", rest[0]) else ""
        venue_raw = rest[1] if len(rest) > 1 and not re.match(r"^(\d|PP\.|\()", rest[1]) else ""
        sn, ini = _author_key(authors[0])
        out.append(RawRef(sn, ini, year, norm_title(title), venue_tokens(venue_raw)[0]))
    return out


def initials_ok(a: str, b: str) -> bool:
    return a.startswith(b) or b.startswith(a)


def venue_ok(k1: Key, k2: Key) -> bool:
    A = k1.venue_alts or ((k1.venue,) if k1.venue else ())
    B = k2.venue_alts or ((k2.venue,) if k2.venue else ())
    return any(_toks_ok(a, b, k1.venue_raw, k2.venue_raw) for a in A for b in B)


def _venue_prefix(a: Tuple[str, ...], b: Tuple[str, ...]) -> bool:
    """True si una fuente es prefijo de la otra. Solo se usa con títulos idénticos."""
    s, l = (a, b) if len(a) <= len(b) else (b, a)
    return bool(s) and all(l[i].startswith(x) or x.startswith(l[i]) for i, x in enumerate(s))


def _toks_ok(t1, t2, raw1: str, raw2: str) -> bool:
    if not t1 or not t2:
        return False
    if t1 == t2 or "".join(t1) == "".join(t2):
        return True
    if len(t1) == len(t2):
        if len(t1) == 1:
            a, b = t1[0], t2[0]
            return min(len(a), len(b)) >= 4 and (a.startswith(b) or b.startswith(a))
        strong = 0
        for a, b in zip(t1, t2):
            if not (a.startswith(b) or b.startswith(a)):
                return False
            strong += min(len(a), len(b)) >= 3
        return strong >= 1
    (s, sraw), (l, _) = sorted([(t1, raw1), (t2, raw2)], key=lambda x: len(x[0]))
    if len(s) < 2:
        return False

    if len(sraw) >= WOS_TRUNC_LEN:
        strong, ok = 0, True
        for a, b in zip(s, l):
            if not (a.startswith(b) or b.startswith(a)):
                ok = False
                break
            strong += min(len(a), len(b)) >= 3
        if ok and strong >= 2:
            return True


    j, strong, truncated = 0, 0, False
    for a in s:
        while j < len(l) and not (l[j].startswith(a) or a.startswith(l[j])):
            j += 1
        if j == len(l):
            return False
        strong += min(len(a), len(l[j])) >= 3
        truncated |= a != l[j]
        j += 1
    noisy = any(t in VENUE_NOISE for t in re.sub(r"[^A-Z0-9 ]", " ", ascii_up(sraw)).split())
    return strong >= 2 and (truncated or noisy)


def raw_venue_ok(sr_venue: Tuple[str, ...], raw_venue: Tuple[str, ...]) -> bool:
    if not sr_venue or not raw_venue:
        return True
    return venue_ok(Key(venue=sr_venue, venue_raw=" " * 20), Key(venue=raw_venue, venue_raw=" " * 20))


@dataclass
class Node:
    sr: str
    key: Key
    rows: List[int] = field(default_factory=list)
    main_rows: List[int] = field(default_factory=list)
    cites: int = 0
    edge_titles: Counter = field(default_factory=Counter)
    edge_conf: Counter = field(default_factory=Counter)
    rel_titles: Set[str] = field(default_factory=set)
    med_titles: Set[str] = field(default_factory=set)
    any_titles: Set[str] = field(default_factory=set)
    dois: Set[str] = field(default_factory=set)


_PUBLISHER_LIKE = re.compile(r"\b(EBOOKS?|BOOKS?|PRESS|PUBLISH\w*|VERLAG|SPRINGER|WILEY|ELSEVIER|ROUTLEDGE)\b")


def doi_year(doi: str) -> Optional[int]:
    """Año incrustado en algunos DOI (arXiv, Springer, Elsevier)."""
    d = doi.lower()
    m = re.search(r"arxiv\.(\d{2})(\d{2})\.", d)
    if m:
        return 2000 + int(m.group(1))
    m = re.search(r"/s\d{4,5}-0(\d{2})-", d)
    if m:
        return 2000 + int(m.group(1))
    if re.search(r"/97[89]-", d):
        return None
    m = re.search(r"[./-]((?:19|20)\d{2})[./-]\d", d)
    return int(m.group(1)) if m else None


def _venue_overlap(a: Tuple[str, ...], b: Tuple[str, ...]) -> bool:
    """Coincidencia de fuente sin orden: dos palabras compatibles por prefijo."""
    if a and b and (len(a) == 1 or len(b) == 1) and len(a[0]) >= 4 and (a[0].startswith(b[0]) or b[0].startswith(a[0])):
        return True
    strong = 0
    used = set()
    for x in a:
        for k, y in enumerate(b):
            if k not in used and (x.startswith(y) or y.startswith(x)) and min(len(x), len(y)) >= 3:
                strong += 1
                used.add(k)
                break
    return strong >= 2


def row_plausibility(sr_key: Key, journal: str, doi: str) -> int:
    """Puntaje (-2..1) de que una fila enriquecida corresponda a la obra del SR."""
    score = 0
    dy = doi_year(doi) if doi else None
    if dy and sr_key.year and abs(dy - sr_key.year) > 3:
        score -= 1
    j = ascii_up(clean(journal))
    if j and sr_key.venue and not _PUBLISHER_LIKE.search(j):
        jk = parse_sr(f"X A, {sr_key.year or 2000}, {j}")
        if venue_ok(sr_key, jk) or (sr_key.preprint and jk.preprint) or _venue_overlap(sr_key.venue, jk.venue):
            score += 1
        elif sr_key.preprint and not jk.preprint:
            score -= 1
    return score


class Corpus:
    def __init__(self, art: pd.DataFrame, cit: pd.DataFrame):
        self.art, self.cit = art, cit
        self.col_doi = next((c for c in ["__doi_norm", "doi", "DI", "DOI"] if c in art.columns), None)
        self.col_ti = next((c for c in ["title", "TI", "Title"] if c in art.columns), None)
        self.col_main = next((c for c in ["ismainarticle", "__is_main"] if c in art.columns), None)
        self.is_main = (art[self.col_main].astype(str).str.lower().isin({"true", "1", "1.0"})
                        if self.col_main else pd.Series(False, index=art.index))
        self.titles = art[self.col_ti].map(norm_title) if self.col_ti else pd.Series("", index=art.index)
        dois = art[self.col_doi].map(norm_doi) if self.col_doi else pd.Series("", index=art.index)

        sur = art["SR"].map(lambda s: parse_sr(s).surname)
        bad = {d for d, g in sur.groupby(dois) if d and g.nunique() > 1}
        self.dois = dois.where(~dois.isin(bad), "")
        self.junk_dois = bad
        self.raw_refs: Dict[int, List[RawRef]] = {}
        self.raw_idx: Dict[int, Dict[Tuple[str, int], List[RawRef]]] = {}
        if "references" in art.columns:
            for i in art.index[self.is_main]:
                refs = parse_raw_refs(art.at[i, "references"])
                self.raw_refs[i] = refs
                idx = defaultdict(list)
                for r in refs:
                    idx[(r.surname, r.year)].append(r)
                self.raw_idx[i] = idx
        self.main_rows_by_sr = defaultdict(list)
        for i in art.index[self.is_main]:
            self.main_rows_by_sr[art.at[i, "SR"]].append(i)
        self.nodes: Dict[str, Node] = {}
        self._build()

    def node(self, sr: str) -> Node:
        if sr not in self.nodes:
            self.nodes[sr] = Node(sr, parse_sr(sr))
        return self.nodes[sr]

    def match_raw(self, row: int, k: Key) -> List[RawRef]:
        cands = self.raw_idx.get(row, {}).get((k.surname, k.year), [])
        return [r for r in cands
                if (not r.initials or not k.initials or initials_ok(r.initials, k.initials))
                and raw_venue_ok(k.venue, r.venue)]

    def edge_evidence(self, c: str, r: str):
        """Devuelve (título, fuente_confirmada, filas_del_citante)."""
        k = self.node(r).key
        cands, rows_hit = [], []
        if not k.surname or k.year is None:
            return "", False, rows_hit
        for row in self.main_rows_by_sr.get(c, []):
            m = self.match_raw(row, k)
            if m:
                rows_hit.append(row)
                cands += [x for x in m if valid_title(x.title)]
        conf = [x for x in cands if x.venue and k.venue]
        if conf:
            cands = conf
        uniq = {x.title for x in cands}
        if not uniq:
            return "", False, rows_hit
        t0 = cands[0].title
        if all(tsim(t0, t) >= TITLE_WORK for t in uniq):
            return t0, bool(conf), rows_hit
        return "", False, rows_hit

    def _build(self):
        art = self.art
        jcol = next((c for c in ["journal", "SO", "source_title_full"] if c in art.columns), None)
        self.plaus = {i: (0 if self.is_main[i] else
                          row_plausibility(parse_sr(sr), art.at[i, jcol] if jcol else "", self.dois[i]))
                      for i, sr in art["SR"].items()}
        for i, sr in art["SR"].items():
            n = self.node(sr)
            n.rows.append(i)
            if self.dois[i] and (self.is_main[i] or self.plaus.get(i, 0) >= 0):
                n.dois.add(self.dois[i])
            if self.is_main[i]:
                n.main_rows.append(i)
                if valid_title(self.titles[i]):
                    n.rel_titles.add(self.titles[i])
            elif valid_title(self.titles[i]) and self.plaus[i] >= 0:
                n.med_titles.add(self.titles[i])
            if valid_title(self.titles[i]):
                n.any_titles.add(self.titles[i])
        self.edge_title: Dict[Tuple[str, str], str] = {}
        self.edge_rows: Dict[Tuple[str, str], List[int]] = {}
        for c, r in self.cit[["SR", "SR_ref"]].itertuples(index=False):
            self.node(c)
            n = self.node(r)
            n.cites += 1
            t, conf, rows_hit = self.edge_evidence(c, r)
            self.edge_title[(c, r)] = t
            self.edge_rows[(c, r)] = rows_hit
            if t:
                n.edge_titles[t] += 1
                n.edge_conf[t] += conf
                n.rel_titles.add(t)


def cannot(a: Node, b: Node, never: Set[frozenset]) -> Optional[str]:
    if frozenset((a.sr, b.sr)) in never:
        return "manual_never"
    ka, kb = a.key, b.key
    if ka.disamb != kb.disamb:
        return "obras_desambiguadas"
    if ka.initials and kb.initials and not initials_ok(ka.initials, kb.initials):
        return "iniciales_incompatibles"
    if ka.locators and kb.locators and ka.locators != kb.locators:
        return "localizadores_distintos"
    if a.rel_titles and b.rel_titles and best_sim(a.rel_titles, b.rel_titles) < TITLE_CONFLICT:
        return "titulos_fiables_distintos"
    return None


def _coherent(titles: Set[str]) -> bool:
    """True si todos los títulos del nodo parecen la misma obra."""
    t = list(titles)
    return all(tsim(t[i], t[j]) >= TITLE_WORK for i in range(len(t)) for j in range(i + 1, len(t)))


_SURNAME_AMB: Dict[str, int] = {}


def link(a: Node, b: Node) -> Optional[Tuple[int, str]]:
    ka, kb = a.key, b.key
    if not ka.surname or ka.surname != kb.surname or ka.year is None or kb.year is None:
        return None
    dy = abs(ka.year - kb.year)
    auth = (not ka.initials or not kb.initials or initials_ok(ka.initials, kb.initials))
    if not auth or dy > PREPRINT_MAX_YEARS:
        return None
    if a.dois & b.dois and dy <= YEAR_WINDOW:
        return 3, "doi"

    if dy <= YEAR_WINDOW and a.rel_titles and b.rel_titles and best_sim(a.rel_titles, b.rel_titles) >= TITLE_SAME:
        return 2, "titulo"

    v_ok = (not ka.venue or not kb.venue or venue_ok(ka, kb)) and dy <= YEAR_WINDOW
    if v_ok and ((a.rel_titles and b.med_titles and best_sim(a.rel_titles, b.med_titles) >= TITLE_SAME)
                 or (b.rel_titles and a.med_titles and best_sim(b.rel_titles, a.med_titles) >= TITLE_SAME)):
        return 2, "titulo"


    ta = a.rel_titles | a.med_titles | a.any_titles
    tb = b.rel_titles | b.med_titles | b.any_titles
    if (ta and tb and ka.surname not in ANONYMOUS and best_sim(ta, tb) >= TITLE_IDENTICAL
            and _coherent(ta) and _coherent(tb)):
        pre = ka.preprint or kb.preprint
        v_rel = (not ka.venue or not kb.venue or venue_ok(ka, kb) or pre or _venue_prefix(ka.venue, kb.venue))
        if pre:
            yp = ka.year if ka.preprint else kb.year
            yo = kb.year if ka.preprint else ka.year

            y_ok = (ka.preprint and kb.preprint and dy <= 1) or (-1 <= yo - yp <= PREPRINT_MAX_YEARS)
        else:
            y_ok = dy <= YEAR_WINDOW or (dy <= 2 and venue_ok(ka, kb))
        if v_rel and y_ok:
            return 2, "titulo"
    if dy > YEAR_WINDOW:
        return None

    if (ka.surname in ANONYMOUS and dy == 0 and
            any(x == y and len(x) >= 3 for x in ka.venue_alts for y in kb.venue_alts)):
        return 1, "sr"
    if (dy == 0 and ka.initials and kb.initials and ka.surname not in ANONYMOUS
            and venue_ok(ka, kb)):


        if (ka.preprint and kb.preprint and ka.initials != kb.initials
                and _SURNAME_AMB.get(ka.surname, 0) > PREPRINT_MAX_SURNAME_AMBIGUITY):
            return -1, "repositorio_generico_apellido_frecuente"


        if ka.initials != kb.initials and _SURNAME_AMB.get(ka.surname, 0) > COMMON_SURNAME_AMBIGUITY:
            ta, tb = a.rel_titles | a.med_titles, b.rel_titles | b.med_titles
            if ta and tb and best_sim(ta, tb) < TITLE_WORK:
                return -1, "apellido_frecuente_titulos_distintos"
        return 1, "sr"
    return None


def cluster(corp: Corpus, never: Set[frozenset], force: List[Tuple[str, str]]):
    nodes = corp.nodes
    amb = defaultdict(set)
    for n in nodes.values():
        if n.key.surname and n.key.initials:
            amb[n.key.surname].add(n.key.initials[:1])
    _SURNAME_AMB.clear()
    _SURNAME_AMB.update({k: len(v) for k, v in amb.items()})
    by_surname = defaultdict(list)
    for sr, n in nodes.items():
        if n.key.surname and n.key.year is not None:
            by_surname[n.key.surname].append(n)
    cands, blocked = [], []
    for _, group in by_surname.items():
        group.sort(key=lambda n: n.key.year)
        for i, a in enumerate(group):
            for b in group[i + 1:]:
                if b.key.year - a.key.year > PREPRINT_MAX_YEARS:
                    break
                lk = link(a, b)
                if not lk:
                    continue
                if lk[0] < 0:
                    blocked.append((a.sr, b.sr, "sr", lk[1]))
                    continue
                why = cannot(a, b, never)
                if why:
                    blocked.append((a.sr, b.sr, lk[1], why))
                    continue
                cands.append((lk[0], a.cites + b.cites, a.sr, b.sr, lk[1]))


    title_idx, doi_idx = defaultdict(set), defaultdict(set)
    for n in nodes.values():
        if n.key.surname and n.key.year is not None:
            for t in n.rel_titles | n.med_titles:
                if len(t) >= 25:
                    title_idx[(t, n.key.year)].add(n.sr)
            for d in n.dois:
                doi_idx[d].add(n.sr)
    for n in nodes.values():
        k = n.key
        sr_dois = {norm_doi(m) for m in re.findall(r"10\.\d{4,9}/[^\s,\]\[]+", n.sr)} - {""}
        malformed = (not k.surname) or bool(sr_dois)
        if not malformed:
            continue
        targets = set()
        for d in sr_dois | n.dois:
            targets |= {t for t in doi_idx.get(d, ()) if t != n.sr}
        if k.year is not None:
            for t in n.rel_titles | n.med_titles:
                if len(t) >= 25:
                    for y in (k.year - 1, k.year, k.year + 1):
                        targets |= {x for x in title_idx.get((t, y), ()) if x != n.sr}
        if len(targets) == 1:
            cands.append((2, n.cites, n.sr, next(iter(targets)), "sr_malformado"))
        elif len(targets) > 1:
            for t in targets:
                blocked.append((n.sr, t, "sr_malformado", "sr_malformado_ambiguo"))


    loc_opts = defaultdict(set)
    for _, _, x, y, why in cands:
        lx, ly = nodes[x].key.locators, nodes[y].key.locators
        if not lx and ly:
            loc_opts[x].add(ly)
        if not ly and lx:
            loc_opts[y].add(lx)
    ambiguous = {sr for sr, opts in loc_opts.items() if len(opts) > 1}
    if ambiguous:
        keep = []
        for c in cands:
            x, y = c[2], c[3]
            if (x in ambiguous and nodes[y].key.locators) or (y in ambiguous and nodes[x].key.locators):
                blocked.append((x, y, c[4], "localizador_ambiguo"))
            else:
                keep.append(c)
        cands = keep
    for x, y in force:
        x, y = norm_sr(x), norm_sr(y)
        if x in nodes and y in nodes:
            cands.append((9, 0, x, y, "manual_force"))
    cands.sort(key=lambda t: (-t[0], -t[1], t[2], t[3]))

    parent = {sr: sr for sr in nodes}
    members = {sr: [sr] for sr in nodes}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    merges = []
    for strength, _, x, y, why in cands:
        rx, ry = find(x), find(y)
        if rx == ry:
            continue
        conflict = None
        if why != "manual_force":
            for u in members[rx]:
                for v in members[ry]:
                    conflict = cannot(nodes[u], nodes[v], never)
                    if conflict:
                        break
                if conflict:
                    break
        if conflict:
            blocked.append((x, y, why, "conflicto_transitivo:" + conflict))
            continue
        if len(members[rx]) < len(members[ry]):
            rx, ry = ry, rx
        parent[ry] = rx
        members[rx] += members.pop(ry)
        merges.append((x, y, why))

    if MERGE_PREPRINTS:

        sur_inits = defaultdict(set)
        for n in nodes.values():
            if n.key.surname and n.key.initials:
                sur_inits[n.key.surname].add(n.key.initials[:1])
        for surname, group in by_surname.items():
            n_amb = len(sur_inits.get(surname, ()))
            if n_amb > PREPRINT_MAX_AMBIGUITY_2INI:
                continue
            roots = defaultdict(list)
            for n in group:
                roots[find(n.sr)].append(n)
            pre_roots = [r for r, ms in roots.items() if all(m.key.preprint for m in ms)]
            claims = {}
            for pr in pre_roots:
                pms = [nodes[m] for m in members[pr]]
                years = {m.key.year for m in pms}
                cand = set()
                for r, ms in roots.items():
                    if r == pr or all(m.key.preprint for m in ms):
                        continue
                    for m in ms:
                        if (m.key.year in years and not m.key.preprint and m.key.venue and not m.key.disamb
                                and any(p.key.initials and m.key.initials
                                        and ((p.key.initials == m.key.initials
                                              and (len(p.key.initials) >= 2 or n_amb <= PREPRINT_MAX_SURNAME_AMBIGUITY))
                                             or (n_amb == 1 and initials_ok(p.key.initials, m.key.initials)))
                                        for p in pms)):
                            cand.add(r)
                            break
                if len(cand) == 1:
                    claims[pr] = next(iter(cand))

            by_target = defaultdict(list)
            for pr, tg in claims.items():
                by_target[tg].append(pr)
            for tg, prs in by_target.items():
                if len(prs) > 1:
                    for pr in prs:
                        blocked.append((pr, tg, "preprint", "preprint_ambiguo"))
                    continue
                pr = prs[0]
                rx, ry = find(pr), find(tg)
                if rx == ry:
                    continue


                ta = set().union(*(nodes[u].rel_titles | nodes[u].med_titles for u in members[rx]))
                tb = set().union(*(nodes[v].rel_titles | nodes[v].med_titles for v in members[ry]))
                if ta and tb and best_sim(ta, tb) < TITLE_WORK:
                    blocked.append((pr, tg, "preprint", "titulos_distintos"))
                    continue
                conflict = None
                for u in members[rx]:
                    for v in members[ry]:
                        conflict = cannot(nodes[u], nodes[v], never)
                        if conflict:
                            break
                    if conflict:
                        break
                if conflict:
                    blocked.append((pr, tg, "preprint", "conflicto_transitivo:" + conflict))
                    continue
                if len(members[rx]) < len(members[ry]):
                    rx, ry = ry, rx
                parent[ry] = rx
                members[rx] += members.pop(ry)
                merges.append((pr, tg, "preprint"))
    clusters = defaultdict(list)
    for sr in nodes:
        clusters[find(sr)].append(sr)
    return list(clusters.values()), merges, blocked


def canonical_label(corp: Corpus, srs: List[str]) -> str:
    def score(sr):
        n = corp.nodes[sr]
        return (bool(n.main_rows), bool(n.key.surname), bool(n.key.venue), not n.key.preprint,
                len(n.key.initials), n.cites, bool(n.dois), -len(sr), sr)
    return max(srs, key=score)


def short_title(t: str, n: int = 5) -> str:
    return " ".join(t.split()[:n])


@dataclass
class Work:
    titles: Set[str] = field(default_factory=set)
    rows: List[int] = field(default_factory=list)
    main_rows: List[int] = field(default_factory=list)
    n_edges: int = 0
    n_conf: int = 0
    label: str = ""


def split_works(corp: Corpus, srs: List[str]):
    """Separa un clúster en obras. Devuelve (works, row_work, dom, discarded)."""
    art = corp.art
    rows = [i for sr in srs for i in corp.nodes[sr].rows]
    works: List[Work] = []

    def place(title: str) -> int:
        for wi, w in enumerate(works):
            if best_sim({title}, w.titles) >= TITLE_WORK:
                w.titles.add(title)
                return wi
        works.append(Work(titles={title}))
        return len(works) - 1

    row_work: Dict[int, int] = {}

    for i in rows:
        if corp.is_main[i]:
            t = corp.titles[i]
            wi = place(t) if t else (0 if works else place(f"__MAIN_{i}"))
            works[wi].main_rows.append(i)
            works[wi].rows.append(i)
            row_work[i] = wi

    for sr in srs:
        nd = corp.nodes[sr]
        for t, cnt in nd.edge_titles.items():
            wi = place(t)
            works[wi].n_edges += cnt
            works[wi].n_conf += nd.edge_conf[t]


    if len(works) > 1:
        d0 = max(range(len(works)), key=lambda wi: (bool(works[wi].main_rows), works[wi].n_edges))
        keep = []
        for wi, w in enumerate(works):
            if wi == d0 or w.main_rows or w.n_edges >= 2 or w.n_conf >= 1:
                keep.append(w)
            else:
                works[d0].titles |= w.titles
                works[d0].n_edges += w.n_edges
        remap = {id(w): j for j, w in enumerate(keep)}
        row_work = {i: remap[id(works[wi])] for i, wi in row_work.items()}
        works = keep

    discarded = []
    med = [i for i in rows if not corp.is_main[i]]
    if not works and med:


        canon = canonical_label(corp, srs)

        def agree(i):
            ti = corp.titles[i]
            if not valid_title(ti):
                return []
            return [j for j in med if valid_title(corp.titles[j]) and tsim(ti, corp.titles[j]) >= TITLE_WORK]

        best = max(med, key=lambda i: (valid_title(corp.titles[i]), not corp.nodes[art.at[i, "SR"]].key.preprint,
                                       corp.plaus.get(i, 0) >= 0,
                                       corp.plaus.get(i, 0), len(agree(i)),
                                       sum(corp.nodes[art.at[j, "SR"]].cites for j in agree(i)),
                                       art.at[i, "SR"] == canon, bool(corp.dois[i]),
                                       bool(corp.titles[i]), int(art.loc[i].notna().sum())))
        works.append(Work(titles={corp.titles[best]} if corp.titles[best] else set()))
    dom0 = max(range(len(works)), key=lambda wi: (bool(works[wi].main_rows), works[wi].n_edges)) if works else None
    for i in med:
        t, d = corp.titles[i], corp.dois[i]
        if not valid_title(t):
            t = ""
        target = None
        for wi, w in enumerate(works):
            main_dois = {corp.dois[r] for r in w.main_rows if corp.dois[r]}
            if (d and d in main_dois) or (t and w.titles and best_sim({t}, w.titles) >= TITLE_WORK):
                target = wi
                break
        if target is None and not t:
            target = dom0
        if target is None and len(works) == 1 and not works[0].titles:
            target = 0
        if target is None:
            discarded.append(i)
        else:
            works[target].rows.append(i)
            row_work[i] = target
    dom = max(range(len(works)), key=lambda wi: (bool(works[wi].main_rows), works[wi].n_edges,
                                                 len(works[wi].rows))) if works else None
    return works, row_work, dom, discarded


def openalex_wid(v) -> str:
    m = re.search(r"W\d+", clean(v).upper())
    return m.group(0) if m else ""


ID_RANK = {"ORCID": 3, "OA": 2, "NAMEEMAIL": 1, "NAME": 1}


def id_rank(author_id: str) -> int:
    return ID_RANK.get(clean(author_id).split(":", 1)[0].upper(), 0)


def name_surname(author_id: str, person_id: str) -> str:
    """Apellido normalizado a partir de un ID 'NAME:...'."""
    for v in (person_id, author_id):
        v = clean(v)
        if ":" in v and v.split(":", 1)[0].upper().startswith("NAME"):
            body = v.split(":", 1)[1]
            sn = re.split(r"[|_]", body)[0]
            return re.sub(r"[^A-Z]", "", ascii_up(sn))
    return ""


@dataclass
class ChildContext:
    corp: "Corpus"
    art: pd.DataFrame
    cl_info: list
    sr_cluster: Dict[str, int]
    row_label: Dict[int, str]
    discarded: Set[int]
    sr_to_label: Dict[str, str]
    author_keys: Optional[Set[Tuple[str, str]]] = None
    person_to_author: Dict[Tuple[str, str], str] = field(default_factory=dict)

    def __post_init__(self):

        self.wid_rows = defaultdict(list)
        col = "link" if "link" in self.art.columns else None
        if col:
            for i, v in self.art[col].items():
                w = openalex_wid(v)
                if w:
                    self.wid_rows[w].append(i)
        self.rows_by_sr = defaultdict(list)
        for i, v in self.art["SR"].items():
            self.rows_by_sr[v].append(i)

        self.work_authors: Dict[str, List[str]] = {}
        col_au = "author" if "author" in self.art.columns else None
        for info in self.cl_info:
            for w in info["works"]:
                for i in w.main_rows:
                    if col_au and clean(self.art.at[i, col_au]):
                        self.work_authors[w.label] = [
                            _author_key(x)[0] for x in clean(self.art.at[i, col_au]).split(";") if x.strip()]
                        break

    def destination(self, sr_raw, wid, author_id="", person_id="", order=None, group_size=None):
        """Devuelve (SR destino, motivo). Lista vacía si la fila se descarta."""
        sr = norm_sr(sr_raw)
        if sr not in self.sr_cluster:
            return [self.sr_to_label.get(sr, sr)], "sr_fuera_del_corpus"
        ci = self.sr_cluster[sr]
        info = self.cl_info[ci]

        for i in self.wid_rows.get(openalex_wid(wid), []):
            if self.sr_cluster.get(self.art.at[i, "SR"]) != ci:
                continue
            if i in self.discarded:
                return [], "work_id_de_fila_descartada"
            if i in self.row_label:
                return [self.row_label[i]], "work_id"

        rows = self.rows_by_sr.get(sr, [])
        labels = sorted({self.row_label[i] for i in rows if i in self.row_label})
        if rows and not labels:
            return [], "sr_de_fila_descartada"
        if len(labels) == 1:
            return labels, "sr_exacto"

        main_works = [w for w in info["works"] if w.main_rows and (not labels or w.label in labels)]
        if len(main_works) > 1:
            sn = name_surname(author_id, person_id)
            pos = int(order) - 1 if order is not None else -1
            if sn and pos >= 0:
                hits = [w.label for w in main_works
                        if pos < len(self.work_authors.get(w.label, []))
                        and self.work_authors[w.label][pos] == sn]
                if hits:
                    return hits, "apellido_y_orden"
            if group_size:
                hits = [w.label for w in main_works
                        if len(self.work_authors.get(w.label, [])) == group_size]
                if len(hits) == 1:
                    return hits, "numero_de_autores"
            return [self.sr_to_label[sr]], "por_defecto_colision"
        return [self.sr_to_label[sr]], "sr"


def _order(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def process_authors(au0: pd.DataFrame, ctx: ChildContext, valid: Set[str]):
    au = au0.copy()
    au["origSR__"] = au["SR"]
    au["ord__"] = au["AuthorOrder"].map(_order) if "AuthorOrder" in au.columns else None
    wid_col = "openalex_work_id" if "openalex_work_id" in au.columns else None
    wid_series = au[wid_col].map(openalex_wid) if wid_col else pd.Series("", index=au.index)
    gkey = au["origSR__"].astype(str) + "||" + wid_series
    gsize = gkey.map(gkey.value_counts()).where(wid_series != "", None)
    dest, why = [], []
    for r, gs in zip(au.itertuples(index=False), gsize):
        d, w = ctx.destination(r.SR, getattr(r, wid_col) if wid_col else "",
                               getattr(r, "AuthorID", ""), getattr(r, "PersonID", ""), r.ord__,
                               int(gs) if gs is not None and not pd.isna(gs) else None)
        dest.append(d)
        why.append(w)
    au["SR"], au["motivo__"] = dest, why
    aud = {}
    aud["autores_descartados_metadatos_erroneos"] = au[au["SR"].map(len) == 0].drop(columns=["ord__"])
    au = au[au["SR"].map(len) > 0].explode("SR")
    aud["autores_huerfanos"] = au[~au["SR"].isin(valid)].drop(columns=["ord__"])
    au = au[au["SR"].isin(valid)].copy().reset_index(drop=True)


    au["rank__"] = au["AuthorID"].map(id_rank)
    au["nn__"] = au.notna().sum(axis=1)
    pid = au["PersonID"] if "PersonID" in au.columns else pd.Series("", index=au.index)


    au["pkey__"] = au["AuthorID"].map(clean)
    au["strong__"] = au["pkey__"].str.match(r"^(ORCID|OA):")
    au = au.sort_values(["SR", "ord__", "rank__", "nn__"], ascending=[True, True, False, False])

    keep_mask = pd.Series(True, index=au.index)
    reassign = {}
    shift = []
    for (sr, o), g in au[au["ord__"].notna()].groupby(["SR", "ord__"], sort=False):
        if len(g) == 1:
            continue
        idx = list(g.index)
        head = idx[0]
        strong_keys = {}
        for i_ in idx:
            if au.at[i_, "strong__"]:
                strong_keys.setdefault(au.at[i_, "pkey__"], i_)
        if len(strong_keys) > 1:


            for i_ in idx:
                if not au.at[i_, "strong__"]:
                    keep_mask[i_] = False
                    reassign[i_] = au.at[head, "AuthorID"]
                elif strong_keys[au.at[i_, "pkey__"]] != i_:
                    keep_mask[i_] = False
                    reassign[i_] = au.at[strong_keys[au.at[i_, "pkey__"]], "AuthorID"]
                elif i_ != head and au.at[i_, "strong__"] and i_ != strong_keys.get(au.at[head, "pkey__"]):
                    shift.append(i_)
        else:
            for i_ in idx[1:]:
                keep_mask[i_] = False
                reassign[i_] = au.at[head, "AuthorID"]
    kept = au[keep_mask].copy()


    kept = kept.sort_values(["SR", "ord__"])
    dup_any = kept["strong__"] & kept.duplicated(subset=["SR", "pkey__"], keep=False)
    n_orig = kept[dup_any].groupby(["SR", "pkey__"])["origSR__"].transform("nunique")
    multi = pd.Series(False, index=kept.index)
    multi.loc[n_orig.index] = n_orig > 1
    first_mask = ~kept.duplicated(subset=["SR", "pkey__"], keep="first")
    rep = dup_any & multi & ~first_mask
    first_id = kept[~rep].drop_duplicates(["SR", "pkey__"]).set_index(["SR", "pkey__"])["AuthorID"]
    for i_ in kept.index[rep]:
        reassign[i_] = first_id.get((kept.at[i_, "SR"], kept.at[i_, "pkey__"]), kept.at[i_, "AuthorID"])
    aud["autores_misma_persona_repetida"] = kept[rep].drop(
        columns=["ord__", "rank__", "nn__", "motivo__", "pkey__", "strong__"], errors="ignore")
    kept = kept[~rep]

    shift = [i_ for i_ in shift if i_ in kept.index]
    if shift:
        mx = kept.groupby("SR")["ord__"].max().to_dict()
        for i_ in shift:
            sr_ = kept.at[i_, "SR"]
            mx[sr_] = (mx.get(sr_) or 0) + 1
            kept.at[i_, "ord__"] = mx[sr_]
            kept.at[i_, "AuthorOrder"] = f"{float(mx[sr_])}"
    if "CorrespondingAuthor" in au.columns:
        corr = au["CorrespondingAuthor"].astype(str).str.lower().isin({"true", "1", "1.0"})
        corr_ids = set(zip(au.loc[corr, "SR"], au.loc[corr, "AuthorID"]))
        corr_ids |= {(au.at[i_, "SR"], a_) for i_, a_ in reassign.items() if corr[i_]}
        kept.loc[[(s_, a_) in corr_ids for s_, a_ in zip(kept["SR"], kept["AuthorID"])],
                 "CorrespondingAuthor"] = "True"
    dropped = au.loc[list(reassign)].copy()
    dropped["AuthorID_conservado"] = [reassign[i_] for i_ in dropped.index]
    aud["autores_unificados"] = dropped[["origSR__", "SR", "AuthorOrder", "AuthorID", "AuthorID_conservado"]]


    key_map = defaultdict(list)
    for r in kept.itertuples(index=False):
        key_map[(norm_sr(r.origSR__), r.AuthorID)].append((r.SR, r.AuthorID, False))
    for r in dropped.itertuples(index=False):
        if r.AuthorID_conservado:
            key_map[(norm_sr(r.origSR__), r.AuthorID)].append((r.SR, r.AuthorID_conservado, True))
        else:
            key_map.setdefault((norm_sr(r.origSR__), r.AuthorID), [])
    for r in aud["autores_descartados_metadatos_erroneos"].itertuples(index=False):
        key_map.setdefault((norm_sr(r.origSR__), r.AuthorID), [])

    out = kept.drop(columns=["origSR__", "ord__", "motivo__", "rank__", "nn__", "pkey__", "strong__"])
    out = out.drop_duplicates().reset_index(drop=True)
    ctx.author_keys = set(zip(out["SR"], out["AuthorID"]))
    if "PersonID" in out.columns:
        ctx.person_to_author = {(sr, p): a for sr, p, a in zip(out["SR"], out["PersonID"], out["AuthorID"])
                                if isinstance(p, str) and p != a}
    return out, key_map, aud


def process_affiliations(af0: pd.DataFrame, ctx: ChildContext, valid: Set[str], key_map):
    rows, dropped_meta = [], []
    for rec in af0.to_dict("records"):
        s, a_id = norm_sr(rec["SR"]), rec["AuthorID"]
        if (s, a_id) in key_map:
            targets = key_map[(s, a_id)]
        else:
            labs, _ = ctx.destination(rec["SR"], "")
            targets = [(lab, a_id, False) for lab in labs]
        if not targets:
            dropped_meta.append(rec)
        for fs, fid, d in targets:
            rows.append({**rec, "SR": fs, "AuthorID": fid, "_from_dup": d})
    af = pd.DataFrame(rows, columns=list(af0.columns) + ["_from_dup"])
    aud = {"afiliaciones_descartadas_metadatos_erroneos": pd.DataFrame(dropped_meta, columns=af0.columns)}
    aud["afiliaciones_huerfanas"] = af[~af["SR"].isin(valid)].drop(columns=["_from_dup"])
    af = af[af["SR"].isin(valid)].copy()

    if ctx.author_keys is not None:
        have = ctx.author_keys
        miss = [(sr, a) not in have for sr, a in zip(af["SR"], af["AuthorID"])]
        fix = [ctx.person_to_author.get((sr, a)) if m else None
               for sr, a, m in zip(af["SR"], af["AuthorID"], miss)]
        af["AuthorID"] = [f if f else a for f, a in zip(fix, af["AuthorID"])]


    fd = af["_from_dup"].astype(bool)
    own = set(zip(af.loc[~fd, "SR"], af.loc[~fd, "AuthorID"]))
    redundant = fd & pd.Series(list(zip(af["SR"], af["AuthorID"])), index=af.index).isin(own)
    aud["afiliaciones_redundantes_de_duplicados"] = af[redundant].drop(columns=["_from_dup"])
    af = af[~redundant].drop(columns=["_from_dup"]).drop_duplicates().reset_index(drop=True)
    return af, aud


def _read(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, low_memory=False)


def _variants_list(v) -> List[str]:
    """Lee SR_variants (lista JSON)."""
    v = clean(v)
    if not v:
        return []
    if v.startswith("["):
        try:
            return [x for x in json.loads(v) if x]
        except ValueError:
            pass
    return [v]


def consolidate(df: pd.DataFrame, rows: List[int], is_main: pd.Series, lead_key=None) -> pd.Series:
    order = sorted(rows, key=lambda i: (bool(is_main[i]),) + (lead_key(i) if lead_key else ()) +
                   (int(df.loc[i].notna().sum()),), reverse=True)
    out = df.loc[order[0]].copy()
    for i in order[1:]:
        miss = out.isna() | out.astype(str).str.strip().str.lower().isin(NULLS)
        out[miss] = df.loc[i, miss.index[miss]]
    for c in ["ismainarticle", "__is_main", "ismain_wos", "ismain_scopus"]:
        if c in df.columns:
            out[c] = str(df.loc[rows, c].astype(str).str.lower().isin({"true", "1", "1.0"}).any())
    if "sources_merged" in df.columns:
        srcs = sorted({s for v in df.loc[rows, "sources_merged"].dropna() for s in str(v).split(";") if s})
        out["sources_merged"] = ";".join(srcs)
    return out


def canonicalize(art0: pd.DataFrame, cit0: pd.DataFrame, extra: Dict[str, pd.DataFrame]):
    audit: Dict[str, pd.DataFrame] = {}
    art = art0.copy()
    if "SR_variants" not in art.columns:
        art["SR_variants"] = art["SR"].map(clean)
    art["SR"] = art["SR"].map(norm_sr)
    null_rows = art[art["SR"] == ""]
    audit["descartadas_sr_nulo"] = null_rows
    art = art[art["SR"] != ""].copy()

    cit = cit0.copy()
    cit["SR"] = cit["SR"].map(norm_sr)
    cit["SR_ref"] = cit["SR_ref"].map(norm_sr)
    n_cit_null = int(((cit["SR"] == "") | (cit["SR_ref"] == "")).sum())
    cit = cit[(cit["SR"] != "") & (cit["SR_ref"] != "")].reset_index(drop=True)

    corp = Corpus(art, cit)
    never = {frozenset((norm_sr(a), norm_sr(b))) for a, b in MANUAL_NEVER_MERGE}
    clusters, merges, blocked = cluster(corp, never, MANUAL_FORCE_MERGE)


    sr_cluster: Dict[str, int] = {}
    cl_info = []
    row_label: Dict[int, str] = {}
    discarded_rows: List[Tuple[int, str]] = []
    used_labels: Set[str] = set()
    split_log, map_rows = [], []

    for ci, srs in enumerate(clusters):
        for sr in srs:
            sr_cluster[sr] = ci
        base = canonical_label(corp, srs)
        works, row_work, dom, disc = split_works(corp, srs)
        for i in disc:
            dom_w = works[dom] if works and dom is not None else None
            kept_t = sorted(t for t in dom_w.titles if not t.startswith("__MAIN_"))[:1] if dom_w else []
            ev = ("articulo_principal" if dom_w and dom_w.main_rows else
                  f"titulo_en_{dom_w.n_edges}_citas_crudas" if dom_w and dom_w.n_edges else
                  "mayoria_de_filas_enriquecidas")
            discarded_rows.append((i, base, kept_t[0] if kept_t else "", ev))
        labels = {}
        for wi, w in enumerate(works):
            if wi == dom:
                lab = base
            else:
                d = next((corp.dois[r] for r in w.main_rows + w.rows if corp.dois[r]), "")
                t = next((t for t in sorted(w.titles) if not t.startswith("__MAIN_")), "")
                lab = f"{base} [DOI:{d.upper()}]" if d else f"{base} [T:{short_title(t)}]"

            used_labels.add(lab)
            labels[wi] = lab
            w.label = lab
        if not works:
            used_labels.add(base)
        for i, wi in row_work.items():
            row_label[i] = labels[wi]
        cl_info.append({"base": base, "works": works, "dom": dom, "srs": srs})
        if len(works) > 1:
            for wi, w in enumerate(works):
                split_log.append({
                    "SR_base": base, "SR_obra": w.label, "dominante": wi == dom,
                    "citas_con_titulo": w.n_edges, "es_principal": bool(w.main_rows),
                    "titulos": " | ".join(sorted(t for t in w.titles if not t.startswith("__MAIN_")))[:500],
                    "variantes": " | ".join(srs),
                })
        for sr in srs:
            map_rows.append({"SR_original": sr, "SR_canonico": base, "n_variantes": len(srs),
                             "n_obras": max(1, len(works)), "citas_originales": corp.nodes[sr].cites})

    def work_of_title(ci: int, t: str) -> Optional[str]:
        info = cl_info[ci]
        if not info["works"]:
            return info["base"]
        if t:
            best, bw = 0.0, None
            for w in info["works"]:
                s = best_sim({t}, w.titles)
                if s > best:
                    best, bw = s, w
            if bw is not None and best >= TITLE_WORK:
                return bw.label
        return None

    def default_label(ci: int) -> str:
        info = cl_info[ci]
        return info["works"][info["dom"]].label if info["works"] else info["base"]


    new_edges, default_edges = [], []
    for c, r in cit[["SR", "SR_ref"]].itertuples(index=False):

        cr = sr_cluster[r]
        t = corp.edge_title.get((c, r), "")
        lab_r = work_of_title(cr, t)
        if lab_r is None:
            lab_r = default_label(cr)
            if len(cl_info[cr]["works"]) > 1:
                default_edges.append({"SR": c, "SR_ref": r, "asignado_a": lab_r, "lado": "citado"})

        cc = sr_cluster[c]
        main_works = [w for w in cl_info[cc]["works"] if w.main_rows]
        if len(main_works) <= 1:
            labs_c = [default_label(cc) if not main_works else main_works[0].label]
        else:
            hit = set(corp.edge_rows.get((c, r), []))
            labs_c = [w.label for w in main_works if hit & set(w.main_rows)]
            if not labs_c:
                no_refs = [w for w in main_works if not any(corp.raw_refs.get(i) for i in w.main_rows)]
                labs_c = [no_refs[0].label] if len(no_refs) == 1 else [default_label(cc)]
                default_edges.append({"SR": c, "SR_ref": r, "asignado_a": labs_c[0], "lado": "citante"})
        for lc in labs_c:
            new_edges.append((lc, lab_r))


    work_titles = {w.label: {t for t in w.titles if not t.startswith("__MAIN_")}
                   for info in cl_info for w in info["works"]}
    keep_rows = [i for i in art.index if i in row_label]
    groups = defaultdict(list)
    for i in keep_rows:
        groups[row_label[i]].append(i)
    variants_by_label = defaultdict(set)
    for i in keep_rows:
        variants_by_label[row_label[i]].update(_variants_list(art.at[i, "SR_variants"]))
    recs = []
    for lab, rows in groups.items():
        wt = work_titles.get(lab, set())
        rec = consolidate(art, rows, corp.is_main,
                          lead_key=lambda i: (bool(wt) and valid_title(corp.titles[i])
                                              and best_sim({corp.titles[i]}, wt) >= TITLE_WORK,
                                              corp.plaus.get(i, 0)))
        rec["SR"] = lab
        d = next((corp.dois[i] for i in sorted(rows, key=lambda i: not corp.is_main[i]) if corp.dois[i]), "")
        rec["work_id"] = f"doi:{d}" if d else f"sr:{lab}"
        rec["SR_variants"] = json.dumps(sorted(variants_by_label[lab]), ensure_ascii=False)
        kq = parse_sr(lab)
        rec["quality_flag"] = ("anonymous" if kq.surname in ANONYMOUS else
                               "malformed" if not kq.surname or kq.year is None else
                               "no_title" if not valid_title(norm_title(rec.get("title", ""))) else "ok")
        recs.append(rec)
    art_out = pd.DataFrame(recs).reset_index(drop=True)
    dup_w = art_out["work_id"].duplicated(keep=False)
    art_out.loc[dup_w, "work_id"] = "sr:" + art_out.loc[dup_w, "SR"]
    first = ["SR", "work_id", "SR_variants", "quality_flag"]
    cols = first + [c for c in art_out.columns if c not in first]
    art_out = art_out[cols]
    valid = set(art_out["SR"])

    disc_df = art.loc[[d[0] for d in discarded_rows]].copy()
    disc_df.insert(0, "evidencia_del_conservado", [d[3] for d in discarded_rows])
    disc_df.insert(0, "titulo_conservado", [d[2] for d in discarded_rows])
    disc_df.insert(0, "SR_canonico_del_cluster", [d[1] for d in discarded_rows])
    audit["descartadas_metadatos_en_conflicto"] = disc_df


    e = pd.DataFrame(new_edges, columns=["SR", "SR_ref"])
    n_e0 = len(e)
    orph = e[~e["SR"].isin(valid)]
    e = e[e["SR"].isin(valid)]
    selfl = e[e["SR"] == e["SR_ref"]]
    e = e[e["SR"] != e["SR_ref"]]
    n_before_dd = len(e)
    e = e.drop_duplicates().reset_index(drop=True)
    audit["citas_huerfanas"] = orph
    audit["autobucles_eliminados"] = selfl
    audit["citas_asignadas_por_defecto"] = pd.DataFrame(default_edges)


    sr_to_label = {}
    for info in cl_info:
        for sr in info["srs"]:
            sr_to_label[sr] = default_label(sr_cluster[sr])
    discarded_set = {d[0] for d in discarded_rows}
    child_ctx = ChildContext(corp, art, cl_info, sr_cluster, row_label, discarded_set, sr_to_label)
    extra_out = {}
    au_key_map = {}
    if "All_ArticleAuthor" in extra:
        au_out, au_key_map, au_audit = process_authors(extra["All_ArticleAuthor"], child_ctx, valid)
        extra_out["All_ArticleAuthor"] = au_out
        audit.update(au_audit)
    if "All_Affiliation" in extra:
        af_out, af_audit = process_affiliations(extra["All_Affiliation"], child_ctx, valid, au_key_map)
        extra_out["All_Affiliation"] = af_out
        audit.update(af_audit)
    for name, df in extra.items():
        if name in extra_out:
            continue
        d = df.copy()
        d["SR"] = d["SR"].map(norm_sr).map(lambda s: sr_to_label.get(s, s))
        extra_out[name] = d[d["SR"].isin(valid)].drop_duplicates().reset_index(drop=True)

    audit["fusiones"] = pd.DataFrame(merges, columns=["SR_a", "SR_b", "evidencia"])
    audit["fusiones_bloqueadas"] = pd.DataFrame(blocked, columns=["SR_a", "SR_b", "evidencia", "motivo"])
    audit["obras_separadas"] = pd.DataFrame(split_log)
    audit["doi_descartados_por_compartidos"] = pd.DataFrame({"doi": sorted(corp.junk_dois)})
    cmap = pd.DataFrame(map_rows)

    stats = {
        "nodos_SR_entrada": len(corp.nodes),
        "clusters": len(clusters),
        "variantes_unificadas": int(sum(len(c) - 1 for c in clusters)),
        "fusiones_por_evidencia": dict(Counter(m[2] for m in merges)),
        "fusiones_bloqueadas": dict(Counter(b[3].split(":")[0] for b in blocked)),
        "clusters_con_varias_obras": int(sum(len(i["works"]) > 1 for i in cl_info)),
        "obras_desambiguadas_extra": int(sum(max(0, len(i["works"]) - 1) for i in cl_info)),
        "All_Articles": {"antes": len(art0), "despues": len(art_out), "sr_nulo": len(null_rows),
                         "filas_metadatos_conflicto": len(discarded_rows)},
        "All_Citation": {"antes": len(cit0), "despues": len(e), "nulas": n_cit_null,
                         "aristas_generadas": n_e0, "huerfanas": len(orph), "autobucles": len(selfl),
                         "duplicadas": n_before_dd - len(e),
                         "asignadas_por_defecto": len(default_edges)},
    }
    return art_out, e, extra_out, cmap, audit, stats


_CASOS_FUENTE = [
    ("VASWANI A, 2017, ADV NEUR IN", "VASWANI A, 2017, ADV NEURAL INFORM PR", True),
    ("VASWANI A, 2017, P 31 C NEURAL INFORM", "VASWANI A, 2017, ADV NEURAL INFORM PR", True),
    ("BOSTROM NICK, 2014, SUPERINTELLIGENCE: PATHS", "BOSTROM N, 2014, SUPERINTELLIGENCE", True),
    ("RIBEIRO MT, 2016, KDD'16: PROCEEDINGS OF THE 22ND ACM SIGKDD INTERNATIONAL CONFERENCE",
     "RIBEIRO MT, 2016, P 22 ACM SIGKDD INT", True),
    ("SAMEK W, 2019, EXPLAINABLE AI INTER", "SAMEK W, 2019, EXPLAINABLE AI: INTERPRETING", True),
    ("POWELL WW, 1996, ADMIN SCI QUART", "POWELL W, 1996, ADM SCI Q", True),
    ("MARCH JG, 1991, ORGAN SCI", "MARCH J, 1991, ORGAN SCI", True),
    ("X A, 2000, STRATEG MANAGE J", "X A, 2000, STRATEGIC MANAGEMENT JOURNAL", True),
    ("X A, 2000, J MARKETING RES", "X A, 2000, JOURNAL OF MARKETING RESEARCH", True),
    ("G V, 2008, PHYS REV LETT", "G V, 2008, PHYS REV A", False),
    ("W JY, 2025, GREEN ANAL CHEM", "W JY, 2025, ANAL CHEM", False),
    ("X A, 2000, SOCIOL REV", "X A, 2000, AM SOCIOL REV", False),
    ("X A, 2000, J FINANC", "X A, 2000, J FINANC ECON", False),
    ("X A, 2000, ACAD MANAGE J", "X A, 2000, ACAD MANAGE REV", False),
    ("X A, 2000, J BUS RES", "X A, 2000, J BUS VENTURING", False),
    ("X A, 2000, AM ECON REV", "X A, 2000, AM ECON J", False),
    ("DAVIS FD, 1989, MIS QUART", "DAVIS FD, 1989, MANAGE SCI", False),
    ("PERRIGO B, 2023, TIME 0110", "PERRIGO B, 2023, TIME 0501", False),
    ("HSU D, 2007, RES POLICY", "HSU J, 2007, RES POLICY", False),
    ("GOODFELLOW IJ, 2015, ARXIV", "GOODFELLOW IANJ, 2015, CORR ABS14126572", True),
    ("X A, 2020, ARXIV PREPRINT ARXIV:2003.00295", "X A, 2020, ARXIV:2101.00001", False),
    ("X A, 2020, ARXIV:2003.00295", "X A, 2020, ARXIV200300295", True),
    ("WU AJ, 1997, AIPLA QJ", "WU ANDREWJ, 1997, AIPLA Q J", True),
    ("COHEN JP COHEN, 1975, APPL MULTIPLE REGRES", "COHEN JP, 1975, APPL MULTIPLE REGRES", True),
    ("ANONYMOUS, 2019, ETHICS GUIDELINES FOR TRUSTWORTHY AI",
     "ANONYMOUS, 2019, ETHICS GUIDELINES FOR TRUSTWORTHY AI | SHAPING EUROPE'S DIGITAL FUTURE", True),
    ("ANONYMOUS, 2023, ARTIFICIAL INTELLIGE", "ANONYMOUS, 2023, ARTIFICIAL INTELLIGENCE ACT", False),
]
_CASOS_DOI_ANIO = [("10.1007/s11356-023-31437-0", 2023), ("10.48550/arxiv.1706.03762", 2017),
                   ("10.1016/j.respol.2007.01.006", 2007), ("10.1007/978-94-017-1944-5_4", None),
                   ("10.2307/2393553", None)]
_CASOS_TEXTO = [
    ("АЛЕКСАНДРОВНА С, 2018, TRENDS BIOTECHNOL", "ALEKSANDROVNA S, 2018, TRENDS BIOTECHNOL"),
    ("ΠΡΩΤΟΓΕΡΟΥ Α, 2017, RES POLICY", "PROTOGEROU A, 2017, RES POLICY"),
    ("MUÑOZ R, 2019, X", "MUNOZ R, 2019, X"),
    ("MARCH J G, 2006, X", "MARCH JG, 2006, X"),
]


def _misma_obra_por_sr(a: str, b: str) -> bool:
    na, nb = Node(norm_sr(a), parse_sr(norm_sr(a))), Node(norm_sr(b), parse_sr(norm_sr(b)))
    lk = link(na, nb)
    return bool(lk) and cannot(na, nb, set()) is None


def autoprueba() -> bool:
    fallos = []
    for a, b, esperado in _CASOS_FUENTE:
        if _misma_obra_por_sr(a, b) != esperado:
            fallos.append(f"{a}  <>  {b}  (esperado {'unir' if esperado else 'separar'})")
    for d, esperado in _CASOS_DOI_ANIO:
        if doi_year(d) != esperado:
            fallos.append(f"año del DOI {d} -> {doi_year(d)} (esperado {esperado})")
    for x, esperado in _CASOS_TEXTO:
        if norm_sr(x) != esperado:
            fallos.append(f"normalización {x!r} -> {norm_sr(x)!r} (esperado {esperado!r})")

    filas = [
        ("MIKOLOVX T, 2013, ARXIV", "Efficient estimation of word representations in vector space"),
        ("MIKOLOVX T, 2013, ADV NEURAL INFORM PR", "Distributed representations of words and phrases and their compositionality"),
        ("SEARLEX J, 1980, BEHAV BRAIN SCI", "Minds, brains, and programs"),
        ("SEARLEX JR, 1980, BEHAV BRAIN SCI", "Intrinsic intentionality"),
        ("VASWANIX A, 2017, ADV NEUR IN", "Graptolite paleobiology of the lower ordovician"),
        ("VASWANIX A, 2017, ADV NEURAL INFORM PR", "Attention is all you need"),
        ("VASWANIX A, 2017, P 31 C NEURAL INFORM", ""),
        ("LIX J, 2025, INT REV FINANC ANAL", "Artificial intelligence and supply chain risk"),
        ("LIX JJ, 2025, INT REV FINANC ANAL", "Artificial intelligence and corporate ESG performance"),
        ("DWIVEDIX R, 2023, ARXIV", "An efficient ensemble approach for morphed face detection"),
        ("DWIVEDIX R, 2023, ACM COMPUT SURV", "Explainable AI (XAI): core ideas, techniques, and solutions"),
        ("KAHNEMANX D, 2011, THINKING FAST SLOW", "Thinking, fast and slow"),
        ("KAHNEMANX DANIEL, 2011, THINKING", "Thinking, fast and slow"),
        ("SUNX L, 2021, CELL", "Single-cell landscape of the ecosystem in early-relapse hepatocellular carcinoma"),
        ("SUNX L, 2021, CELL RES", "Dynamic regulation of the immune response by a novel kinase pathway"),
        ("GEISX JR, 2019, CAN ASSOC RADIOL J", "Ethics of artificial intelligence in radiology: summary of the joint statement"),
        ("GEISX JR, 2019, INSIGHTS IMAGING", "Ethics of artificial intelligence in radiology: summary of the joint statement"),
        ("ELOUNDOUX T, 2023, ARXIV", "GPTs are GPTs: labor market impact potential of large language models"),
        ("ELOUNDOUX T, 2024, SCIENCE", "GPTs are GPTs: labor market impact potential of large language models"),
        ("2015, 2015, V52", "The black box society: the secret algorithms that control money and information"),
        ("PASQUALEX F, 2015, BLACK BOX SOC", "The black box society: the secret algorithms that control money and information"),
        ("JIX ZW, 2024, ARXIV", "Survey of hallucination in natural language generation"),
        ("JIX ZW, 2023, ACM COMPUT SURV", "Survey of hallucination in natural language generation"),
        ("ZHAX DC, 2023, ARXIV", "Data-centric AI: perspectives and challenges"),
        ("ZHAX DC, 2023, KDD 23 ACM SIGKDD", "Data-centric AI: techniques and future perspectives"),
        ("PHENEX A, 2010, J MANAGE", "When do acquisitions facilitate technological exploration and exploitation?"),
        ("PHENEX A, 2012, J MANAGE", "When do acquisitions facilitate technological exploration and exploitation?"),
        ("GILSINGX V, 2006, RES POLICY", "Exploration and exploitation in innovation systems: the case of pharmaceutical biotechnology"),
        ("GILSINGX V, 2006, RES POLICY", "Network embeddedness and the exploration of novel technologies"),
        ("GILSINGX V, 2008, RES POLICY", "Network embeddedness and the exploration of novel technologies"),
    ]
    revista = {"VASWANIX A, 2017, ADV NEUR IN": ("ENVIRONMENTAL SCIENCE AND POLLUTION RESEARCH",
                                                  "10.1007/s11356-023-31437-0"),
               "VASWANIX A, 2017, ADV NEURAL INFORM PR": ("NEURAL INFORMATION PROCESSING SYSTEMS",
                                                          "10.48550/arxiv.1706.03762"),
               "DWIVEDIX R, 2023, ARXIV": ("PATTERN RECOGNITION LETTERS", "10.1016/j.patrec.2024.06.014"),
               "DWIVEDIX R, 2023, ACM COMPUT SURV": ("ACM COMPUTING SURVEYS", "10.1145/3561048"),
               "ELOUNDOUX T, 2023, ARXIV": ("SCIENCE", "10.1126/science.adj0998"),
               "JIX ZW, 2024, ARXIV": ("ACM COMPUTING SURVEYS", "10.1145/3571730")}
    art = pd.DataFrame({"SR": ["C A, 2024, J", "D B, 2024, K"] + [f[0] for f in filas],
                        "ismainarticle": ["True", "True"] + ["False"] * len(filas),
                        "title": ["", ""] + [f[1] for f in filas],
                        "journal": ["", ""] + [revista.get(f[0], ("", ""))[0] for f in filas],
                        "__doi_norm": ["", ""] + [revista.get(f[0], ("", ""))[1] for f in filas]})
    refs_in = [
        "PERRIGO B, 2023, TIME", "PERRIGO B, 2023, TIME 0110", "PERRIGO B, 2023, TIME 0501",
        "RIBEIRO MT, 2020, [NO TITLE CAPTURED]", "RIBEIRO M T, 2020, [NO TITLE CAPTURED]",
        "HALLX BH, 2002, 8773 NBER", "HALLX BH, 2002, OXFORD REV ECON POL",
        "HALLX BH, 2002, THE NBER PATENT DATA FILE NBER",
        "BROWNX TB, 2020, ARXIV", "BROWNX TB, 2020, ADV NEUR IN",
        "LIUX Y, 2024, ARXIV", "LIUX YB, 2024, ARXIV", "LIUX A, 2020, J", "LIUX B, 2020, J", "LIUX C, 2020, J",
        "FEUERRIEGELX S, 2024, BUS INFORM SYST ENG+", "FEUERRIEGELX S, 2024, BUS INFORM SYST ENG",
    ] + [f"LIX {c}, 2019, Q" for c in "ABCDEFGHKLM"] + [f[0] for f in filas]
    cit = pd.DataFrame({"SR": ["C A, 2024, J"] * 3 + ["D B, 2024, K"] * (len(refs_in) - 3), "SR_ref": refs_in})
    with contextlib_quiet():
        a_out, c_out, _, _, _, _ = canonicalize(art, cit, {})
    refs = set(c_out["SR_ref"])
    vas = a_out[a_out["SR"].str.startswith("VASWANIX")]
    esperado = {
        "Time sin número ambiguo queda aparte": {"PERRIGO B, 2023, TIME", "PERRIGO B, 2023, TIME 0110",
                                                  "PERRIGO B, 2023, TIME 0501"} <= refs,
        "[NO TITLE CAPTURED] se une con su variante": sum("RIBEIRO" in r for r in refs) == 1,
        "dos preprints para una publicación: no se unen": "HALLX BH, 2002, 8773 NBER" in refs,
        "preprint único se une a su publicación": "BROWNX TB, 2020, ARXIV" not in refs,
        "arXiv + apellido frecuente: Y y YB no se unen": {"LIUX Y, 2024, ARXIV", "LIUX YB, 2024, ARXIV"} <= refs,
        "preprint con título distinto no se une (word2vec vs NIPS)": "MIKOLOVX T, 2013, ARXIV" in refs,
        "títulos enriquecidos distintos NO bloquean variantes del SR (Searle J/JR)":
            sum(r.startswith("SEARLEX") for r in refs) == 1,
        "preprint con enriquecimiento implausible sí se une (Dwivedi arXiv -> ACM CSUR)":
            "DWIVEDIX R, 2023, ARXIV" not in refs,
        "libro truncado con título idéntico se une (THINKING / THINKING FAST SLOW)":
            sum(r.startswith("KAHNEMANX") for r in refs) == 1,
        "revistas de una familia con títulos distintos NO se unen (CELL / CELL RES)":
            sum(r.startswith("SUNX L") for r in refs) == 2,
        "copublicación en dos revistas NO se une (GEIS 2019)": sum(r.startswith("GEISX") for r in refs) == 2,
        "preprint publicado al año siguiente se une (arXiv 2023 -> Science 2024)":
            sum(r.startswith("ELOUNDOUX") for r in refs) == 1,
        "SR malformado con título idéntico se une a su obra (2015, 2015, V52 -> PASQUALE)":
            "2015, 2015, V52" not in refs,
        "'+' final de WoS se normaliza": sum(r.startswith("FEUERRIEGELX") for r in refs) == 1,
        "arXiv posterior a su revista, con título idéntico, se une (JI ZW 2024 -> 2023)":
            sum(r.startswith("JIX") for r in refs) == 1,
        "preprint con título parecido pero distinto NO se une (ZHA 2023)":
            sum(r.startswith("ZHAX") for r in refs) == 2,
        "SR_variants es una lista JSON válida": all(json.loads(v) is not None for v in a_out["SR_variants"]),
        "publicación anticipada (2010 en línea / 2012 impresa) con mismo título se une":
            sum(r.startswith("PHENEX") for r in refs) == 1,
        "nodo con títulos contradictorios NO une entre años (GILSING 2006 vs 2008)":
            sum(r.startswith("GILSINGX") for r in refs) == 2,
        "apellido muy frecuente + J/JJ + títulos distintos: no se unen (LI J vs LI JJ)":
            {"LIX J, 2025, INT REV FINANC ANAL", "LIX JJ, 2025, INT REV FINANC ANAL"} <= refs,
        "fila conservada = título con más respaldo (no el enriquecimiento erróneo)":
            len(vas) == 1 and "ATTENTION" in str(vas["title"].iloc[0]).upper(),
    }
    fallos += [k for k, ok in esperado.items() if not ok]
    total = len(_CASOS_FUENTE) + len(_CASOS_TEXTO) + len(_CASOS_DOI_ANIO) + len(esperado)
    if fallos:
        print(f"AUTOPRUEBA DE REGLAS: {total - len(fallos)}/{total} OK. FALLAN:")
        for f in fallos:
            print("   -", f)
    else:
        print(f"Autoprueba de reglas: {total}/{total} OK")
    return not fallos


class contextlib_quiet:
    def __enter__(self):
        import io
        self._old, sys.stdout = sys.stdout, io.StringIO()

    def __exit__(self, *a):
        sys.stdout = self._old


def acceptance(art_out: pd.DataFrame, cit_out: pd.DataFrame, extra_out: Dict[str, pd.DataFrame]):
    res = {}

    valid = set(art_out["SR"])
    res["sr_nulos"] = int((art_out["SR"].fillna("") == "").sum())
    res["sr_duplicados"] = int(art_out["SR"].duplicated().sum())
    res["work_id_duplicados"] = int(art_out["work_id"].duplicated().sum())
    res["autobucles"] = int((cit_out["SR"] == cit_out["SR_ref"]).sum())
    res["aristas_duplicadas"] = int(cit_out.duplicated().sum())
    res["huerfanos_citante"] = int((~cit_out["SR"].isin(valid)).sum())
    for name, d in extra_out.items():
        res[f"huerfanos_{name}"] = int((~d["SR"].isin(valid)).sum())
        res[f"duplicados_{name}"] = int(d.duplicated().sum())
    if "All_ArticleAuthor" in extra_out and "AuthorOrder" in extra_out["All_ArticleAuthor"].columns:
        au = extra_out["All_ArticleAuthor"]
        o = au["AuthorOrder"].map(_order)
        res["autores_repetidos_misma_posicion"] = int(au[o.notna()].assign(_o=o).duplicated(["SR", "_o"]).sum())
        res["_misma_persona_dos_veces_en_obra"] = int(
            au[au["AuthorID"].astype(str).str.match(r"^(ORCID|OA):")].duplicated(["SR", "AuthorID"]).sum())
        if "All_Affiliation" in extra_out:
            ka = set(zip(au["SR"], au["AuthorID"]))
            af = extra_out["All_Affiliation"]

            res["_afiliaciones_sin_autor"] = int(sum((s_, a_) not in ka for s_, a_ in zip(af["SR"], af["AuthorID"])))

    corp = Corpus(art_out.copy(), cit_out.copy())
    never = {frozenset((norm_sr(a), norm_sr(b))) for a, b in MANUAL_NEVER_MERGE}
    _, merges, blocked = cluster(corp, never, [])
    res["fusiones_pendientes"] = len(merges)
    res["_pendientes"] = merges[:50]
    res["_pares_compatibles_justificados"] = len(blocked)
    return res


def resumen_huerfanas(audits) -> Tuple[int, List[str]]:
    """Citas descartadas porque el citante no está en All_Articles: (total, citantes)."""
    d = [x for x in audits.get("citas_huerfanas", []) if len(x)]
    if not d:
        return 0, []
    sr = pd.concat(d, ignore_index=True)["SR"]
    return len(sr), list(sr.value_counts().index)


def _pct(a, b):
    return f"{(a - b) / a * 100:6.2f}%" if a else "   n/a"


def print_report(art0, cit0, extra0, art, cit, extra, pass_stats, acc, aud_dir, top):
    line = "=" * 92
    p1 = pass_stats[0]
    ev = Counter()
    blk = Counter()
    for st in pass_stats:
        ev.update(st["fusiones_por_evidencia"])
    blk.update(pass_stats[-1]["fusiones_bloqueadas"])
    n_var = sum(st["variantes_unificadas"] for st in pass_stats)
    n_split = sum(st["obras_desambiguadas_extra"] for st in pass_stats)
    n_disc = sum(st["All_Articles"]["filas_metadatos_conflicto"] for st in pass_stats)
    n_dup = sum(st["All_Citation"]["duplicadas"] for st in pass_stats)
    n_def = sum(st["All_Citation"]["asignadas_por_defecto"] for st in pass_stats)

    print(line)
    print("BibFusion - canonicalización de identificadores (issue #84)")
    print(line)
    print(f"{'Tabla':<34}{'Antes':>10}{'Después':>10}{'Eliminadas':>12}{'Reducción':>11}")
    rows = [("All_Articles (filas)", len(art0), len(art)),
            ("All_Citation (aristas)", len(cit0), len(cit)),
            ("All_Citation (referencias únicas)", cit0["SR_ref"].nunique(), cit["SR_ref"].nunique())]
    for name in extra0:
        rows.append((f"{name} (filas)", len(extra0[name]), len(extra[name])))
    for n, a, b in rows:
        print(f"{n:<34}{a:>10,}{b:>10,}{a - b:>12,}{_pct(a, b):>11}")

    print("\nIdentificadores")
    print(f"  SR distintos en la entrada          : {p1['nodos_SR_entrada']:,}")
    print(f"  Variantes unificadas en un SR único : {n_var:,}  (por título {ev.get('titulo', 0):,} | "
          f"por SR {ev.get('sr', 0):,} | preprint->publicado {ev.get('preprint', 0):,} | por DOI {ev.get('doi', 0):,})")
    print(f"  SR que nombraban varias obras       : {n_split:,} obras separadas con SR desambiguado")
    print(f"  Fusiones bloqueadas (con motivo)    : {sum(blk.values()):,}  {dict(blk)}")
    print(f"  Artículos con work_id basado en DOI : {art['work_id'].str.startswith('doi:').mean() * 100:.1f}%")

    print("\nLimpieza derivada")
    print(f"  Citas duplicadas (misma cita en WoS y Scopus) eliminadas : {n_dup:,}")
    print(f"  Filas con metadatos enriquecidos erróneos descartadas    : {n_disc:,}")
    print(f"  Citas asignadas a la obra dominante por falta de evidencia: {n_def:,}")
    print(f"  Pasadas hasta punto fijo                                 : {len(pass_stats)}")

    print("\nPrueba de aceptación")
    for k, v in acc.items():
        if not k.startswith("_"):
            print(f"  [{'OK' if v == 0 else 'REVISAR':<7}] {k:<36}: {v}")

    if "_afiliaciones_sin_autor" in acc:
        ka0 = set()
        if "All_ArticleAuthor" in extra0 and "All_Affiliation" in extra0:
            a0 = extra0["All_ArticleAuthor"]
            ka0 = set(zip(a0["SR"], a0["AuthorID"]))
            f0 = extra0["All_Affiliation"]
            n0 = sum((s_, a_) not in ka0 for s_, a_ in zip(f0["SR"], f0["AuthorID"]))
            print(f"  [INFO   ] afiliaciones cuyo AuthorID no está en autores: {n0:,} en el crudo -> "
                  f"{acc['_afiliaciones_sin_autor']:,} (problema de origen; la limpieza no lo aumenta)")
    print("\nTop 15 referencias más citadas (antes -> después)")
    for sr, r in top.head(15).iterrows():
        print(f"  {r['citas_antes']:>4} -> {r['citas_despues']:>4}  {sr}")
    print(f"\nAuditoría completa en: {aud_dir}")


def run(in_dir, out_dir, articles="All_Articles.csv", citation="All_Citation.csv", max_passes=5):
    in_dir, out_dir = Path(in_dir), Path(out_dir)
    if in_dir.resolve() == out_dir.resolve():
        raise ValueError("OUT_DIR debe ser distinto de IN_DIR (no se sobrescriben los crudos).")
    out_dir.mkdir(parents=True, exist_ok=True)
    aud_dir = out_dir / "audit_issue84"
    aud_dir.mkdir(exist_ok=True)

    if not autoprueba():
        print("[AVISO] Alguna regla no se comporta como se espera; revisa antes de usar la salida.\n")
    art0 = _read(in_dir / articles)
    cit0 = _read(in_dir / citation)
    extra0 = {}
    for name in ["All_ArticleAuthor", "All_Affiliation"]:
        p = in_dir / f"{name}.csv"
        if p.exists():
            extra0[name] = _read(p)


    art, cit, extra = art0, cit0, extra0
    audits = defaultdict(list)
    audit_names: Set[str] = set()
    composed: Dict[str, str] = {}
    pass_stats = []
    prev_sig = None
    for p in range(1, max_passes + 1):
        art, cit, extra, cmap, audit, stats = canonicalize(art, cit, extra)
        step = dict(zip(cmap["SR_original"], cmap["SR_canonico"]))
        composed = {o: step.get(c, c) for o, c in composed.items()}
        for o, c in step.items():
            composed.setdefault(o, c)
        audit_names.update(audit)
        for k, d in audit.items():
            if len(d):
                audits[k].append(d.assign(pasada=p))
        stats["pasada"] = p
        pass_stats.append(stats)
        print(f"[pasada {p}] variantes unificadas={stats['variantes_unificadas']}, "
              f"obras separadas={stats['obras_desambiguadas_extra']}, "
              f"filas descartadas={stats['All_Articles']['filas_metadatos_conflicto']}")
        sig = (frozenset(art["SR"]), frozenset(map(tuple, cit[["SR", "SR_ref"]].values)))
        if p > 1 and sig == prev_sig:
            break
        prev_sig = sig

    n_huerf, citantes_huerf = resumen_huerfanas(audits)
    acc = acceptance(art, cit, extra)
    ok = all(v == 0 for k, v in acc.items() if not k.startswith("_"))

    art.to_csv(out_dir / "All_Articles.csv", index=False)
    cit.to_csv(out_dir / "All_Citation.csv", index=False)
    for name, d in extra.items():
        d.to_csv(out_dir / f"{name}.csv", index=False)
    pd.DataFrame(sorted(composed.items()), columns=["SR_original", "SR_canonico"]).to_csv(
        out_dir / "SR_canonical_map.csv", index=False)
    for k in audit_names - set(audits):
        (aud_dir / f"{k}.csv").unlink(missing_ok=True)  # informe de una ejecución anterior
    for k, ds in audits.items():
        d = pd.concat(ds, ignore_index=True)
        if k == "fusiones_bloqueadas":
            d = d.drop_duplicates(subset=["SR_a", "SR_b", "motivo"], keep="last")
        d.to_csv(aud_dir / f"{k}.csv", index=False)

    before = cit0["SR_ref"].map(norm_sr).value_counts()
    after = cit["SR_ref"].value_counts()
    top = pd.DataFrame({"citas_antes": before, "citas_despues": after}).fillna(0).astype(int)
    top = top.sort_values("citas_despues", ascending=False)
    top.head(50).to_csv(aud_dir / "top50_antes_despues.csv")

    summary = {
        "pasadas": pass_stats,
        "aceptacion": {k: v for k, v in acc.items() if not k.startswith("_")},
        "pares_compatibles_no_unidos_justificados": acc["_pares_compatibles_justificados"],
        "All_Articles": {"antes": len(art0), "despues": len(art)},
        "All_Citation": {"antes": len(cit0), "despues": len(cit)},
        "citas_descartadas_sin_citante": {"citas": n_huerf, "citantes": len(citantes_huerf)},
        "ok": ok,
    }
    (aud_dir / "resumen.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print_report(art0, cit0, extra0, art, cit, extra, pass_stats, acc, aud_dir, top)
    print(f"\nACEPTACIÓN issue #84: {'OK' if ok else 'FALLA'}")
    if n_huerf:
        print(f"[AVISO] Se descartaron {n_huerf:,} citas de {len(citantes_huerf):,} artículos citantes que no están "
              f"en All_Articles. Revisa la entrada; detalle en {aud_dir / 'citas_huerfanas.csv'}")
        print("        Ejemplos: " + " | ".join(citantes_huerf[:5]))
    if acc["fusiones_pendientes"]:
        print("Fusiones pendientes:", acc["_pendientes"][:10])
    return ok


def copy_unchanged_tables(in_dir, out_dir) -> List[str]:
    """Copia las tablas All_* que run() no reescribe. Siempre reemplaza la copia anterior."""
    in_dir, out_dir = Path(in_dir), Path(out_dir)
    propias = {"All_Articles.csv", "All_Citation.csv", "All_ArticleAuthor.csv", "All_Affiliation.csv"}
    copiadas = []
    for p in sorted(in_dir.glob("All_*.csv")):
        if p.name not in propias:
            shutil.copy(p, out_dir / p.name)
            copiadas.append(p.name)
    return copiadas


def resolver_entrada(carpeta: str, ejecucion: str = ""):
    """Devuelve (carpeta con las tablas crudas, aviso)."""
    base = str(carpeta).strip() or str(ejecucion).strip()
    if not base:
        return None, ("Define CARPETA_EJECUCION al inicio del código (o corre antes BibFusion en este "
                      "notebook para tener la variable EJECUCION) y vuelve a ejecutar la celda.")
    p = Path(base)
    cands = [p, p / "all_data_wos_scopus"]
    for c in cands:
        if (c / "All_Articles.csv").exists():
            if (c / "audit_issue84").exists() or c.name.endswith("_canonical"):
                raise ValueError(f"{c} es una SALIDA ya limpia. Apunta a la carpeta de ejecución o a all_data_wos_scopus.")
            if (c / "backup_pre_v3" / "All_Articles.csv").exists():
                return c / "backup_pre_v3", (f"[AVISO] {c.name} fue modificada por la v3.3; se usan las tablas crudas "
                                             f"de {c / 'backup_pre_v3'}")
            return c, ""
    raise FileNotFoundError(f"No encuentro All_Articles.csv en {p} ni en {p / 'all_data_wos_scopus'}")


def carpeta_salida(entrada: Path, salida: str = "") -> Path:
    """Carpeta de salida por defecto: <entrada>_canonical."""
    if str(salida).strip():
        return Path(salida)
    datos = entrada.parent if entrada.name == "backup_pre_v3" else entrada
    return datos.parent / f"{datos.name}_canonical"


def _in_notebook() -> bool:
    return "ipykernel" in sys.modules or any(a.endswith(".json") and "kernel" in a for a in sys.argv)


if __name__ == "__main__":
    if _in_notebook():
        _in, _aviso = resolver_entrada(CARPETA_EJECUCION, globals().get("EJECUCION", ""))
        if _in is None:
            print(_aviso)
        else:
            if _aviso:
                print(_aviso)
            _out = carpeta_salida(_in, CARPETA_SALIDA)
            print(f"Entrada : {_in}\nSalida  : {_out}\n")

            IN_DIR, OUT_DIR = str(_in), str(_out)
            ok = run(_in, _out)
    elif len(sys.argv) >= 3:
        sys.exit(0 if run(sys.argv[1], sys.argv[2]) else 1)
    else:
        print(__doc__)
