"""Validación independiente de la canonicalización (issue #84).

No importa canonical_ids.py. Compara All_Citation crudo y limpio:
  T1 citantes conservados
  T2 variantes de iniciales sin unir (J / JG, misma fuente y año)
  T3 un mismo citante con dos SR del mismo autor, año y fuente
  T4 citas sin equivalente en la salida
  T5 SR sin autor creados por la limpieza
  T6 pares sospechosos en el top-100 (revisión manual)

Uso:
    python validate_canonical_ids.py crudo/All_Citation.csv limpio/All_Citation.csv
"""
import re
import sys
import unicodedata
from collections import defaultdict

import pandas as pd
from pathlib import Path


CARPETA_EJECUCION = ""

_TR = str.maketrans({"‐": "-", "‑": "-", "–": "-", "’": "'"})


_CYR = dict(zip("АБВГДЕЁЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯ", ["A", "B", "V", "G", "D", "E", "E", "ZH", "Z", "I", "I", "K",
               "L", "M", "N", "O", "P", "R", "S", "T", "U", "F", "KH", "TS", "CH", "SH", "SHCH", "", "Y", "", "E", "YU", "YA"]))
_GRK = dict(zip("ΑΒΓΔΕΖΗΘΙΚΛΜΝΞΟΠΡΣΤΥΦΧΨΩ", ["A", "V", "G", "D", "E", "Z", "I", "TH", "I", "K", "L", "M", "N", "X",
               "O", "P", "R", "S", "T", "Y", "F", "CH", "PS", "O"]))
_TL = str.maketrans({**_CYR, **_GRK})


def _asc(s):
    s = re.sub("[ΟOο][Υυύ]", "OU", s.upper().translate(_TR)).translate(_TL)
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().upper()


def _parse(r):
    r = re.sub(r"\s*\[(DOI|T):.*\]$", "", _asc(r))
    x = [t.strip() for t in r.split(",")]
    toks = x[0].split()
    ini = ""
    if len(toks) > 1 and len(toks[-1]) <= 3:
        ini = toks.pop()
    while len(toks) > 1 and len(toks[-1]) == 1:
        ini = toks.pop() + ini
    sn = re.sub("[^A-Z]", "", "".join(toks))
    first = re.sub("[^A-Z]", "", toks[0]) if toks else ""
    y = x[1] if len(x) > 1 and re.fullmatch(r"\d{4}", x[1]) else ""
    return sn, ini, y, " ".join(x[2:]), first


def validar(crudo, limpio, auditoria=None):
    raw = pd.read_csv(crudo, dtype=str).fillna("")
    cl = pd.read_csv(limpio, dtype=str).fillna("")
    res = {}

    from pathlib import Path
    aud = Path(auditoria) if auditoria else Path(limpio).parent / "audit_issue84" / "fusiones_bloqueadas.csv"
    justificados = set()
    if aud.exists():
        b = pd.read_csv(aud, dtype=str).fillna("")
        justificados = {frozenset((x, y)) for x, y in zip(b.SR_a, b.SR_b)}
        print(f"Auditoría leída: {aud} ({len(justificados)} pares separados con motivo)\n")

    def show(ok, name, msg):
        res[name] = ok
        print(f"  {'PASA ' if ok else 'FALLA'} {name}: {msg}")

    print(f"Crudo : {len(raw):,} citas | {raw.SR_ref.nunique():,} referencias únicas")
    print(f"Limpio: {len(cl):,} citas | {cl.SR_ref.nunique():,} referencias únicas\n")

    key_c = lambda s: (_parse(s)[4], _parse(s)[2])
    craw, ccl = {key_c(s) for s in raw.SR}, {key_c(s) for s in cl.SR}
    show(craw <= ccl, "T1 citantes conservados", f"{len(craw)} citantes; faltan {len(craw - ccl)}")

    def resid(d):
        g = defaultdict(set)
        for r in set(d.SR_ref):
            if re.search(r"\[(DOI|T):", r):
                continue
            sn, i, y, v, _ = _parse(r)
            if i and v:
                g[(sn, y, v)].add((i, v, sn, y))
        out = []
        for v in g.values():
            ini = {x[0] for x in v}
            if len(ini) > 1 and any(a != b and (a.startswith(b) or b.startswith(a)) for a in ini for b in ini):
                out.append(sorted(v))
        return out
    r0, r1 = resid(raw), resid(cl)
    srs_of = lambda grp: [r for r in set(cl.SR_ref) if not re.search(r"\[(DOI|T):", r)
                          and _parse(r)[0] == grp[0][2] and _parse(r)[2] == grp[0][3] and _parse(r)[3] == grp[0][1]]
    just, sin = [], []
    for grp in r1:
        rs = sorted(srs_of(grp))
        def compat(a, b):
            ia, ib = _parse(a)[1], _parse(b)[1]
            return ia != ib and (ia.startswith(ib) or ib.startswith(ia))
        ok_pairs = all(frozenset((a, b)) in justificados
                       for i, a in enumerate(rs) for b in rs[i + 1:] if compat(a, b))
        (just if ok_pairs and rs else sin).append(rs or grp)
    show(len(sin) == 0, "T2 variantes de iniciales sin justificar",
         f"crudo {len(r0)} grupos -> limpio {len(sin)} (+{len(just)} separados con motivo en la auditoría)")
    for x in sin[:10]:
        print("        ", x)

    def dup(d):
        P = d.SR_ref.map(_parse)
        d = d.assign(k=[(a, b[:1], c) for a, b, c, _, _ in P], br=d.SR_ref.str.contains(r"\[(?:DOI|T):"))
        g = d[~d.br].groupby(["SR", "k"]).SR_ref.agg(lambda s: sorted(set(s)))
        g = g[g.map(len) > 1]
        return [v for v in g if len({_parse(x)[3].split(" ")[0] for x in v}) < len(v)
                and not _parse(v[0])[0].startswith("ANONYM")]
    d0, d1 = dup(raw), dup(cl)
    show(len(d1) <= 0.002 * len(cl), "T3 misma obra 2 veces por citante",
         f"crudo {len(d0)} -> limpio {len(d1)} (sin ANONYMOUS)")
    for v in d1[:10]:
        print("        ", v)

    idx = defaultdict(set)
    for c, r in cl[["SR", "SR_ref"]].itertuples(index=False):
        p = _parse(r)
        idx[key_c(c)].add((p[4], p[2]))
    lost, moved = [], []
    for c, r in raw[["SR", "SR_ref"]].itertuples(index=False):
        if _asc(c) == _asc(r):
            continue
        p = _parse(r)
        s = idx.get(key_c(c), set())
        a, y = p[4], p[2]
        if (a, y) in s or (y and any((a, str(int(y) + d)) in s for d in (-1, 1))):
            continue
        if y and any((a, str(int(y) + d)) in s for d in (-3, -2, 2, 3)):
            moved.append((c, r))
            continue
        lost.append((c, r))
    show(len(lost) <= 0.001 * len(raw), "T4 ninguna cita perdida", f"{len(lost)} de {len(raw):,}")
    if moved:
        print(f"  INFO  T4b citas cuya obra quedó con otro año (±2-3: publicación anticipada o "
              f"documento de trabajo -> revista): {len(moved)} -> revisar muestra")
        for x in moved[:5]:
            print("        ", x)
    for x in lost[:10]:
        print("        ", x)

    noauth_raw = {r for r in set(raw.SR_ref) if re.match(r"^\s*(18|19|20)\d{2}\b", _asc(r))}
    noauth_cl = {r for r in set(cl.SR_ref) if re.match(r"^\s*(18|19|20)\d{2}\b", r)}
    show(len(noauth_cl) <= len(noauth_raw), "T5 SR sin autor creados",
         f"crudo {len(noauth_raw)} -> limpio {len(noauth_cl)}")

    cnt = cl.SR_ref.value_counts()
    top = list(cnt.head(100).index)
    sus = []
    for i, a in enumerate(top):
        for b in top[i + 1:]:
            pa, pb = _parse(a), _parse(b)
            if re.search(r"\[(DOI|T):", a + b):
                continue
            if pa[0] == pb[0] and pa[2] == pb[2] and (pa[1].startswith(pb[1]) or pb[1].startswith(pa[1])):
                sus.append((a, b))
    print(f"  INFO  T6 top-100 pares mismo autor/año para revisar a mano: {len(sus)}")
    for x in sus:
        print("        ", x)
    ok = all(res.values())
    print(f"\nVALIDACIÓN INDEPENDIENTE: {'OK' if ok else 'REVISAR'}")
    return ok


def _rutas_colab(g):
    """Rutas (crudo, limpio) desde IN_DIR/OUT_DIR o la carpeta de ejecución."""
    if str(g.get("IN_DIR", "")).strip() and str(g.get("OUT_DIR", "")).strip():
        return Path(g["IN_DIR"]), Path(g["OUT_DIR"])
    base = str(CARPETA_EJECUCION).strip() or str(g.get("EJECUCION", "")).strip()
    if not base:
        return None, None
    p = Path(base)
    for c in (p, p / "all_data_wos_scopus"):
        if (c / "All_Citation.csv").exists() and not c.name.endswith("_canonical"):
            crudo = c / "backup_pre_v3" if (c / "backup_pre_v3" / "All_Citation.csv").exists() else c
            return crudo, c.parent / f"{c.name}_canonical"
    return None, None


def _in_notebook():
    return "ipykernel" in sys.modules


if __name__ == "__main__":
    if _in_notebook():
        _crudo, _limpio = _rutas_colab(globals())
        if _crudo is None:
            print("Corre primero canonical_ids.py en la celda anterior, o define CARPETA_EJECUCION.")
        elif not (_limpio / "All_Citation.csv").exists():
            print(f"No encuentro la salida limpia en {_limpio}. Corre primero canonical_ids.py.")
        else:
            print(f"Crudo : {_crudo}\nLimpio: {_limpio}\n")
            validar(_crudo / "All_Citation.csv", _limpio / "All_Citation.csv")
    elif len(sys.argv) >= 3:
        sys.exit(0 if validar(sys.argv[1], sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else None) else 1)
