#!/usr/bin/env python3
"""
neve_confronto.py — confronto della neve tra le stazioni ARPA dell'Alta Valtellina
(Oga S.Colombano 2300 m, Val Pola 2114 m, Cancano 1948 m) stagione per stagione.

INPUT   dati/Oga_giornaliero.csv, dati/ValPola_giornaliero.csv, dati/Cancano_giornaliero.csv
        (scripts/valpola_storico.py: misure ARPA + stime neve fresca / acqua equivalente)
OUTPUT  dati/neve_confronto.json  (letto da neve_confronto.html)

Tutto cio' che non e' altezza neve, temperatura o pluviometro e' una STIMA (vedi valpola_storico.py).
Stagione = 1 settembre -> 31 agosto (etichetta = anno di inizio).

CONTROLLO QUALITA' (dati guasti -> MANCANTI, mai zero; elencati nel JSON)
  - pluviometro a 0 per >= 30 giorni con Tmedia > 2 C;
  - altezza neve identica per >= 10 giorni con manto > 5 cm (sensore bloccato);
  - altezza neve < 1 cm per >= 20 giorni dic-mar con Tmedia < -2 C (sensore a zero in pieno inverno);
  - CONFRONTO TRA STAZIONI: altezza neve < 1 cm per >= 15 giorni dic-mar mentre una stazione PIU' BASSA
    ha >= 20 cm negli stessi giorni (la neve non puo' mancare piu' in alto).
STAGIONE COMPLETA: altezza neve presente per >= 70% dei giorni nov-mag, stima neve per >= 50% di essi.

METRICHE per stagione: altezza max e data, giorni con neve al suolo (>= 5 cm), inizio/fine del manto
continuo (>= 30 giorni, buchi <= 2), neve fresca e sua acqua, acqua massima nel manto (altezza x densita'
mensile CNM Bormio interpolata), fusione (bilancio a gradi-giorno 4 mm/C/giorno, rilascio quando il
sensore vede suolo nudo), data del 50% della fusione, giorni dal massimo d'acqua nel manto alla fine
del manto (durata della fusione), fusione invernale (dic-feb), giorni di pioggia su neve (pioggia >= 5 mm, manto >= 5 cm,
Tmedia > 0), temperatura media nov-apr e mar-mag. Trend: Mann-Kendall + pendenza di Sen (solo stagioni
complete; un trend si dichiara solo con p < 0,05).
"""

import csv
import json
import math
from datetime import date, datetime, timezone
from pathlib import Path

DATI = Path(__file__).resolve().parents[1] / 'dati'
STATIONS = [  # dalla piu' alta alla piu' bassa
    {'id': 'oga', 'nome': 'Oga S.Colombano', 'quota': 2300, 'file': 'Oga_giornaliero.csv', 'pagina': 'cepina.html'},
    {'id': 'valpola', 'nome': 'Val Pola', 'quota': 2114, 'file': 'ValPola_giornaliero.csv', 'pagina': 'valpola.html'},
    {'id': 'cancano', 'nome': 'Cancano', 'quota': 1948, 'file': 'Cancano_giornaliero.csv', 'pagina': 'cancano.html'},
]
HS_COVER, RUN_MIN, DDF = 5.0, 30, 4.0
SNOW_DENS = {9: 120, 10: 150, 11: 180, 12: 210, 1: 235, 2: 270, 3: 310, 4: 350, 5: 370, 6: 380, 7: 120, 8: 120}


def num(x):
    return float(x) if x not in (None, '') else None


def season(d):
    return d.year if d.month >= 9 else d.year - 1


def doy(d):
    return (d - date(season(d), 9, 1)).days


def dens(d):
    y, m = d.year, d.month
    if d.day >= 15:
        a, ya, b = m, y, m % 12 + 1
        yb = y + 1 if m == 12 else y
    else:
        a = 12 if m == 1 else m - 1
        ya = y - 1 if m == 1 else y
        b, yb = m, y
    t0, t1 = date(ya, a, 15), date(yb, b, 15)
    w = min(1, max(0, (d - t0).days / (t1 - t0).days))
    return SNOW_DENS[a] * (1 - w) + SNOW_DENS[b] * w


def load(st):
    rows = []
    with (DATI / st['file']).open(encoding='utf-8') as fh:
        for r in csv.DictReader(fh, delimiter=';'):
            rows.append({'d': date.fromisoformat(r['data']), 'pp': num(r['precip_mm']), 'tm': num(r['tmean']),
                         'hs': num(r['hs_cm']), 'hn': num(r['hn_cm_stima']), 'swe': num(r['swe_mm_stima']),
                         'pt': num(r['ptot_mm_stima'])})
    return rows


def runs(rows, cond, n):
    out, cur = [], []
    for r in rows:
        if cond(r):
            cur.append(r)
        else:
            if len(cur) >= n:
                out.append(cur)
            cur = []
    if len(cur) >= n:
        out.append(cur)
    return out


def qc_single(rows, qc):
    def tag(rs, why, fields):
        for r in rs:
            for f in fields:
                r[f] = None
        qc.append({'dal': rs[0]['d'].isoformat(), 'al': rs[-1]['d'].isoformat(), 'giorni': len(rs), 'motivo': why})
    for rs in runs(rows, lambda r: r['pp'] == 0 and r['tm'] is not None and r['tm'] > 2, 30):
        tag(rs, 'pluviometro fermo a 0 con temperature sopra zero', ['pp', 'pt'])
    prev = [None]

    def stuck(r):
        ok = r['hs'] is not None and r['hs'] > 5 and prev[0] is not None and abs(r['hs'] - prev[0]) < 0.05
        prev[0] = r['hs']
        return ok
    for rs in runs(rows, stuck, 10):
        tag(rs, 'altezza neve bloccata sullo stesso valore', ['hs', 'hn', 'swe', 'pt'])
    for rs in runs(rows, lambda r: r['hs'] is not None and r['hs'] < 1 and r['tm'] is not None and r['tm'] < -2
                   and r['d'].month in (12, 1, 2, 3), 20):
        tag(rs, 'altezza neve a 0 in pieno inverno con gelo', ['hs', 'hn', 'swe', 'pt'])


def qc_cross(data):
    """Neve a 0 qui mentre una stazione piu' bassa ne ha >= 20 cm: sensore guasto qui."""
    for i, st in enumerate(STATIONS):
        lower = [data[s['id']]['by'] for s in STATIONS[i + 1:]]
        if not lower:
            continue
        rows = data[st['id']]['rows']

        def bad(r):
            if r['hs'] is None or r['hs'] >= 1 or r['d'].month not in (12, 1, 2, 3):
                return False
            return any((b.get(r['d']) or {}).get('hs') is not None and b[r['d']]['hs'] >= 20 for b in lower)
        for rs in runs(rows, bad, 15):
            for r in rs:
                for f in ('hs', 'hn', 'swe', 'pt'):
                    r[f] = None
            data[st['id']]['qc'].append({'dal': rs[0]['d'].isoformat(), 'al': rs[-1]['d'].isoformat(), 'giorni': len(rs),
                                         'motivo': 'neve a 0 mentre una stazione più bassa ne ha almeno 20 cm'})


def seasons(rows):
    S = {}
    W, cur_s = 0.0, None
    for r in rows:
        s = season(r['d'])
        if s != cur_s:
            cur_s, W = s, 0.0
        o = S.setdefault(s, {'s': s, 'hsN': 0, 'novmay': 0, 'hnN': 0, 'hn': 0.0, 'swe': 0.0, 'hsMax': None, 'hsMaxD': None,
                             'days': 0, 'cover': [], 'melt': 0.0, 'meltC': [], 'winterMelt': 0.0, 'peak': None, 'peakD': None,
                             'ros': 0, 'tw': [], 'tsp': [], 'daily_melt': {}})
        m = r['d'].month
        if r['hs'] is not None:
            o['hsN'] += 1
            if m >= 11 or m <= 5:
                o['novmay'] += 1
            if o['hsMax'] is None or r['hs'] > o['hsMax']:
                o['hsMax'], o['hsMaxD'] = r['hs'], r['d']
            on = r['hs'] >= HS_COVER
            o['days'] += on
            o['cover'].append((doy(r['d']), on))
            manto = r['hs'] * dens(r['d']) / 100
            if o['peak'] is None or manto > o['peak']:
                o['peak'], o['peakD'] = manto, r['d']
        if r['hn'] is not None:
            o['hnN'] += 1
            o['hn'] += r['hn']
            o['swe'] += r['swe'] or 0
        # fusione: bilancio a gradi-giorno ancorato al suolo nudo
        W += r['swe'] or 0
        melt = min(W, DDF * max(r['tm'], 0)) if r['tm'] is not None else 0.0
        if r['hs'] is not None and r['hs'] < 1:
            melt = W
        W -= melt
        o['melt'] += melt
        o['meltC'].append((doy(r['d']), o['melt']))
        o['daily_melt'][doy(r['d'])] = melt
        if m in (12, 1, 2):
            o['winterMelt'] += melt
        rain = (r['pt'] - (r['swe'] or 0)) if r['pt'] is not None else None
        if rain is not None and rain >= 5 and r['hs'] is not None and r['hs'] >= HS_COVER and r['tm'] is not None and r['tm'] > 0:
            o['ros'] += 1
        if r['tm'] is not None:
            if m in (11, 12, 1, 2, 3, 4):
                o['tw'].append(r['tm'])
            if m in (3, 4, 5):
                o['tsp'].append(r['tm'])
    out = []
    for o in S.values():
        o['valid'] = o['novmay'] >= 0.7 * 212 and o['hnN'] >= 0.5 * o['hsN'] and o['hsN'] > 0
        o['cover'].sort()
        best, curr, gap = None, None, 0
        for i, on in o['cover']:
            if on:
                curr = [i, i] if curr is None else [curr[0], i]
                gap = 0
            elif curr:
                gap += 1
                if gap > 2:
                    if not best or curr[1] - curr[0] > best[1] - best[0]:
                        best = curr
                    curr, gap = None, 0
        if curr and (not best or curr[1] - curr[0] > best[1] - best[0]):
            best = curr
        start = best[0] if best and best[1] - best[0] + 1 >= RUN_MIN else None
        end = best[1] if start is not None else None
        c50 = next((dd for dd, c in o['meltC'] if c >= o['melt'] / 2), None) if o['melt'] > 20 else None
        # durata della fusione: dal giorno di massima acqua nel manto alla fine del manto continuo
        gf = (end - doy(o['peakD'])) if (end is not None and o['peakD'] is not None and end > doy(o['peakD'])) else None
        f = lambda v, n=1: None if v is None else round(v, n)
        out.append({
            'stagione': o['s'], 'completa': o['valid'],
            'hs_max_cm': f(o['hsMax'], 0), 'data_hs_max': o['hsMaxD'].isoformat() if o['hsMaxD'] else None,
            'giorni_neve': o['days'] if o['hsN'] else None,
            'inizio_manto': start, 'fine_manto': end, 'durata_manto': (end - start + 1) if start is not None else None,
            'neve_fresca_cm': f(o['hn'], 0) if o['hnN'] else None, 'neve_fresca_mm': f(o['swe'], 0) if o['hnN'] else None,
            'acqua_max_manto_mm': f(o['peak'], 0), 'data_acqua_max': o['peakD'].isoformat() if o['peakD'] else None,
            'fusione_mm': f(o['melt'], 0) if o['hnN'] else None, 'data_meta_fusione': c50,
            'giorni_fusione': gf, 'fusione_invernale_mm': f(o['winterMelt'], 0) if o['hnN'] else None,
            'giorni_pioggia_su_neve': o['ros'] if o['hsN'] else None,
            't_nov_apr': f(sum(o['tw']) / len(o['tw'])) if len(o['tw']) > 120 else None,
            't_mar_mag': f(sum(o['tsp']) / len(o['tsp'])) if len(o['tsp']) > 70 else None,
        })
    return sorted(out, key=lambda x: x['stagione'])


def mk_sen(xs, ys):
    p = [(x, y) for x, y in zip(xs, ys) if y is not None]
    n = len(p)
    if n < 8:
        return None
    S, sl = 0, []
    for i in range(n - 1):
        for j in range(i + 1, n):
            d = p[j][1] - p[i][1]
            S += (d > 0) - (d < 0)
            sl.append(d / (p[j][0] - p[i][0]))
    var = n * (n - 1) * (2 * n + 5) / 18
    z = (S - 1) / math.sqrt(var) if S > 0 else (S + 1) / math.sqrt(var) if S < 0 else 0
    pv = math.erfc(abs(z) / math.sqrt(2))
    sl.sort()
    k = len(sl)
    slope = sl[k // 2] if k % 2 else (sl[k // 2 - 1] + sl[k // 2]) / 2
    return {'n': n, 'pendenza_decennio': round(slope * 10, 2), 'p': round(pv, 3), 'significativo': pv < 0.05}


def pearson(a, b):
    p = [(x, y) for x, y in zip(a, b) if x is not None and y is not None]
    if len(p) < 8:
        return None
    mx, my = sum(x for x, _ in p) / len(p), sum(y for _, y in p) / len(p)
    sxy = sum((x - mx) * (y - my) for x, y in p)
    sx = math.sqrt(sum((x - mx) ** 2 for x, _ in p))
    sy = math.sqrt(sum((y - my) ** 2 for _, y in p))
    return {'r': round(sxy / (sx * sy), 2), 'n': len(p)} if sx and sy else None


METRICS = ['hs_max_cm', 'giorni_neve', 'inizio_manto', 'fine_manto', 'durata_manto', 'neve_fresca_cm',
           'acqua_max_manto_mm', 'data_meta_fusione', 'giorni_fusione', 'fusione_invernale_mm',
           'giorni_pioggia_su_neve', 't_nov_apr', 't_mar_mag']


def main():
    data = {}
    for st in STATIONS:
        rows = load(st)
        data[st['id']] = {'rows': rows, 'qc': []}
        qc_single(rows, data[st['id']]['qc'])
    for st in STATIONS:
        data[st['id']]['by'] = {r['d']: r for r in data[st['id']]['rows']}
    qc_cross(data)
    out = {'generato': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%MZ'), 'stazioni': []}
    for st in STATIONS:
        ss = seasons(data[st['id']]['rows'])
        comp = [x for x in ss if x['completa']]
        trends = {m: mk_sen([x['stagione'] for x in comp], [x[m] for x in comp]) for m in METRICS}
        corr = {
            'fine_manto~t_mar_mag': pearson([x['t_mar_mag'] for x in comp], [x['fine_manto'] for x in comp]),
            'giorni_neve~t_nov_apr': pearson([x['t_nov_apr'] for x in comp], [x['giorni_neve'] for x in comp]),
            'data_meta_fusione~t_mar_mag': pearson([x['t_mar_mag'] for x in comp], [x['data_meta_fusione'] for x in comp]),
            'acqua_max_manto~neve_fresca': pearson([x['neve_fresca_cm'] for x in comp], [x['acqua_max_manto_mm'] for x in comp]),
        }
        out['stazioni'].append({**{k: st[k] for k in ('id', 'nome', 'quota', 'pagina')},
                                'qc': data[st['id']]['qc'], 'stagioni': ss, 'trend': trends, 'correlazioni': corr})
        print(f"{st['nome']}: {len(ss)} stagioni, {len(comp)} complete, {len(data[st['id']]['qc'])} tratti scartati")
    (DATI / 'neve_confronto.json').write_text(json.dumps(out, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    print('neve_confronto.json scritto')


if __name__ == '__main__':
    main()
