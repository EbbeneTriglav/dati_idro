#!/usr/bin/env python3
"""
valpola_storico.py [valpola|cancano|oga] — storico completo di una stazione neve ARPA
(default Val Pola; Cancano = Valdidentro Cancano, staz. 13, 1948 m: neve 205 dal
2011, temperatura 29, pioggia 20). Testo sotto scritto per Val Pola, uguale per Cancano.

Stazione Valdisotto Val Pola
RTU 004/5 (staz. 82, 2114 m): altezza neve (73), temperatura (26),
precipitazione (22), dal 1988 a oggi, e precipitazione TOTALE STIMATA
(pioggia + neve) giorno per giorno.

PERCHE'
  Val Pola e' la stazione neve di riferimento per Cepina (stessa valle).
  Il pluviometro di Oga S.Colombano non misura la neve; questo script serve
  anche a verificare se il pluviometro di Val Pola fa lo stesso.

FONTE (open data Regione Lombardia, Socrata; id dei dataset dal pacchetto
R ARPALData, url_W_year_par.R)
  - Altezza neve:  <=2010 5kig-ayub, 2011-2020 id9e-7wf3, >=2021 uqbu-tt6m
  - Temperatura:   <=2010 6eu4-4tja, 2011-2020 d4kj-kbpj, >=2021 w9wd-u6jh
  - Precipitazione:<=2010 e7r2-7m84, 2011-2020 2kar-pnuk, >=2021 pstb-pga6
  - ultimi ~7 mesi: dataset realtime 647i-nhxk (a parita' di istante vince lui)
  Orari ARPA = ora solare (UTC+1): giorni e ore sono in ora solare, come gli
  altri file giornalieri ARPA di dati_idro.

OUTPUT
  dati/valpola/orario_<anno>.csv   ora;hs_cm;t_c;pp_mm;n_hs;n_t;n_pp  (archivio)
  dati/ValPola_giornaliero.csv     vedi DAILY_FIELDS (ricalcolato a ogni run)

STIMA NEVE (colonne *_stima; stessa regola di radar-dpc snow_collect.py)
  HS orario = media delle misure dell'ora; mediana mobile su 5 ore (toglie
  rumore e picchi falsi del sensore fino a 2 ore). Neve fresca = crescite di
  almeno 3 cm sul riferimento con T <= 2 C (valore MINIMO: l'assestamento
  durante la nevicata non si vede). Densita' Hedstrom & Pomeroy (1998);
  SWE = HN * rho / 100. Ptot = max(pluviometro, SWE). Sensore neve spento e
  Tmedia >= 5 C -> Ptot = pluviometro (ASSUNZIONE, colonna metodo). Giorno con
  meno del 90% delle ore -> vuoto, mai zero. Anni con sensore neve rumoroso
  (p90 di |dHS| ora-ora > 4 cm, di fatto prima del 2000) -> stima neve vuota.

ESECUZIONE
  Ogni run: rifa' l'anno in corso e completa fino a MAX_YEARS anni mancanti,
  dal piu' vecchio. Il recupero dello storico va avanti da solo, run dopo run.
  Solo stdlib. Secret opzionale SOCRATA_APP_TOKEN (mai stampato).
"""

import csv
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATI = ROOT / 'dati'
# Stazioni neve ARPA gestite (argomento da riga di comando, default valpola)
STATIONS = {
    'valpola': {'label': 'Valdisotto Val Pola RTU 004/5 (staz. 82, 2114 m)', 'dir': 'valpola',
                'daily': 'ValPola_giornaliero.csv', 'sensors': {'hs': '73', 't': '26', 'pp': '22'}, 'first_year': 1988},
    # Cancano: altezza neve solo dal 2011-12 (anagrafica); temperatura e pioggia dal 1988
    # Oga S.Colombano: pluviometro di riferimento di Cepina; neve 8009 e temperatura 8008 (storico daily gia' in
    # Cepina_*_1992-2026.csv): qui serie oraria open data per la stessa stima neve delle altre stazioni
    'oga': {'label': 'Valdisotto Oga S.Colombano (staz. 835, 2300 m)', 'dir': 'oga',
            'daily': 'Oga_giornaliero.csv', 'sensors': {'hs': '8009', 't': '8008', 'pp': '8010'}, 'first_year': 1988},
    'cancano': {'label': 'Valdidentro Cancano (staz. 13, 1948 m)', 'dir': 'cancano',
                'daily': 'Cancano_giornaliero.csv', 'sensors': {'hs': '205', 't': '29', 'pp': '20'}, 'first_year': 1988},
}
STATION = 'valpola'
HOUR_DIR = DATI / 'valpola'
DAILY = DATI / 'ValPola_giornaliero.csv'

SENSORS = {'hs': '73', 't': '26', 'pp': '22'}
FIRST_YEAR = 1988
DATASETS = {   # (anno_max_incluso, id)
    'hs': [(2010, '5kig-ayub'), (2020, 'id9e-7wf3'), (9999, 'uqbu-tt6m')],
    't':  [(2010, '6eu4-4tja'), (2020, 'd4kj-kbpj'), (9999, 'w9wd-u6jh')],
    'pp': [(2010, 'e7r2-7m84'), (2020, '2kar-pnuk'), (9999, 'pstb-pga6')],
}
REALTIME = '647i-nhxk'
BASE = 'https://www.dati.lombardia.it/resource/{}.json'
LIMIT = 50000
MAX_YEARS = int(os.environ.get('VALPOLA_MAX_YEARS', '8'))

NOISE_CM = 3.0
T_SNOW_MAX_C = 2.0
T_NO_SNOW_C = 5.0
RHO_DEFAULT = 100.0
COVER_MIN = 0.9
SMOOTH_H = 5
NOISE_P90_MAX = 4.0   # cm: p90 di |dHS| orario (manto > 20 cm) oltre cui la stima neve dell'anno non e' affidabile

HOUR_FIELDS = ['ora', 'hs_cm', 't_c', 'pp_mm', 'n_hs', 'n_t', 'n_pp']
DAILY_FIELDS = ['data', 'precip_mm', 'intensita_max_mmh', 'tmin', 'tmean', 'tmax', 'hs_cm', 'hn_cm_stima',
                'swe_mm_stima', 'ptot_mm_stima', 'metodo', 'ore_pp', 'ore_t', 'ore_hs']


def log(m):
    print(m, flush=True)


# ── Download ─────────────────────────────────────────────────────────────────
def get_json(url, tries=6):
    headers = {'User-Agent': 'dati-idro-valpola', 'Accept': 'application/json'}
    tok = (os.environ.get('SOCRATA_APP_TOKEN') or '').strip()
    if tok:
        headers['X-App-Token'] = tok
    last = None
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=180) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            last = e
            if e.code not in (429, 500, 502, 503, 504):
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            last = e
        if i < tries - 1:
            time.sleep(min(15 * (i + 1), 90))
    raise last


def fetch(ds, sensor, d0, d1):
    """{'YYYY-MM-DDTHH:MM': valore} in [d0, d1); spezza la finestra se tocca il limite."""
    where = f"idsensore='{sensor}' AND data >= '{d0.isoformat()}T00:00:00' AND data < '{d1.isoformat()}T00:00:00'"
    qs = urllib.parse.urlencode({'$where': where, '$order': 'data', '$limit': LIMIT})
    rows = get_json(BASE.format(ds) + '?' + qs)
    if len(rows) >= LIMIT and (d1 - d0).days > 1:
        mid = d0 + (d1 - d0) / 2
        out = fetch(ds, sensor, d0, mid)
        out.update(fetch(ds, sensor, mid, d1))
        return out
    out = {}
    for r in rows:
        try:
            v = float(r.get('valore'))
        except (TypeError, ValueError):
            continue
        ts = str(r.get('data') or '')[:16]
        if v > -900 and len(ts) == 16:
            out[ts] = v
    time.sleep(1)
    return out


def dataset_for(kind, year):
    return next(ds for ymax, ds in DATASETS[kind] if year <= ymax)


def fetch_year(year, today):
    """Misure grezze dell'anno per i tre sensori, storico + realtime."""
    d0, d1 = date(year, 1, 1), min(date(year + 1, 1, 1), today + timedelta(days=1))
    res = {}
    for kind, sid in SENSORS.items():
        vals = {}
        for a, b in ((d0, min(date(year, 7, 1), d1)), (date(year, 7, 1), d1)):
            if a < b:
                vals.update(fetch(dataset_for(kind, year), sid, a, b))
        if (today - d0).days < 400:          # anno recente: integra il realtime (~7 mesi)
            for a, b in ((d0, min(date(year, 7, 1), d1)), (date(year, 7, 1), d1)):
                if a < b and (today - b).days < 230:
                    vals.update(fetch(REALTIME, sid, a, b))
        res[kind] = vals
        log(f'  {year} sensore {sid} ({kind}): {len(vals)} misure')
    return res


def to_hourly(raw):
    hours = {}
    for kind, vals in raw.items():
        for ts, v in vals.items():
            hours.setdefault(ts[:13], {}).setdefault(kind, []).append(v)
    out = []
    for h in sorted(hours):
        x = hours[h]
        hs = [v for v in x.get('hs', []) if v >= 0]
        pp = [v for v in x.get('pp', []) if v >= 0]
        tt = x.get('t', [])
        out.append({'ora': h, 'hs_cm': f'{sum(hs) / len(hs):.1f}' if hs else '',
                    't_c': f'{sum(tt) / len(tt):.1f}' if tt else '',
                    'pp_mm': f'{sum(pp):.1f}' if pp else '',
                    'n_hs': len(hs), 'n_t': len(tt), 'n_pp': len(pp)})
    return out


# ── Stima neve (come radar-dpc snow_collect.py) ──────────────────────────────
def rho_fresh(t):
    if t is None:
        return RHO_DEFAULT
    if t <= 0:
        return 67.92 + 51.25 * math.exp(t / 2.59)
    return min(119.17 + 20.0 * t, 200.0)


def smooth(hs, k=SMOOTH_H):
    out, h = [], k // 2
    for i, v in enumerate(hs):
        if v is None:
            out.append(None)
            continue
        w = sorted(x for x in hs[max(0, i - h):i + h + 1] if x is not None)
        n = len(w)
        out.append(w[n // 2] if n % 2 else (w[n // 2 - 1] + w[n // 2]) / 2)
    return out


def new_snow(hs, temps):
    ref, out = None, []
    for v, t in zip(hs, temps):
        if v is None:
            out.append(None)
            continue
        hn = 0.0
        if ref is None:
            ref = v
        elif v - ref >= NOISE_CM:
            if t is None or t <= T_SNOW_MAX_C:
                hn = v - ref
            ref = v
        elif v < ref:
            ref = v
        out.append(hn)
    return out


def num(x):
    return float(x) if x not in (None, '') else None


def daily(hour_rows, today):
    """Righe orarie continue (tutti gli anni, in ordine) -> righe giornaliere."""
    by = {r['ora']: r for r in hour_rows}
    if not by:
        return []
    h0 = datetime.fromisoformat(min(by) + ':00')
    h1 = datetime.fromisoformat(max(by) + ':00')
    hours, h = [], h0
    while h <= h1:
        hours.append(h.strftime('%Y-%m-%dT%H'))
        h += timedelta(hours=1)
    hs = [num(by[k]['hs_cm']) if k in by else None for k in hours]
    tt = [num(by[k]['t_c']) if k in by else None for k in hours]
    hn = new_snow(smooth(hs), tt)
    # QUALITA': negli anni '90 il sensore (campionamento orario) e' molto rumoroso: p90 di |dHS| ora-ora
    # 6-16 cm contro 1-2 cm dal 2002. Li' la neve fresca si gonfierebbe col rumore: stima non data.
    jumps = {}
    for i in range(1, len(hs)):
        if hs[i] is not None and hs[i - 1] is not None and hs[i] > 20:
            jumps.setdefault(hours[i][:4], []).append(abs(hs[i] - hs[i - 1]))
    noisy = {y for y, v in jumps.items() if len(v) >= 200 and sorted(v)[int(0.9 * len(v))] > NOISE_P90_MAX}
    for y in sorted(noisy):
        log(f'  {y}: sensore neve rumoroso (p90 |dHS| > {NOISE_P90_MAX} cm/h): stima neve non calcolata')
    for i, k in enumerate(hours):
        if k[:4] in noisy:
            hn[i] = None
    days = {}
    for i, k in enumerate(hours):
        r = by.get(k, {})
        d = days.setdefault(k[:10], {'pp': [], 't': [], 'hs': [], 'hn': [], 'swe': []})
        if r.get('pp_mm') not in (None, '') and int(r.get('n_pp') or 0) > 0:
            d['pp'].append(float(r['pp_mm']))
            d['imax'] = max(d.get('imax', 0.0), float(r['pp_mm']))
        if tt[i] is not None:
            d['t'].append(tt[i])
        if hs[i] is not None:
            d['hs'].append(hs[i])
        if hn[i] is not None:
            d['hn'].append(hn[i])
            d['swe'].append(hn[i] * rho_fresh(tt[i]) / 100)
    out = []
    for k in sorted(days):
        d = days[k]
        exp = 24
        if k == today.isoformat():
            exp = max(1, sum(1 for x in hours if x.startswith(k)))
        pp_ok, t_ok, hs_ok = (len(d[x]) >= COVER_MIN * exp for x in ('pp', 't', 'hn'))
        pp = sum(d['pp']) if pp_ok else None
        tmean = sum(d['t']) / len(d['t']) if t_ok else None
        swe = sum(d['swe']) if hs_ok else None
        ptot, met = None, ''
        if pp is not None and swe is not None:
            ptot, met = max(pp, swe), 'pluviometro+neve'
        elif k[:4] in noisy:
            met = 'stima neve non affidabile (sensore rumoroso)'
        elif pp is not None and not d['hn'] and tmean is not None and tmean >= T_NO_SNOW_C:
            ptot, met = pp, 'solo pluviometro (HS assente, Tmedia>=5)'
        f = lambda v: '' if v is None else f'{v:.1f}'
        out.append({'data': k, 'precip_mm': f(pp), 'intensita_max_mmh': f(d.get('imax')) if pp_ok else '',
                    'tmin': f(min(d['t'])) if t_ok else '', 'tmean': f(tmean),
                    'tmax': f(max(d['t'])) if t_ok else '',
                    'hs_cm': f(sum(d['hs']) / len(d['hs'])) if d['hs'] else '',
                    'hn_cm_stima': f(sum(d['hn'])) if hs_ok else '', 'swe_mm_stima': f(swe),
                    'ptot_mm_stima': f(ptot), 'metodo': met,
                    'ore_pp': len(d['pp']), 'ore_t': len(d['t']), 'ore_hs': len(d['hn'])})
    return out


# ── I/O ──────────────────────────────────────────────────────────────────────
def read_hours(path):
    with path.open(newline='', encoding='utf-8') as fh:
        return list(csv.DictReader(fh, delimiter=';'))


def write(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', newline='', encoding='utf-8') as fh:
        w = csv.DictWriter(fh, fieldnames=fields, delimiter=';')
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, '') for k in fields})
    tmp.replace(path)


def snow_test(rows):
    """Il pluviometro vede la neve? Giorni con neve fresca >= 10 cm e Tmedia < -2 C."""
    sel = [r for r in rows if r['hn_cm_stima'] and r['precip_mm'] and r['tmean']
           and float(r['hn_cm_stima']) >= 10 and float(r['tmean']) < -2]
    if not sel:
        return 'test neve: nessun giorno utile'
    z = sum(1 for r in sel if float(r['precip_mm']) == 0)
    ratio = sum(float(r['precip_mm']) for r in sel) / sum(float(r['hn_cm_stima']) for r in sel)
    return (f'test neve (HN>=10 cm, Tmedia<-2 C): {len(sel)} giorni, pluviometro a 0 nel '
            f'{100 * z / len(sel):.0f}%, {ratio:.2f} mm per cm di neve fresca (atteso ~1 se la misura)')


def main():
    global STATION, HOUR_DIR, DAILY, SENSORS, FIRST_YEAR
    STATION = (sys.argv[1] if len(sys.argv) > 1 else 'valpola').lower()
    st = STATIONS[STATION]
    HOUR_DIR, DAILY = DATI / st['dir'], DATI / st['daily']
    SENSORS, FIRST_YEAR = st['sensors'], st['first_year']
    log(f"Stazione {st['label']}")
    today = date.today()
    done = {int(p.stem.split('_')[1]) for p in HOUR_DIR.glob('orario_*.csv')} if HOUR_DIR.exists() else set()
    todo = [y for y in range(FIRST_YEAR, today.year) if y not in done][:MAX_YEARS] + [today.year]
    if today.month == 1 and today.day <= 10:
        todo.insert(-1, today.year - 1)          # chiude l'anno appena finito
    n_err = 0
    for y in dict.fromkeys(todo):
        log(f'Anno {y}')
        try:
            rows = to_hourly(fetch_year(y, today))
        except Exception as e:
            n_err += 1
            log(f'  {y}: Socrata non risponde ({type(e).__name__}) - riprovo al prossimo run')
            continue
        if rows or y == today.year:
            write(HOUR_DIR / f'orario_{y}.csv', HOUR_FIELDS, rows)
        else:
            log(f'  {y}: nessun dato (scritto file vuoto per non riprovare)')
            write(HOUR_DIR / f'orario_{y}.csv', HOUR_FIELDS, [])
    hours = []
    for p in sorted(HOUR_DIR.glob('orario_*.csv')):
        hours += read_hours(p)
    rows = daily(hours, today)
    write(DAILY, DAILY_FIELDS, rows)
    missing = [y for y in range(FIRST_YEAR, today.year)
               if not (HOUR_DIR / f'orario_{y}.csv').exists()]
    log(f'{DAILY.name}: {len(rows)} giorni; anni ancora da scaricare: {len(missing)}')
    log(snow_test(rows))
    return 1 if n_err and n_err == len(set(todo)) else 0


if __name__ == '__main__':
    sys.exit(main())
