#!/usr/bin/env python3
"""
cepina_ptot_storico.py — precipitazione TOTALE STIMATA (pioggia + neve) a
Oga S.Colombano (Cepina, 2300 m), serie giornaliera dal 1995.

PERCHE'
  Il pluviometro ARPA 8010 non misura la neve (giorni con >=10 cm di neve
  fresca e Tmedia < -2 C: 0 mm nel 60% dei casi, ~0,15 mm per cm invece di
  ~1 mm/cm). Senza la neve, totali annui e stagionali di Cepina sono
  sottostimati proprio nei mesi di ricarica.

METODO (STIMA, colonne *_stima)
  - Neve fresca del giorno HN = HS(D) - HS(D-1) se >= SOGLIA_CM e Tmedia(D) <= 2 C;
    altrimenti 0. Con un solo valore di HS al giorno l'assestamento nasconde
    parte della neve: HN e' un MINIMO (il calcolo orario di radar-dpc,
    snow_collect.py, e' piu' fine e vale dal 2026 in poi).
  - Densita' neve fresca da Tmedia: Hedstrom & Pomeroy (1998)
    rho = 67.92 + 51.25*exp(T/2.59) per T <= 0; min(119.17 + 20*T, 200) per T > 0.
  - SWE (mm) = HN (cm) * rho / 100.
  - Ptot = max(pluviometro, SWE): il massimo, non la somma, perche' il
    pluviometro coglie in parte la neve (fusione) e la somma la conterebbe due volte.
  - Se manca HS o Tmedia del giorno (o del giorno prima), SWE resta vuoto: il
    dato mancante non diventa zero. ASSUNZIONE dichiarata: il sensore neve e'
    spento d'estate; se HS manca ma Tmedia >= T_NO_NEVE (5 C) si assume che non
    sia nevicato e Ptot = pluviometro (colonna Metodo = 'solo pluviometro').

INPUT   dati/Cepina_precip_1995-2026.csv, Cepina_neve_1992-2026.csv, Cepina_temp_1992-2026.csv
        (+ dati/Cepina_arpa_giornaliero.csv per i giorni recenti, se presente)
OUTPUT  dati/Cepina_precip_tot_stima.csv
        Data;Pluvio_mm;HS_cm;Tmedia;Neve_fresca_cm_stima;Densita_kgm3_stima;SWE_mm_stima;Ptot_mm_stima;Metodo
"""

import csv
import math
from datetime import date, timedelta
from pathlib import Path

DATI = Path(__file__).resolve().parents[1] / 'dati'
SOGLIA_CM = 3.0
T_NEVE_MAX = 2.0
T_NO_NEVE = 5.0


def rho_fresh(t):
    if t <= 0:
        return 67.92 + 51.25 * math.exp(t / 2.59)
    return min(119.17 + 20.0 * t, 200.0)


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def read(name, cols, sep=';'):
    p = DATI / name
    if not p.exists():
        return {}
    with p.open(newline='', encoding='utf-8') as fh:
        r = csv.DictReader(fh, delimiter=sep)
        return {row[cols[0]]: [num(row.get(c)) for c in cols[1:]] for row in r if row.get(cols[0])}


def main():
    pp = {d: v[0] for d, v in read('Cepina_precip_1995-2026.csv', ['Data', 'Precip_mm']).items()}
    hs = {d: v[0] for d, v in read('Cepina_neve_1992-2026.csv', ['Data', 'Altezza_neve_cm']).items()}
    tm = {d: v[0] for d, v in read('Cepina_temp_1992-2026.csv', ['Data', 'Tmedia']).items()}
    # giorni recenti dall'archivio giornaliero ARPA (update_arpa_giornaliero.py), se c'e'
    rec = read('Cepina_arpa_giornaliero.csv', ['data', 'precip_mm', 'tmean', 'hs_cm'])
    for d, (p, t, h) in rec.items():
        if p is not None:
            pp[d] = p
        if t is not None:
            tm[d] = t
        if h is not None:
            hs[d] = h
    days = sorted(d for d in pp if d >= '1995-01-01')
    out = []
    for d in days:
        prev = (date.fromisoformat(d) - timedelta(days=1)).isoformat()
        h0, h1, t, p = hs.get(prev), hs.get(d), tm.get(d), pp.get(d)
        row = {'Data': d, 'Pluvio_mm': '' if p is None else f'{p:.1f}',
               'HS_cm': '' if h1 is None else f'{h1:.1f}', 'Tmedia': '' if t is None else f'{t:.1f}',
               'Neve_fresca_cm_stima': '', 'Densita_kgm3_stima': '', 'SWE_mm_stima': '', 'Ptot_mm_stima': '', 'Metodo': ''}
        if None not in (h0, h1, t):
            dh = h1 - h0
            hn = dh if (dh >= SOGLIA_CM and t <= T_NEVE_MAX) else 0.0
            rho = rho_fresh(t)
            swe = hn * rho / 100
            row.update({'Neve_fresca_cm_stima': f'{hn:.1f}',
                        'Densita_kgm3_stima': f'{rho:.0f}' if hn else '',
                        'SWE_mm_stima': f'{swe:.1f}'})
            if p is not None:
                row['Ptot_mm_stima'] = f'{max(p, swe):.1f}'
                row['Metodo'] = 'pluviometro+neve'
        elif p is not None and t is not None and t >= T_NO_NEVE:
            row['Ptot_mm_stima'] = f'{p:.1f}'
            row['Metodo'] = 'solo pluviometro (HS assente, Tmedia>=5)'
        out.append(row)
    fields = list(out[0])
    with (DATI / 'Cepina_precip_tot_stima.csv').open('w', newline='', encoding='utf-8') as fh:
        w = csv.DictWriter(fh, fieldnames=fields, delimiter=';')
        w.writeheader()
        w.writerows(out)
    n = sum(1 for r in out if r['Ptot_mm_stima'])
    print(f'Cepina_precip_tot_stima.csv: {len(out)} giorni, {n} con stima totale ({out[0]["Data"]}..{out[-1]["Data"]})')


if __name__ == '__main__':
    main()
