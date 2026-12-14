"""Lógica MapReduce genérica: lectura de archivos, Map, Shuffle, Reduce."""
import io
import time
import numpy as np
import pandas as pd
from worker import map_chunk, map_combine  # noqa: F401

MODOS = {
    "conteo": "Contar registros por grupo",
    "suma": "Sumar una columna numérica",
    "promedio": "Promedio de una columna numérica",
    "porcentaje": "Porcentaje: numerador / denominador (ej. conversión)",
}
METRICA = {"conteo": "registros", "suma": "Suma", "promedio": "Promedio",
           "porcentaje": "Porcentaje (%)"}


# ---------------------------------------------------------------- lectura
def _encabezado(raw):
    raw = raw.dropna(how="all").dropna(axis=1, how="all").reset_index(drop=True)
    if raw.empty:
        return raw
    cnt = raw.head(15).notna().sum(axis=1)
    fila = int((cnt >= 0.6 * cnt.max()).idxmax())
    cols, vistos = [], {}
    for i, c in enumerate(raw.iloc[fila]):
        n = str(c).strip() if pd.notna(c) else f"columna_{i+1}"
        vistos[n] = vistos.get(n, 0) + 1
        cols.append(n if vistos[n] == 1 else f"{n}_{vistos[n]}")
    df = raw.iloc[fila + 1:].copy()
    df.columns = cols
    return df.reset_index(drop=True)


def leer_archivo(nombre, datos):
    """Devuelve {fuente: DataFrame} (una fuente por hoja)."""
    out = {}
    if nombre.lower().endswith((".csv", ".txt")):
        for enc in ("utf-8-sig", "latin-1"):
            try:
                raw = pd.read_csv(io.BytesIO(datos), header=None, sep=None,
                                  engine="python", encoding=enc, dtype=str)
                d = _encabezado(raw)
                if len(d):
                    out[nombre] = d
                break
            except Exception:
                continue
    else:
        hojas = pd.read_excel(io.BytesIO(datos), sheet_name=None, header=None)
        for hoja, raw in hojas.items():
            d = _encabezado(raw)
            if len(d):
                out[f"{nombre} :: {hoja}"] = d
    return out


def generar_datos(n, seed=42):
    r = np.random.default_rng(seed)
    clics = r.integers(100, 5000, n)
    return pd.DataFrame({
        "id": np.arange(1, n + 1),
        "influencer": [f"Influencer_{i}" for i in range(1, n + 1)],
        "red_social": r.choice(["Instagram", "TikTok", "YouTube", "Facebook",
                                "X", "LinkedIn"], n),
        "clics": clics,
        "conversiones": (clics * r.uniform(0.005, 0.12, n)).astype(int),
    })


def _num(s):
    return pd.to_numeric(s, errors="coerce")


def columnas_numericas(df):
    return [c for c in df.columns
            if _num(df[c]).notna().mean() >= 0.5 and df[c].nunique() > 1]


def columna_grupo_sugerida(df):
    for c in df.columns:
        if _num(df[c]).notna().mean() < 0.5 and 2 <= df[c].nunique() <= 60:
            return c
    return df.columns[0]


def hay_valores_multiples(serie, sep="/"):
    return serie.dropna().astype(str).str.contains(sep, regex=False).mean() > 0.1


def _tabla(df, kcol, vcol=None, dcol=None, sep=""):
    k = df[kcol].fillna("Sin dato").astype(str).str.strip().replace("", "Sin dato")
    v = _num(df[vcol]).fillna(0) if vcol else pd.Series(0.0, index=df.index)
    d = _num(df[dcol]).fillna(0) if dcol else pd.Series(0.0, index=df.index)
    t = pd.DataFrame({"fila": df.index, "k": k, "v": v, "d": d})
    if sep:
        t["k"] = t["k"].str.split(sep, regex=False)
        t = t.explode("k")
        t["k"] = t["k"].str.strip()
        t = t[t["k"] != ""]
    return t


def preparar(df, kcol, vcol=None, dcol=None, sep=""):
    """Convierte el DataFrame en registros (clave, valor, denominador)."""
    t = _tabla(df, kcol, vcol, dcol, sep)
    return list(t[["k", "v", "d"]].itertuples(index=False, name=None))


def muestra_demo(df, kcol, vcol=None, dcol=None, sep="", por_clave=4, n_claves=3):
    """Muestra pequeña (3 claves frecuentes x 4 filas) para ilustrar las etapas."""
    t = _tabla(df, kcol, vcol, dcol, sep)
    top = t["k"].value_counts().head(n_claves).index
    m = pd.concat([t[t["k"] == k].head(por_clave) for k in top])
    return m.sort_values("fila", kind="stable").reset_index(drop=True)


def dividir(lista, n):
    if not lista:
        return [[]]
    t = -(-len(lista) // n)
    return [lista[i:i + t] for i in range(0, len(lista), t)]


def shuffle(pares):
    """SHUFFLE: agrupa los pares (clave, valor) por clave."""
    g = {}
    for k, val in pares:
        g.setdefault(k, []).append(val)
    return g


def reducir(grupos, modo="conteo"):
    """REDUCE: grupos = {clave: [(cuenta, suma_v, suma_d), ...]}."""
    total = sum(x[0] for vals in grupos.values() for x in vals) or 1
    filas = []
    for k, vals in grupos.items():
        c = sum(x[0] for x in vals)
        s = sum(x[1] for x in vals)
        d = sum(x[2] for x in vals)
        if modo == "suma":
            r = s
        elif modo == "promedio":
            r = s / c if c else 0
        else:
            r = 100 * s / d if d else 0
        filas.append((k, c, round(100 * c / total, 2), round(r, 2)))
    df = pd.DataFrame(filas, columns=["clave", "registros", "% del total", "r"])
    if modo == "conteo":
        return df.drop(columns="r").sort_values("registros", ascending=False)
    return df.rename(columns={"r": METRICA[modo]}).sort_values(
        METRICA[modo], ascending=False)


def tradicional(registros, modo="conteo", work=0):
    """Un solo proceso hace todo el Map."""
    t = time.perf_counter()
    g = map_combine((registros, work))
    res = reducir({k: [tuple(a)] for k, a in g.items()}, modo)
    return res, time.perf_counter() - t


def distribuido(registros, modo, ex, workers, work=0):
    """El Map se reparte entre procesos trabajadores ya iniciados (ex)."""
    t = time.perf_counter()
    chunks = dividir(registros, workers)
    partes = list(ex.map(map_combine, [(c, work) for c in chunks]))
    grupos = {}
    for g in partes:
        for k, a in g.items():
            grupos.setdefault(k, []).append(tuple(a))
    res = reducir(grupos, modo)
    return res, time.perf_counter() - t
