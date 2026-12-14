import time
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd
import streamlit as st

import mr
import worker

st.set_page_config(page_title="BIG DATA MREDUCE", layout="wide")
st.markdown("""<style>
/* Paleta: Pear #EEBF43 | Tomato #C54F2D | Crema #F2E7CB | Mint #94B38A */
h1,h2,h3{color:#C54F2D}
button[data-testid="stBaseButton-secondary"], button[kind="secondary"]{
 background:#EEBF43;color:#2F3B2A;border:none;font-weight:600}
div[data-testid="stMetric"]{background:#EEBF43;border-radius:10px;padding:.7rem 1rem}
div[data-testid="stMetric"] *{color:#2F3B2A !important}
hr{border-color:#94B38A}
</style>""", unsafe_allow_html=True)
st.title("BIG DATA MREDUCE")
st.caption("Simulador de procesamiento Big Data con MapReduce. "
           "Funciona con cualquier archivo Excel o CSV.")

ETAPAS = ["Input", "Map", "Shuffle", "Reduce", "Output"]
DESC = {
    "Input": "Se reciben los registros del archivo cargado.",
    "Map": "Los registros se reparten entre los trabajadores y cada uno los "
           "convierte en pares (clave, valor).",
    "Shuffle": "Se agrupan todos los pares que tienen la misma clave.",
    "Reduce": "Por cada clave se hace el cálculo elegido sobre sus valores.",
    "Output": "Resultado final calculado con todos los registros del archivo.",
}
FORMULA = {
    "conteo": "Conteo = suma de los 1 de cada clave.",
    "suma": "Suma = suma de los valores de cada clave.",
    "promedio": "Promedio = suma de valores / cantidad de registros de la clave.",
    "porcentaje": "Porcentaje = 100 x suma del numerador / suma del denominador.",
}

# ------------------------------------------------------------ barra lateral
with st.sidebar:
    st.header("Configuración")
    archivos = st.file_uploader("Cargar Excel o CSV (uno o varios)",
                                type=["csv", "xlsx", "xls"],
                                accept_multiple_files=True)
    n_ej = st.number_input("Registros de ejemplo (si no hay archivo)",
                           1000, 500000, 20000, 1000)
    workers = st.slider("Trabajadores", 2, 8, 4)
    work = st.slider("Carga de trabajo por registro", 0, 2000, 500,
                     help="Simula cuánto cuesta procesar cada registro. "
                          "Más carga = más se nota la ventaja del procesamiento distribuido.")


@st.cache_data
def leer(nombre, datos):
    return mr.leer_archivo(nombre, datos)


@st.cache_data
def ejemplo(n):
    return mr.generar_datos(n)


@st.cache_resource(show_spinner="Iniciando trabajadores (solo la primera vez; "
                                "puede tardar hasta 30 segundos)...")
def obtener_pool(n):
    ex = ProcessPoolExecutor(n)
    list(ex.map(worker.dormir, [0.3] * n))  # arranca todos los procesos
    return ex


fuentes = {}
for f in archivos:
    try:
        fuentes.update(leer(f.name, f.getvalue()))
    except Exception as e:
        st.error(f"No se pudo leer {f.name}: {e}")
if not fuentes:
    fuentes = {"Datos de ejemplo (influencers)": ejemplo(int(n_ej))}
    st.info("Usando datos de ejemplo. Carga tus archivos en la barra lateral.")

sel = st.multiselect("Fuentes de datos (archivo :: hoja)", list(fuentes),
                     default=[max(fuentes, key=lambda x: len(fuentes[x]))])
if not sel:
    st.warning("Selecciona al menos una fuente.")
    st.stop()
if len(sel) == 1:
    df = fuentes[sel[0]]
else:
    df = pd.concat([fuentes[s].assign(origen=s) for s in sel], ignore_index=True)
    st.caption("Las fuentes se combinaron uniendo las columnas por nombre. Filas por fuente: "
               + "; ".join(f"{x.split(' :: ')[-1]} ({len(fuentes[x]):,})" for x in sel))
    if any(set(fuentes[x].columns) != set(fuentes[sel[0]].columns) for x in sel):
        st.warning("Las fuentes seleccionadas tienen columnas distintas; al combinarlas "
                   "quedan celdas vacías. Para mejores resultados elige una sola hoja "
                   "(la de datos, no la de resumen) o fuentes con la misma estructura.")

# ------------------------------------------------------- configuración análisis
cols = list(df.columns)
nums = mr.columnas_numericas(df)
c1, c2 = st.columns(2)
kcol = c1.selectbox("Agrupar por (clave del Shuffle)", cols,
                    cols.index(mr.columna_grupo_sugerida(df)))
modo = c2.selectbox("Cálculo (Reduce)", list(mr.MODOS), format_func=mr.MODOS.get)
if modo != "conteo" and not nums:
    st.warning("Este archivo no tiene columnas numéricas; se usará el conteo.")
    modo = "conteo"
vcol = dcol = None
if modo in ("suma", "promedio"):
    vcol = st.selectbox("Columna numérica", nums)
elif modo == "porcentaje":
    a, b = st.columns(2)
    vcol = a.selectbox("Numerador (ej. conversiones)", nums)
    dcol = b.selectbox("Denominador (ej. clics)", nums, min(1, len(nums) - 1))

sugerido = "/" if mr.hay_valores_multiples(df[kcol]) else ""
sep = st.text_input("Separador de valores múltiples en la columna (opcional)",
                    sugerido, key=f"sep_{kcol}",
                    help="Si una celda trae varios valores, ej. 'SALUD / "
                         "EDUCACIÓN', cada valor cuenta como una clave.")
topn = st.slider("Grupos a mostrar en los gráficos", 5, 50, 15)

registros = mr.preparar(df, kcol, vcol, dcol, sep)
if not registros:
    st.error("No hay registros para procesar.")
    st.stop()
nuniq = len({r[0] for r in registros})
if nuniq > 200:
    st.warning(f"La columna '{kcol}' tiene {nuniq:,} valores distintos. "
               "Para un resultado más útil elige una columna con menos categorías.")


def mostrar(res, clave, modo_res):
    metrica = mr.METRICA[modo_res]
    st.dataframe(res, width="stretch", hide_index=True)
    st.download_button("Descargar resultado (CSV)",
                       res.to_csv(index=False).encode("utf-8-sig"),
                       "resultado_mapreduce.csv", "text/csv", key=f"dl_{clave}")
    a, b = st.columns(2)
    top = res.head(topn).set_index("clave")
    a.caption(f"{metrica} por grupo (top {topn})")
    a.bar_chart(top[metrica], color="#C54F2D")
    otra = "% del total" if modo_res == "conteo" else "registros"
    b.caption(f"{otra} por grupo (top {topn})")
    b.bar_chart(top[otra], color="#94B38A")


SECCIONES = ["Simulador", "MapReduce", "Comparación de tiempos"]
vista = st.radio("Sección", SECCIONES, horizontal=True, key="vista",
                 label_visibility="collapsed")
st.divider()

# ------------------------------------------------------------------ 1 Simulador
if vista == "Simulador":
    m1, m2, m3 = st.columns(3)
    m1.metric("Registros ingresados", f"{len(df):,}")
    m2.metric("Columnas", len(cols))
    m3.metric("Grupos (claves) encontrados", f"{nuniq:,}")
    tope = int(max(10, min(len(df), 20000)))
    filas = st.number_input("Filas a mostrar en la vista previa", 10, tope,
                            min(100, tope), 10)
    st.dataframe(df.head(int(filas)), width="stretch", height=400)
    st.caption(f"Mostrando {min(int(filas), len(df)):,} de {len(df):,} filas. "
               "La tabla tiene scroll vertical y horizontal.")
    if st.button("Procesar con trabajadores", type="primary"):
        ex = obtener_pool(workers)
        chunks = mr.dividir(registros, workers)
        st.subheader("Grupos de procesamiento")
        st.dataframe(pd.DataFrame({
            "trabajador": [f"Trabajador {i+1}" for i in range(len(chunks))],
            "registros asignados": [len(c) for c in chunks]}), hide_index=True)
        barras = [st.progress(0, text=f"Trabajador {i+1}: {len(c):,} registros")
                  for i, c in enumerate(chunks)]
        for paso in range(1, 11):
            for b in barras:
                b.progress(paso * 10)
            time.sleep(0.08)
        res, seg = mr.distribuido(registros, modo, ex, workers, work)
        st.session_state["sim"] = (res, seg, modo)
    if "sim" in st.session_state:
        res, seg, modo_sim = st.session_state["sim"]
        st.success(f"Procesamiento terminado en {seg:.3f} s")
        mostrar(res, "sim", modo_sim)

# ------------------------------------------------------------------ 2 MapReduce
elif vista == "MapReduce":
    if "etapa" not in st.session_state:
        st.session_state.etapa = 0

    def ir(i):
        st.session_state.etapa = i

    LIM = 50000  # máximo de filas dibujadas en una tabla
    total = len(df)
    p1, p2, p3 = st.columns([2, 2, 3])
    todos = p1.checkbox("Usar todos los registros", key="mr_todos")
    cant = p2.number_input("Cantidad de registros de prueba", 1, max(1, total),
                           min(30, total), key="mr_cant", disabled=todos)
    tipo = p3.radio("Datos de prueba", ["Primeros", "Aleatorios"], horizontal=True,
                    key="mr_tipo", disabled=todos)
    if todos or cant >= total:
        dfm = df
    elif tipo == "Primeros":
        dfm = df.head(int(cant))
    else:
        dfm = df.sample(int(cant), random_state=1).sort_index()

    t = mr._tabla(dfm, kcol, vcol, dcol, sep)         # fila, k, v, d (datos de prueba)
    n = len(t)
    if n == 0:
        st.warning("No hay registros para mostrar con esta selección.")
        st.stop()
    tam = -(-n // workers)
    t["trabajador"] = "Trabajador " + (np.arange(n) // tam + 1).astype(str)
    registros_m = list(t[["k", "v", "d"]].itertuples(index=False, name=None))
    pares = mr.map_chunk((registros_m, 0))            # MAP real
    grupos = mr.shuffle(pares)                        # SHUFFLE real
    res = mr.reducir(grupos, modo)                    # REDUCE real

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Registros usados", f"{len(dfm):,} de {total:,}")
    k2.metric("Pares (clave, valor)", f"{n:,}")
    k3.metric(f"Claves distintas en '{kcol}'", f"{len(grupos):,}")
    k4.metric("Trabajadores (workers)", workers)

    cs = st.columns(5)
    for i, e in enumerate(ETAPAS):
        cs[i].button(f"{i+1}. {e}", key=f"etapa{i}", on_click=ir, args=(i,),
                     width="stretch",
                     type="primary" if st.session_state.etapa == i else "secondary")
    et = ETAPAS[st.session_state.etapa]
    st.markdown(f"**Etapa {st.session_state.etapa + 1} - {et}:** {DESC[et]}")

    def fmt(v, d):
        return f"{v:g}/{d:g}" if modo == "porcentaje" else (
            "1" if modo == "conteo" else f"{v:g}")

    def limitar(tabla):
        if len(tabla) > LIM:
            st.caption(f"Se muestran las primeras {LIM:,} de {len(tabla):,} filas.")
        return tabla.head(LIM)

    if et == "Input":
        st.caption(f"Se reciben {len(dfm):,} registros (cada fila es un registro). "
                   f"La clave elegida es la columna '{kcol}'."
                   + (f" Al separar los valores múltiples se generan {n:,} pares." if n != len(dfm) else ""))
        st.dataframe(limitar(dfm), width="stretch", height=450)
    elif et == "Map":
        st.caption("Los registros se reparten en partes iguales entre los trabajadores. "
                   "Cada uno emite (clave, 1, valor...) por cada registro.")
        resumen = t.groupby("trabajador").size().reset_index(name="registros asignados")
        st.dataframe(resumen, hide_index=True)
        if st.button("Simular trabajo de los workers", key="sim_map"):
            barras = [st.progress(0, text=f"{w}: {c:,} registros")
                      for w, c in zip(resumen["trabajador"], resumen["registros asignados"])]
            for paso in range(1, 11):
                for bar in barras:
                    bar.progress(paso * 10)
                time.sleep(0.08)
        ver = st.selectbox("Ver trabajador", ["Todos"] + list(resumen["trabajador"]),
                           key="ver_trab")
        vis = t if ver == "Todos" else t[t["trabajador"] == ver]
        tm = pd.DataFrame({"trabajador": vis["trabajador"],
                           "registro (fila)": vis["fila"] + 1,
                           "clave": vis["k"], "cuenta": 1})
        if modo != "conteo":
            tm["valor"] = vis["v"]
        if modo == "porcentaje":
            tm["denominador"] = vis["d"]
        st.dataframe(limitar(tm), width="stretch", hide_index=True, height=450)
    elif et == "Shuffle":
        st.caption("Todos los pares con la misma clave quedan juntos.")
        filas_s = []
        for k, x in grupos.items():
            txt = ", ".join(fmt(v, d) for _, v, d in x[:15])
            if len(x) > 15:
                txt += f" ... (+{len(x) - 15:,} más)"
            filas_s.append((k, len(x), txt))
        ts = pd.DataFrame(filas_s, columns=["clave", "registros", "valores agrupados"]
                          ).sort_values("registros", ascending=False)
        st.dataframe(limitar(ts), width="stretch", hide_index=True, height=450)
    elif et == "Reduce":
        st.caption(FORMULA[modo])
        det = pd.DataFrame(
            [(k, len(x), sum(a[1] for a in x), sum(a[2] for a in x))
             for k, x in grupos.items()],
            columns=["clave", "registros", "suma de valores", "suma del denominador"])
        cols_r = ["clave", "registros"]
        if modo != "conteo":
            cols_r.append("suma de valores")
        if modo == "porcentaje":
            cols_r.append("suma del denominador")
        det = det.merge(res[["clave"] + ([mr.METRICA[modo]] if modo != "conteo" else [])],
                        on="clave")
        if modo != "conteo":
            cols_r.append(mr.METRICA[modo])
        det = det.sort_values(mr.METRICA[modo], ascending=False)[cols_r]
        st.dataframe(limitar(det), width="stretch", hide_index=True, height=450)
    else:
        st.caption(f"Resultado calculado con los {len(dfm):,} registros de prueba. "
                   "Marca 'Usar todos los registros' para procesar todo el archivo.")
        mostrar(res, "out", modo)

# ------------------------------------------------------------ 3 Comparación
elif vista == "Comparación de tiempos":
    st.markdown(f"""
**Qué compara esta prueba.** Se procesan los mismos registros de dos formas y se mide el tiempo:
- **Tradicional:** un solo proceso hace todo el trabajo.
- **Distribuido:** el trabajo se reparte entre **{workers} trabajadores** que procesan a la vez.

Un tiempo menor es mejor. La columna **veces más rápido** indica cuántas veces ganó el distribuido
(mayor que 1 = el distribuido es mejor; menor que 1 = el tradicional es mejor).
Con pocos registros coordinar trabajadores cuesta más de lo que se gana.
""")
    tam = st.multiselect("Cantidades de registros a comparar",
                         [1000, 10000, 50000, 100000, 200000],
                         [1000, 10000, 50000, 100000])
    st.caption(f"Carga de trabajo por registro: {work} (se cambia en la barra lateral). "
               "Si el archivo tiene menos registros que la cantidad elegida, se repiten.")
    if st.button("Ejecutar comparación", type="primary"):
        ex = obtener_pool(workers)
        filas, tams = [], sorted(set(tam) | {len(registros)})
        bar = st.progress(0, text="Midiendo tiempos...")
        for i, t in enumerate(tams):
            reg = (registros * -(-t // len(registros)))[:t]
            _, a = mr.tradicional(reg, modo, work)
            _, b = mr.distribuido(reg, modo, ex, workers, work)
            filas.append((t, round(a, 3), round(b, 3), round(a / b, 2)))
            bar.progress((i + 1) / len(tams))
        bar.empty()
        st.session_state["comp"] = pd.DataFrame(
            filas, columns=["registros", "tradicional (s)", "distribuido (s)",
                            "veces más rápido"])
    if "comp" in st.session_state:
        r = st.session_state["comp"]
        st.dataframe(r, width="stretch", hide_index=True)
        st.line_chart(r.set_index("registros")[["tradicional (s)", "distribuido (s)"]],
                      color=["#C54F2D", "#94B38A"], x_label="Cantidad de registros",
                      y_label="Tiempo (segundos)")
        u = r.iloc[-1]
        if u["veces más rápido"] > 1:
            st.success(f"Con {int(u['registros']):,} registros el procesamiento distribuido "
                       f"fue {u['veces más rápido']} veces más rápido que el tradicional.")
        else:
            st.info(f"Con {int(u['registros']):,} registros el tradicional todavía fue mejor. "
                    "Sube la carga de trabajo en la barra lateral o usa más registros.")
