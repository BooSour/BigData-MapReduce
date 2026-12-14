"""Funciones que se ejecutan en los procesos trabajadores (sin librerías pesadas)."""
import time


def dormir(seg):
    time.sleep(seg)
    return 1


def map_chunk(args):
    """MAP: cada registro (clave, valor, denominador) -> (clave, (1, valor, denominador))."""
    registros, work = args
    out = []
    for k, v, d in registros:
        for _ in range(work):  # simula costo de procesamiento por registro
            pass
        out.append((k, (1, v, d)))
    return out


def map_combine(args):
    """MAP + agrupación local (combiner): devuelve {clave: [cuenta, suma_v, suma_d]}."""
    registros, work = args
    g = {}
    for k, v, d in registros:
        for _ in range(work):
            pass
        a = g.get(k)
        if a is None:
            g[k] = [1, v, d]
        else:
            a[0] += 1
            a[1] += v
            a[2] += d
    return g
