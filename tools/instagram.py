# -*- coding: utf-8 -*-
"""Instagram automático de Eskupilota Stats.

Dos pasos (el workflow .github/workflows/instagram.yml sube las imágenes al
repositorio entre uno y otro, para que estén en la web antes de publicar):

  python tools/instagram.py generar [--tipo auto|resultados|cartelera|clasificacion]
                                    [--fecha DD/MM/AAAA] [--forzar]
      Crea las imágenes (JPEG 1080x1350) en ig/ y la lista de publicaciones
      pendientes en ig/pendientes.json. Los datos salen de la propia web
      (se abre con Playwright), así que nombres, clasificación, Elo y
      simulación son exactamente los mismos que ve la gente.

  python tools/instagram.py publicar
      Espera a que las imágenes estén en www.eskupilotastats.com/ig/ y las
      publica con la API de Instagram (una imagen o un carrusel). Apunta lo
      publicado en data/instagram.json para no repetir.
      Sin los secretos IG_ACCESS_TOKEN e IG_USER_ID solo muestra lo que haría.

Qué se publica (hora de Madrid) con --tipo auto:
  · Resultados: por la noche, los del día si ya están todos los de la
    cartelera; por la mañana, los de los dos días anteriores que falten.
  · Cartelera: los lunes por la mañana, la de los próximos 7 días.
  · Clasificación: los lunes por la noche, la de cada campeonato en juego
    (con «¿quién pasa a semifinales?» si está en la liguilla), una vez por
    jornada.
"""

import argparse
import contextlib
import functools
import html
import http.server
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

RAIZ = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
IG_DIR = os.path.join(RAIZ, 'ig')
PENDIENTES = os.path.join(IG_DIR, 'pendientes.json')
ESTADO = os.path.join(RAIZ, 'data', 'instagram.json')
WEB = 'https://www.eskupilotastats.com/'
TZ = ZoneInfo('Europe/Madrid')
API = os.environ.get('IG_API', 'https://graph.facebook.com/v21.0')
ANCHO, ALTO = 1080, 1350
DIAS_IMAGENES = 21          # las imágenes más antiguas se borran del repositorio

DIAS = ['lunes', 'martes', 'miércoles', 'jueves', 'viernes', 'sábado', 'domingo']
DIAS_CORTOS = ['LUN', 'MAR', 'MIÉ', 'JUE', 'VIE', 'SÁB', 'DOM']
MESES = ['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto',
         'septiembre', 'octubre', 'noviembre', 'diciembre']
HASHTAGS = '#pelotavasca #euskalpilota #eskupilota #pelotaamano #frontón #LEPM #baiko #aspe'


def fecha_de(s):
    return datetime.strptime(s, '%d/%m/%Y').date()


def fecha_larga(d):
    return f'{DIAS[d.weekday()]} {d.day} de {MESES[d.month - 1]}'


# ─────────────────────────────────────────────────────────────────
# Datos: se sacan de la web con sus propias funciones
# ─────────────────────────────────────────────────────────────────
JS_RESULTADOS = """(fecha) => PARTIDOS.filter(p => p.fecha === fecha).map(p => ({
  comp: p.categoria === 'festival' ? 'Festival' : tComp(p.competicion) + ' ' + anioComp(p.competicion),
  cat: p.categoria || '', fase: p.fase ? textoFase(p) : '', fronton: p.fronton || '',
  e1: pels(p.equipo1), e2: pels(p.equipo2), p1: p.puntos1, p2: p.puntos2, gana1: p.ganador === 'equipo1'}))"""

JS_FECHAS = "() => [...new Set(PARTIDOS.map(p => p.fecha))].slice(0, 5)"

JS_CARTELERA = """async () => {
  const r = await fetch('data/cartelera.json?_=' + Date.now());
  const d = await r.json();
  const nombres = l => (l || []).map(n => resolverPelotari(n) || n);
  const ev = ev => ({fecha: ev.fecha, hora: ev.hora || '', fronton: ev.fronton || '', ciudad: ev.ciudad || '',
    partidos: (ev.partidos || []).map(m => {
      const a = (m.eq1 || []).map(resolverPelotari), b = (m.eq2 || []).map(resolverPelotari);
      const ok = a.length && b.length && !a.includes(null) && !b.includes(null);
      return {e1: nombres(m.eq1), e2: nombres(m.eq2), cat: m.categoria || '',
        comp: m.categoria === 'festival' || !m.competicion ? 'Festival' : tComp(m.competicion),
        prob: ok ? probVictoria(a, b) : null};
    })});
  return {partidos: (d.partidos || []).map(ev), recientes: (d.recientes || []).map(ev)};
}"""

JS_CLASIFICACION = """() => campeonatosEnJuego().map(c => {
  const comp = CAT_COMPETICIONES[c.id];
  const parts = PARTIDOS.filter(p => p.competicion === c.nombre);
  if (!parts.length) return null;
  const parejas = parts.some(p => p.equipo1.zaguero);
  const tabla = cpTabla(parts, parejas ? 'equipos' : 'pelotaris', comp)
    .map(([, f]) => ({n: f.integrantes, pj: f.pj, g: f.g, p: f.p, dif: f.tf - f.tc}));
  const liga = cpEsLiguilla(comp, parts);
  const sim = liga ? cpSimular(comp, parts) : null;
  return {id: c.id, nombre: tComp(c.nombre) + ' ' + anioComp(c.nombre), cat: comp.categoria || 'campeonato',
    jornada: Math.max(0, ...parts.map(p => +p.jornada || 0)), pj: parts.length, liga, tabla,
    sim: sim && sim.quedan ? {quedan: sim.quedan, filas: sim.filas.map(f => ({n: f.pr, pasa: f.pasa, g: f.g}))} : null};
}).filter(Boolean)"""


@contextlib.contextmanager
def navegador():
    """Sirve el repositorio en local y abre la web en Chromium."""
    from playwright.sync_api import sync_playwright

    class Silencio(http.server.SimpleHTTPRequestHandler):
        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(('127.0.0.1', 0), functools.partial(Silencio, directory=RAIZ))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f'http://127.0.0.1:{srv.server_port}/'
    try:
        with sync_playwright() as pw:
            opciones = {}
            if os.environ.get('CHROMIUM_PATH'):
                opciones['executable_path'] = os.environ['CHROMIUM_PATH']
            b = pw.chromium.launch(**opciones)
            ctx = b.new_context(viewport={'width': ANCHO, 'height': ALTO}, service_workers='block')
            # Solo la web local y las fuentes de Google
            permitido = (url, 'https://fonts.googleapis.com/', 'https://fonts.gstatic.com/')
            ctx.route('**/*', lambda r: r.continue_() if r.request.url.startswith(permitido) else r.abort())
            web = ctx.new_page()
            web.goto(url + '#/campeonatos', wait_until='networkidle')
            web.wait_for_function('typeof PARTIDOS !== "undefined" && PARTIDOS.length > 0')
            yield web, ctx, url
            b.close()
    finally:
        srv.shutdown()


# ─────────────────────────────────────────────────────────────────
# Imágenes
# ─────────────────────────────────────────────────────────────────
E = html.escape

CSS = """
*{box-sizing:border-box;margin:0;padding:0}
body{width:1080px;height:1350px;overflow:hidden;font-family:Inter,system-ui,sans-serif;background:#eef3ee;color:#15211a;
  display:flex;flex-direction:column}
.top{position:relative;overflow:hidden;color:#fff;padding:46px 64px 40px;flex:0 0 auto;
  background:linear-gradient(135deg,#00843f 0%,#005a2c 60%,#00401f 100%)}
.top.torneo{background:linear-gradient(135deg,#1f5f8b 0%,#123f60 100%)}
.top::before{content:"";position:absolute;right:-140px;top:-160px;width:520px;height:520px;border-radius:50%;
  border:60px solid rgba(255,255,255,.06)}
.top::after{content:"";position:absolute;left:0;right:0;bottom:0;height:10px;background:#C8102E}
.logo{height:56px;display:block;position:relative}
.kicker{position:relative;margin-top:28px;font:600 25px 'JetBrains Mono',monospace;letter-spacing:.14em;text-transform:uppercase;opacity:.85}
.titulo{position:relative;margin-top:6px;font:800 100px/.92 'Barlow Condensed',sans-serif;text-transform:uppercase;letter-spacing:.005em}
.titulo.medio{font-size:80px}
.sub{position:relative;margin-top:12px;font:500 29px Inter,sans-serif;opacity:.92}
.cuerpo{flex:1;padding:32px 56px 18px;display:flex;flex-direction:column;gap:18px;min-height:0;overflow:hidden}
.pie{flex:0 0 auto;display:flex;justify-content:space-between;align-items:center;padding:0 60px 40px;
  font:600 25px 'JetBrains Mono',monospace;color:#007A3D;letter-spacing:.04em}
.pie b{color:#C8102E}
.card{background:#fff;border-radius:26px;box-shadow:0 6px 22px rgba(0,60,30,.10);padding:20px 32px}
.meta{font:600 21px 'JetBrains Mono',monospace;letter-spacing:.06em;text-transform:uppercase;color:#5e6d63;
  white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.meta .chip{color:#007A3D}
.meta .chip.festival{color:#8a6d1f}
.eq{display:flex;align-items:center;justify-content:space-between;gap:24px;margin-top:4px}
.eq .n{font:700 46px/1.05 'Barlow Condensed',sans-serif;text-transform:uppercase;color:#6b7a70;min-width:0}
.eq .t{font:800 58px/1 'Barlow Condensed',sans-serif;color:#9aa69e;font-variant-numeric:tabular-nums}
.eq.gana .n{color:#15211a}
.eq.gana .t{color:#007A3D}
.eq.gana .n::after{content:" ●";color:#C8102E;font-size:28px;vertical-align:8px}
.ev{display:flex;gap:28px;align-items:stretch}
.dia{flex:0 0 150px;border-radius:20px;background:#007A3D;color:#fff;text-align:center;padding:16px 8px;
  display:flex;flex-direction:column;justify-content:center}
.dia .d1{font:600 24px 'JetBrains Mono',monospace;letter-spacing:.1em;opacity:.85}
.dia .d2{font:800 64px/1 'Barlow Condensed',sans-serif}
.dia .d3{font:600 26px 'JetBrains Mono',monospace;margin-top:4px}
.ev-info{flex:1;min-width:0;display:flex;flex-direction:column;justify-content:center;gap:10px}
.ev-lugar{font:700 34px/1.1 'Barlow Condensed',sans-serif;text-transform:uppercase}
.ev-lugar span{color:#5e6d63;font-weight:600}
.m{font:600 27px/1.25 Inter,sans-serif;color:#15211a}
.m small{display:block;font:600 19px 'JetBrains Mono',monospace;letter-spacing:.05em;text-transform:uppercase;color:#007A3D}
.m small.festival{color:#8a6d1f}
.m i{font-style:normal;color:#C8102E;font-weight:700;padding:0 8px}
.prob{display:flex;align-items:center;gap:12px;margin-top:6px;font:700 20px 'JetBrains Mono',monospace;color:#5e6d63}
.prob .b{flex:1;height:10px;border-radius:99px;background:#dfe7e1;overflow:hidden}
.prob .b span{display:block;height:100%;background:linear-gradient(90deg,#00843f,#005a2c)}
table{width:100%;border-collapse:separate;border-spacing:0 9px;margin-top:-9px}
td{background:#fff;padding:12px 20px;font:700 36px/1 'Barlow Condensed',sans-serif;text-transform:uppercase}
td:first-child{border-radius:18px 0 0 18px;width:84px;text-align:center}
td:last-child{border-radius:0 18px 18px 0}
td.num{text-align:right;font-variant-numeric:tabular-nums;color:#5e6d63;width:110px}
td.g{color:#007A3D;font-size:44px}
tr.pasa td{background:#e3f2e8}
tr.pasa td:first-child{box-shadow:inset 8px 0 0 #007A3D}
.pos{display:inline-flex;width:48px;height:48px;border-radius:50%;align-items:center;justify-content:center;
  background:#15211a;color:#fff;font-size:32px}
tr.pasa .pos{background:#007A3D}
th{font:600 20px 'JetBrains Mono',monospace;letter-spacing:.08em;color:#5e6d63;text-align:right;padding:0 20px}
th:nth-child(2){text-align:left}
.corte{font:600 21px 'JetBrains Mono',monospace;letter-spacing:.06em;color:#007A3D;text-transform:uppercase;margin-top:-4px}
.sim{display:grid;grid-template-columns:1fr 300px 120px;gap:14px 22px;align-items:center}
.sim .n{font:700 38px/1.05 'Barlow Condensed',sans-serif;text-transform:uppercase}
.sim .n small{display:block;font:500 21px Inter,sans-serif;text-transform:none;color:#5e6d63}
.sim .b{height:22px;border-radius:99px;background:#dfe7e1;overflow:hidden}
.sim .b span{display:block;height:100%;border-radius:99px;background:linear-gradient(90deg,#00843f,#005a2c)}
.sim .pc{font:800 50px/1 'Barlow Condensed',sans-serif;text-align:right;color:#007A3D}
.nota{font:500 21px/1.35 Inter,sans-serif;color:#5e6d63}
"""


def pagina(cuerpo, kicker, titulo, sub='', clase_top='', pagina_n=None):
    tam = ' medio' if len(titulo) > 20 else ''
    pag = f'<span>{pagina_n}</span>' if pagina_n else '<span></span>'
    return f"""<!doctype html><html><head><meta charset="utf-8">
<link href="https://fonts.googleapis.com/css2?family=Barlow+Condensed:wght@600;700;800&family=Inter:wght@500;600;700&family=JetBrains+Mono:wght@600&display=block" rel="stylesheet">
<style>{CSS}</style></head><body>
<div class="top {clase_top}"><img class="logo" src="logo-header.png" alt="">
<div class="kicker">{E(kicker)}</div><div class="titulo{tam}">{E(titulo)}</div>{f'<div class="sub">{E(sub)}</div>' if sub else ''}</div>
<div class="cuerpo">{cuerpo}</div>
<div class="pie"><span>eskupilota<b>stats</b>.com</span>{pag}</div>
</body></html>"""


def trocear(lista, n):
    return [lista[i:i + n] for i in range(0, len(lista), n)] or [[]]


def corto(comp):
    """'Campeonato Parejas Serie A 2027' -> 'Parejas Serie A 2027'"""
    return re.sub(r'^Campeonato ', '', comp)


def fase_corta(fase):
    """'Liguilla · 3ª jornada' -> '3ª jornada'"""
    return fase.split(' · ')[-1] if fase else ''


def nombres(l):
    return ' / '.join(E(x) for x in l)


def html_resultados(partidos, d):
    trozos = trocear(partidos, 4)
    paginas = []
    for i, trozo in enumerate(trozos):
        cards = ''.join(f"""<div class="card">
  <div class="meta"><span class="chip {'festival' if p['cat'] == 'festival' else ''}">{E(corto(p['comp']))}</span>{' · ' + E(fase_corta(p['fase'])) if p['fase'] else ''} · {E(p['fronton'])}</div>
  <div class="eq {'gana' if p['gana1'] else ''}"><span class="n">{nombres(p['e1'])}</span><span class="t">{p['p1']}</span></div>
  <div class="eq {'' if p['gana1'] else 'gana'}"><span class="n">{nombres(p['e2'])}</span><span class="t">{p['p2']}</span></div>
</div>""" for p in trozo)
        paginas.append(pagina(cards, 'Resultados', fecha_larga(d), f'{len(partidos)} partido{"s" if len(partidos) != 1 else ""}',
                              pagina_n=f'{i + 1}/{len(trozos)}' if len(trozos) > 1 else None))
    return paginas


def html_cartelera(eventos, desde, hasta):
    trozos = trocear(eventos, 3)
    paginas = []
    for i, trozo in enumerate(trozos):
        cards = ''
        for ev in trozo:
            d = fecha_de(ev['fecha'])
            ms = ''
            for m in ev['partidos'][:3]:
                e1 = ' – '.join(E(x) for x in m['e1'])
                e2 = ' – '.join(E(x) for x in m['e2'])
                prob = ''
                if m.get('prob') is not None:
                    p1 = round(m['prob'] * 100)
                    prob = f'<div class="prob"><span>{p1}%</span><span class="b"><span style="width:{p1}%"></span></span><span>{100 - p1}%</span></div>'
                ms += f"""<div class="m"><small class="{'festival' if m['cat'] == 'festival' else ''}">{E(corto(m['comp']))}</small>{e1}<i>vs</i>{e2}{prob}</div>"""
            lugar = E(ev['fronton']) + (f' <span>· {E(ev["ciudad"])}</span>' if ev['ciudad'] and ev['ciudad'] != ev['fronton'] else '')
            cards += f"""<div class="card ev"><div class="dia"><div class="d1">{DIAS_CORTOS[d.weekday()]}</div>
<div class="d2">{d.day:02d}/{d.month:02d}</div><div class="d3">{E(ev['hora'])}</div></div>
<div class="ev-info"><div class="ev-lugar">{lugar}</div>{ms}</div></div>"""
        paginas.append(pagina(cards, 'Cartelera de la semana', f'{desde.day} – {hasta.day} de {MESES[hasta.month - 1]}',
                              f'{len(eventos)} festival{"es" if len(eventos) != 1 else ""} · pronóstico según el Elo',
                              pagina_n=f'{i + 1}/{len(trozos)}' if len(trozos) > 1 else None))
    return paginas


def html_clasificacion(c):
    clase = 'torneo' if c['cat'] == 'torneo' else ''
    sub = (f'Jornada {c["jornada"]} · ' if c['jornada'] else '') + f'{c["pj"]} partidos jugados'
    filas = ''
    for i, f in enumerate(c['tabla'][:10]):
        pasa = 'pasa' if c['liga'] and i < 4 else ''
        filas += f"""<tr class="{pasa}"><td><span class="pos">{i + 1}</span></td><td>{nombres(f['n'])}</td>
<td class="num g">{f['g']}</td><td class="num">{f['p']}</td><td class="num">{'+' if f['dif'] > 0 else ''}{f['dif']}</td></tr>"""
    tabla = f"""<table><tr><th></th><th>{'PAREJA' if len(c['tabla'][0]['n']) > 1 else 'PELOTARI'}</th><th>V</th><th>D</th><th>DIF</th></tr>{filas}</table>
{'<div class="corte">■ Las 4 primeras pasan a semifinales</div>' if c['liga'] else ''}"""
    paginas = [pagina(tabla, 'Clasificación', corto(c['nombre']), sub, clase)]
    if c.get('sim'):
        lista = ''.join(f"""<div class="n">{nombres(f['n'])}<small>{f['g']} victoria{'s' if f['g'] != 1 else ''} ahora</small></div>
<div class="b"><span style="width:{f['pasa'] * 100:.1f}%"></span></div><div class="pc">{pc(f['pasa'])}</div>""" for f in c['sim']['filas'])
        cuerpo = f"""<div class="sim">{lista}</div>
<div class="nota">Simulación de los {c['sim']['quedan']} partidos que faltan, 4.000 veces, con la probabilidad del Elo de cada pareja.</div>"""
        paginas.append(pagina(cuerpo, '¿Quién pasa a semifinales?', corto(c['nombre']), 'Probabilidad de acabar entre las 4 primeras', clase))
    return paginas


PRESENTACION_ES = """👋 ¡Hola! Eskupilota Stats llega a Instagram.

Desde hoy, aquí vas a encontrar cada día y de forma automática:
🏆 Los resultados de la pelota a mano profesional
📅 La cartelera de la semana, con el pronóstico de cada partido
📈 La clasificación de los campeonatos y quién tiene más opciones de llegar a semifinales

Y todas las estadísticas, el Elo de cada pelotari y la porra en eskupilotastats.com"""

PRESENTACION_EU = """👋 Kaixo! Eskupilota Stats Instagramera iritsi da.

Gaurtik aurrera, egunero eta automatikoki, hemen aurkituko dituzu:
🏆 Esku pilota profesionaleko emaitzak
📅 Asteko kartelera, partida bakoitzaren pronostikoarekin
📈 Txapelketen sailkapena eta finalerdietara iristeko aukera gehien dituztenak

Eta estatistika guztiak, pilotari bakoitzaren Elo-a eta porra, eskupilotastats.com webgunean"""


def texto_presentacion():
    return '\n\n'.join([PRESENTACION_ES, '— — —', PRESENTACION_EU, HASHTAGS])


def html_presentacion():
    puntos = [('🏆', 'Resultados', 'Emaitzak', 'cada día · egunero'),
              ('🎯', 'Cartelera y pronóstico', 'Kartelera eta pronostikoa', 'cada lunes · astelehenero'),
              ('📈', 'Clasificación y simulación', 'Sailkapena eta simulazioa', 'cada jornada · jardunaldi bakoitzean')]
    filas = ''.join(f"""<div class="pr-f"><span class="pr-ic">{ic}</span><span class="pr-t"><b>{E(es)}</b><i>{E(eu)}</i><small>{E(cu)}</small></span>
</div>""" for ic, es, eu, cu in puntos)
    return f"""<!doctype html><html><head><meta charset="utf-8">
<link href="https://fonts.googleapis.com/css2?family=Barlow+Condensed:wght@600;700;800&family=Inter:wght@500;600;700&family=JetBrains+Mono:wght@600&display=block" rel="stylesheet">
<style>{CSS}
body{{background:radial-gradient(circle at 30% 20%,#00a04c 0%,#007A3D 35%,#004d26 100%);color:#fff;align-items:center;text-align:center}}
body::after{{content:"";position:absolute;left:0;right:0;bottom:0;height:14px;background:#C8102E}}
.pr-logo{{width:300px;height:300px;margin-top:92px;border-radius:66px;box-shadow:0 24px 60px rgba(0,0,0,.35)}}
.pr-hola{{margin-top:46px;font:800 128px/.9 'Barlow Condensed',sans-serif;text-transform:uppercase;letter-spacing:.01em}}
.pr-hola span{{color:#ffd6dc}}
.pr-sub{{margin-top:18px;font:600 34px/1.3 Inter,sans-serif;opacity:.95}}
.pr-sub i{{display:block;font-style:normal;opacity:.75;font-size:30px}}
.pr-lista{{margin:52px 70px 0;display:flex;flex-direction:column;gap:18px;width:940px}}
.pr-f{{display:flex;align-items:center;gap:24px;background:rgba(255,255,255,.12);border:2px solid rgba(255,255,255,.18);
  border-radius:24px;padding:20px 28px;text-align:left}}
.pr-ic{{font-size:50px}}
.pr-t{{flex:1;display:flex;flex-direction:column}}
.pr-t b{{font:700 40px/1.05 'Barlow Condensed',sans-serif;text-transform:uppercase}}
.pr-t i{{font:500 26px Inter,sans-serif;font-style:normal;opacity:.8}}
.pr-t small{{margin-top:6px;font:600 19px 'JetBrains Mono',monospace;text-transform:uppercase;letter-spacing:.06em;color:#ffd6dc}}
.pr-web{{margin-top:auto;margin-bottom:58px;font:700 34px 'JetBrains Mono',monospace;letter-spacing:.04em}}
.pr-web b{{color:#ffd6dc}}
</style></head><body>
<img class="pr-logo" src="icon-512.png" alt="">
<div class="pr-hola">Kaixo! <span>·</span> ¡Hola!</div>
<div class="pr-sub">Eskupilota Stats llega a Instagram<i>Eskupilota Stats Instagramera iritsi da</i></div>
<div class="pr-lista">{filas}</div>
<div class="pr-web">eskupilota<b>stats</b>.com</div>
</body></html>"""


def pc(x):
    return '>99%' if x >= 0.995 else '<1%' if 0 < x <= 0.005 else f'{round(x * 100)}%'


def renderizar(ctx, url, paginas, prefijo):
    os.makedirs(IG_DIR, exist_ok=True)
    pg = ctx.new_page()
    rutas = []
    for i, contenido in enumerate(paginas, 1):
        pg.set_content(contenido.replace('<head>', f'<head><base href="{url}">', 1), wait_until='networkidle')
        pg.evaluate('document.fonts.ready')
        ruta = os.path.join(IG_DIR, f'{prefijo}-{i}.jpg')
        pg.screenshot(path=ruta, type='jpeg', quality=90, clip={'x': 0, 'y': 0, 'width': ANCHO, 'height': ALTO})
        rutas.append(os.path.relpath(ruta, RAIZ))
    pg.close()
    return rutas


# ─────────────────────────────────────────────────────────────────
# Textos
# ─────────────────────────────────────────────────────────────────
LIMITE_TEXTO = 2200


def recortar(lineas, cola):
    """Quita líneas del final hasta que el texto quepa en Instagram (con «…»)."""
    lineas = list(lineas)
    if len('\n'.join(lineas + cola)) <= LIMITE_TEXTO:
        return '\n'.join(lineas + cola)
    while lineas and len('\n'.join(lineas + ['…'] + cola)) > LIMITE_TEXTO:
        lineas.pop()
    return '\n'.join(lineas + ['…'] + cola)


def texto_resultados(partidos, d):
    lineas = [f'🏆 Resultados del {fecha_larga(d)}', '']
    for p in partidos:
        g, pe = (p['e1'], p['e2']) if p['gana1'] else (p['e2'], p['e1'])
        tg, tp = max(p['p1'], p['p2']), min(p['p1'], p['p2'])
        lineas.append(f"▪️ {' / '.join(g)} {tg}-{tp} {' / '.join(pe)} ({p['comp']}{', ' + p['fase'] if p['fase'] else ''})")
    lineas += ['', '📊 Estadísticas, Elo y clasificaciones en eskupilotastats.com', '', HASHTAGS]
    return '\n'.join(lineas)


def texto_cartelera(eventos, desde, hasta):
    lineas = [f'📅 Cartelera del {desde.day} al {hasta.day} de {MESES[hasta.month - 1]}', '']
    for ev in eventos:
        d = fecha_de(ev['fecha'])
        lineas.append(f"▪️ {DIAS[d.weekday()].capitalize()} {d.day} · {ev['hora']} · {ev['fronton']}")
        for m in ev['partidos']:
            lineas.append(f"   {' – '.join(m['e1'])} vs {' – '.join(m['e2'])}")
    return recortar(lineas, ['', '🔮 Pronóstico de cada partido y porra en eskupilotastats.com', '', HASHTAGS])


def texto_clasificacion(c):
    lineas = [f"📈 Clasificación · {c['nombre']}" + (f" (jornada {c['jornada']})" if c['jornada'] else ''), '']
    for i, f in enumerate(c['tabla'][:8]):
        lineas.append(f"{i + 1}. {' / '.join(f['n'])} · {f['g']}-{f['p']}")
    if c.get('sim'):
        fav = c['sim']['filas'][0]
        lineas += ['', f"🔮 Favorita para semifinales: {' / '.join(fav['n'])} ({pc(fav['pasa'])})"]
    lineas += ['', 'Todo el campeonato en eskupilotastats.com', '', HASHTAGS]
    return '\n'.join(lineas)


# ─────────────────────────────────────────────────────────────────
# Qué toca publicar
# ─────────────────────────────────────────────────────────────────
def leer_estado():
    try:
        with open(ESTADO, encoding='utf-8') as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {'publicados': {}}


def esperados_en_cartelera(cart, fecha):
    """Partidos con pelotaris anunciados que la cartelera daba para ese día."""
    return sum(1 for ev in cart['partidos'] + cart['recientes'] if ev['fecha'] == fecha
               for m in ev['partidos'] if '?' not in m['e1'] + m['e2'])


def generar(tipo='auto', fecha=None, forzar=False, ahora=None):
    ahora = ahora or datetime.now(TZ)
    hoy = ahora.date()
    publicados = leer_estado().get('publicados', {})
    hecho = lambda clave: not forzar and clave in publicados
    sello = ahora.strftime('%Y%m%d-%H%M')
    posts = []
    with navegador() as (web, ctx, url):
        cart = web.evaluate(JS_CARTELERA)
        quiero = lambda t: tipo in (t, 'auto')

        # Resultados
        if quiero('resultados'):
            if fecha:
                fechas = [fecha]
            elif tipo == 'resultados':
                fechas = web.evaluate(JS_FECHAS)[:1]
            else:
                fechas = []
                for f in web.evaluate(JS_FECHAS):
                    d = fecha_de(f)
                    if ahora.hour >= 20 and d == hoy:
                        # Por la noche, solo si ya han llegado todos los del día
                        hay = len(web.evaluate(JS_RESULTADOS, f))
                        if hay and hay >= esperados_en_cartelera(cart, f):
                            fechas.append(f)
                    elif ahora.hour < 20 and hoy - timedelta(days=2) <= d < hoy:
                        fechas.append(f)
            for f in fechas:
                clave = f'resultados-{fecha_de(f).isoformat()}'
                partidos = web.evaluate(JS_RESULTADOS, f)
                if not partidos or hecho(clave):
                    continue
                # Primero campeonatos y torneos, los festivales al final
                partidos.sort(key=lambda p: (p['cat'] == 'festival', p['comp']))
                d = fecha_de(f)
                imgs = renderizar(ctx, url, html_resultados(partidos, d), f'{sello}-resultados-{d.isoformat()}')
                posts.append({'clave': clave, 'imagenes': imgs, 'texto': texto_resultados(partidos, d)})

        # Cartelera de la semana (lunes por la mañana)
        if tipo == 'cartelera' or (tipo == 'auto' and hoy.weekday() == 0 and ahora.hour < 14):
            desde, hasta = hoy, hoy + timedelta(days=6)
            iso = desde.isocalendar()
            clave = f'cartelera-{iso[0]}-W{iso[1]:02d}'
            eventos = [ev for ev in cart['partidos'] if desde <= fecha_de(ev['fecha']) <= hasta and ev['partidos']]
            if eventos and not hecho(clave):
                imgs = renderizar(ctx, url, html_cartelera(eventos, desde, hasta), f'{sello}-cartelera')
                posts.append({'clave': clave, 'imagenes': imgs, 'texto': texto_cartelera(eventos, desde, hasta)})

        # Presentación de la cuenta (solo a mano)
        if tipo == 'presentacion' and not hecho('presentacion'):
            imgs = renderizar(ctx, url, [html_presentacion()], f'{sello}-presentacion')
            posts.append({'clave': 'presentacion', 'imagenes': imgs, 'texto': texto_presentacion()})

        # Clasificación de los campeonatos en juego (lunes por la noche)
        if tipo == 'clasificacion' or (tipo == 'auto' and hoy.weekday() == 0 and ahora.hour >= 20):
            for c in web.evaluate(JS_CLASIFICACION):
                clave = f"clasificacion-{c['id']}-{('j' + str(c['jornada'])) if c['jornada'] else c['pj']}"
                if not c['tabla'] or hecho(clave):
                    continue
                imgs = renderizar(ctx, url, html_clasificacion(c), f"{sello}-clasificacion-{c['id']}")
                posts.append({'clave': clave, 'imagenes': imgs, 'texto': texto_clasificacion(c)})

    os.makedirs(IG_DIR, exist_ok=True)
    with open(PENDIENTES, 'w', encoding='utf-8') as fh:
        json.dump(posts, fh, ensure_ascii=False, indent=1)
    for p in posts:
        print(f"• {p['clave']}: {len(p['imagenes'])} imagen(es)\n{p['texto']}\n")
    print(f'{len(posts)} publicacion(es) pendiente(s)')
    limpiar_imagenes(hoy)
    return posts


def limpiar_imagenes(hoy):
    """Instagram guarda su copia: las imágenes viejas sobran en el repositorio."""
    for f in os.listdir(IG_DIR) if os.path.isdir(IG_DIR) else []:
        m = re.match(r'(\d{8})-\d{4}-.*\.jpg$', f)
        if m and (hoy - datetime.strptime(m.group(1), '%Y%m%d').date()).days > DIAS_IMAGENES:
            os.remove(os.path.join(IG_DIR, f))


# ─────────────────────────────────────────────────────────────────
# Publicación (API de Instagram, cuentas profesionales)
# ─────────────────────────────────────────────────────────────────
class ErrorInstagram(RuntimeError):
    pass


def api(metodo, ruta, token, **params):
    import requests
    params['access_token'] = token
    r = requests.request(metodo, f'{API}/{ruta}', data=params if metodo == 'POST' else None,
                         params=params if metodo == 'GET' else None, timeout=60)
    try:
        j = r.json()
    except ValueError:
        raise ErrorInstagram(f'{ruta}: HTTP {r.status_code}')
    if 'error' in j:
        raise ErrorInstagram(f"{ruta}: {j['error'].get('message')}")
    return j


def esperar_contenedor(cid, token, intentos=40):
    for _ in range(intentos):
        estado = api('GET', cid, token, fields='status_code').get('status_code')
        if estado == 'FINISHED':
            return
        if estado in ('ERROR', 'EXPIRED'):
            raise ErrorInstagram(f'contenedor {cid}: {estado}')
        time.sleep(5)
    raise ErrorInstagram(f'contenedor {cid}: no terminó')


def publicar_post(urls, texto, token, uid):
    if len(urls) == 1:
        cid = api('POST', f'{uid}/media', token, image_url=urls[0], caption=texto)['id']
    else:
        hijos = [api('POST', f'{uid}/media', token, image_url=u, is_carousel_item='true')['id'] for u in urls[:10]]
        for h in hijos:
            esperar_contenedor(h, token)
        cid = api('POST', f'{uid}/media', token, media_type='CAROUSEL', children=','.join(hijos), caption=texto)['id']
    esperar_contenedor(cid, token)
    return api('POST', f'{uid}/media_publish', token, creation_id=cid)['id']


def esperar_en_la_web(urls, minutos=15):
    """GitHub Pages tarda un poco en publicar las imágenes recién subidas."""
    import requests
    limite = time.time() + minutos * 60
    pendientes = list(urls)
    while pendientes and time.time() < limite:
        pendientes = [u for u in pendientes
                      if not _es_imagen(requests.get(u + '?v=' + str(int(time.time())), timeout=30))]
        if pendientes:
            time.sleep(20)
    if pendientes:
        raise ErrorInstagram(f'no están en la web: {pendientes}')


def _es_imagen(r):
    return r.status_code == 200 and r.headers.get('content-type', '').startswith('image/')


def publicar():
    try:
        with open(PENDIENTES, encoding='utf-8') as fh:
            posts = json.load(fh)
    except (OSError, ValueError):
        posts = []
    if not posts:
        print('Nada que publicar')
        return 0
    token, uid = os.environ.get('IG_ACCESS_TOKEN'), os.environ.get('IG_USER_ID')
    if not token or not uid:
        print('Sin IG_ACCESS_TOKEN / IG_USER_ID: modo prueba, no se publica nada.')
        for p in posts:
            print(f"• {p['clave']}: {', '.join(WEB + i for i in p['imagenes'])}")
        return 0
    estado = leer_estado()
    fallos = 0
    for p in posts:
        urls = [WEB + i for i in p['imagenes']]
        try:
            esperar_en_la_web(urls)
            mid = publicar_post(urls, p['texto'], token, uid)
        except ErrorInstagram as e:
            print(f"✗ {p['clave']}: {e}")
            fallos += 1
            continue
        estado.setdefault('publicados', {})[p['clave']] = {
            'fecha': datetime.now(TZ).strftime('%d/%m/%Y %H:%M'), 'id': mid}
        print(f"✓ {p['clave']} publicado ({mid})")
    with open(ESTADO, 'w', encoding='utf-8') as fh:
        json.dump(estado, fh, ensure_ascii=False, indent=1, sort_keys=True)
    os.remove(PENDIENTES)
    return 1 if fallos else 0


def cuenta():
    """Dice en qué cuenta se publicaría (sin publicar nada)."""
    token, uid = os.environ.get('IG_ACCESS_TOKEN'), os.environ.get('IG_USER_ID')
    if not token or not uid:
        print('Faltan los secretos IG_ACCESS_TOKEN / IG_USER_ID')
        return 1
    try:
        c = api('GET', uid, token, fields='username,name,followers_count,media_count')
    except ErrorInstagram as e:
        print(f'✗ La llave y el número no funcionan juntos: {e}')
        return 1
    print(f"✓ Se publicaría en @{c.get('username')} ({c.get('name', '')}) · "
          f"{c.get('followers_count', '?')} seguidores · {c.get('media_count', '?')} publicaciones")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='orden', required=True)
    g = sub.add_parser('generar')
    g.add_argument('--tipo', default='auto', choices=['auto', 'resultados', 'cartelera', 'clasificacion', 'presentacion'])
    g.add_argument('--fecha', help='DD/MM/AAAA (solo resultados)')
    g.add_argument('--forzar', action='store_true', help='aunque ya se haya publicado')
    sub.add_parser('publicar')
    sub.add_parser('cuenta', help='en qué cuenta se publicaría, sin publicar')
    a = ap.parse_args()
    if a.orden == 'generar':
        generar(a.tipo, a.fecha, a.forzar)
        return 0
    if a.orden == 'cuenta':
        return cuenta()
    return publicar()


if __name__ == '__main__':
    sys.exit(main())
