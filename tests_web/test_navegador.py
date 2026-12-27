# -*- coding: utf-8 -*-
"""
Pruebas de la web en un navegador de verdad (Chromium con Playwright).

Levantan un servidor local con el repositorio y recorren la web como un
usuario: enlaces directos, botón atrás, cambio de idioma, comparadores,
campeonatos, mapa, cartelera, modo oscuro, móvil, teclado y las páginas
estáticas de pelotaris. Las peticiones a otros dominios (fuentes, teselas
del mapa) se bloquean: la web tiene que funcionar sin ellas.

    pip install -r requirements-web.txt
    python -m playwright install chromium      # solo la primera vez
    python -m unittest discover tests_web -v

Están separadas de tests/ (scrapers) para que el workflow nocturno no
necesite el navegador.
"""

import base64
import functools
import http.server
import os
import re
import threading
import unittest

try:
    from playwright.sync_api import sync_playwright
except ImportError:          # sin Playwright instalado, se saltan
    sync_playwright = None

RAIZ = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
EXTERNO = re.compile(r'^https?://(?!127\.0\.0\.1)')


def _cartelera_prueba():
    from datetime import date, timedelta
    d = date.today() + timedelta(days=3)
    return {'actualizado': d.strftime('%d/%m/%Y 00:00'), 'partidos': [{
        'fecha': d.strftime('%d/%m/%Y'), 'hora': '17:00', 'fronton': 'LABRIT', 'ciudad': 'Pamplona', 'fuente': 'baiko',
        'competicion': 'Festival', 'cartel': ['LASO – IZTUETA // ALTUNA III – MARTIJA'], 'partidos': [{'eq1': ['LASO', 'IZTUETA'], 'eq2': ['ALTUNA III', 'MARTIJA']}]}]}


CARTELERA_PRUEBA = _cartelera_prueba()


class _Silencioso(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a):
        pass


@unittest.skipIf(sync_playwright is None, 'Playwright no está instalado')
class Web(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        handler = functools.partial(_Silencioso, directory=RAIZ)
        cls.servidor = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
        threading.Thread(target=cls.servidor.serve_forever, daemon=True).start()
        cls.url = f'http://127.0.0.1:{cls.servidor.server_port}/'
        cls.pw = sync_playwright().start()
        cls.navegador = cls.pw.chromium.launch()

    @classmethod
    def tearDownClass(cls):
        cls.navegador.close()
        cls.pw.stop()
        cls.servidor.shutdown()

    def pagina(self, ruta='', ancho=1300, esquema='light', descargas=False, cartelera=None):
        ctx = self.navegador.new_context(viewport={'width': ancho, 'height': 900},
                                         color_scheme=esquema, accept_downloads=descargas)
        self.addCleanup(ctx.close)
        pg = ctx.new_page()
        pg.set_default_timeout(15000)
        self.errores = []
        pg.on('pageerror', lambda e: self.errores.append(str(e)))
        pg.route(EXTERNO, lambda r: r.abort())
        if cartelera is not None:       # cartelera fija, sin depender de la del día
            pg.route('**/data/cartelera.json*', lambda r: r.fulfill(json=cartelera))
        pg.goto(self.url + ruta, wait_until='networkidle')
        pg.wait_for_function('typeof PARTIDOS !== "undefined" && PARTIDOS.length > 0')
        return pg

    def seccion(self, pg):
        return pg.evaluate("document.querySelector('.section.active').id")

    def tearDown(self):
        self.assertEqual(getattr(self, 'errores', []), [], 'errores de JavaScript en la página')

    # ── Carga y rutas ──
    def test_carga_sin_errores_y_sin_leaflet(self):
        peticiones = []
        ctx = self.navegador.new_context()
        self.addCleanup(ctx.close)
        pg = ctx.new_page()
        pg.on('request', lambda r: peticiones.append(r.url))
        pg.route(EXTERNO, lambda r: r.abort())
        pg.goto(self.url, wait_until='networkidle')
        self.assertGreater(pg.evaluate('PARTIDOS.length'), 1000)
        self.assertFalse(any('leaflet' in u for u in peticiones), 'el mapa solo se carga al abrir Frontones')

    def test_enlace_directo_y_atras(self):
        pg = self.pagina('#/pelotari/laso')
        self.assertEqual(self.seccion(pg), 'sec-pelotaris')
        self.assertEqual(pg.text_content('#perfilTitle').strip(), 'LASO')
        pg.click('header nav button[onclick*="campeonatos"]')
        self.assertTrue(pg.evaluate('location.hash').startswith('#/campeonato'))
        pg.go_back()
        pg.wait_for_timeout(300)
        self.assertEqual(pg.evaluate('location.hash'), '#/pelotari/laso')

    def test_ruta_desconocida_va_a_resultados(self):
        pg = self.pagina('#/no-existe')
        self.assertEqual(self.seccion(pg), 'sec-partidos')

    # ── Idioma ──
    def test_cambio_de_idioma_mantiene_la_vista(self):
        pg = self.pagina('#/pelotari/laso')
        pg.click('#langEu')
        self.assertEqual(pg.text_content('header nav button[onclick*="campeonatos"]').strip(), 'Txapelketak')
        self.assertEqual(self.seccion(pg), 'sec-pelotaris')
        self.assertEqual(pg.evaluate('document.documentElement.lang'), 'eu')

    def test_idioma_en_la_url(self):
        pg = self.pagina('?lang=eu#/ranking')
        self.assertEqual(pg.evaluate('LANG'), 'eu')
        self.assertIn('lang=eu', pg.get_attribute('link[rel=canonical]', 'href'))
        pg.click('#langEs')
        self.assertIn('lang=es', pg.evaluate('location.search'))

    # ── Comparador de parejas ──
    def test_comparador_tres_de_cuatro(self):
        pg = self.pagina('#/comparador')
        pg.click('[onclick*="setCompType(\'parejas\'"]')
        for sel, valor in (('#c4d1', 'P.ETXEBERRIA'), ('#c4d2', 'ALTUNA III')):
            pg.select_option(sel, valor)
        pg.select_option('#c4z1', 'ZABALETA')
        pg.select_option('#c4z2', 'MARTIJA')
        pg.evaluate('renderC4()')
        ultimo = pg.locator('.c4-bloque').last
        self.assertIn('3', ultimo.locator('.c4-bloque-title').inner_text())
        self.assertGreater(ultimo.locator('.pc-card').count(), 0)
        self.assertTrue(ultimo.locator('.c4-sin-chip').count() >= 2)
        # Siempre una de las parejas completa y enfrente uno de la otra: no vale
        # Ezkurdia / Iztueta contra Elordi / Albisu para Ezkurdia-Albisu vs Zabala-Iztueta
        ok = pg.evaluate('''() => {
          const cuatro = ['EZKURDIA','ALBISU','ZABALA','IZTUETA'];
          const ps = c4TresDeCuatro(cuatro, PARTIDOS);
          const mal = ps.filter(p => {
            const a = pels(p.equipo1), b = pels(p.equipo2);
            const par = (e,x,y) => e.includes(x) && e.includes(y);
            return !(par(a,'EZKURDIA','ALBISU') || par(b,'EZKURDIA','ALBISU') || par(a,'ZABALA','IZTUETA') || par(b,'ZABALA','IZTUETA'));
          });
          return [ps.length, mal.length];
        }''')
        self.assertEqual(ok[1], 0)

    # ── Campeonatos ──
    def test_campeonato_con_cuadro_de_eliminatorias(self):
        # 4 y Medio Serie B 2025 (fases del historial de Baiko): octavos,
        # liguilla de cuartos, semifinales y final
        pg = self.pagina('#/campeonato/COMP004')
        rondas = pg.locator('.an-ko-col')
        self.assertEqual(rondas.count(), 4)
        self.assertEqual(rondas.nth(0).locator('.an-ko-m').count(), 4)
        self.assertEqual(rondas.nth(2).locator('.an-ko-m').count(), 2)
        self.assertEqual(rondas.nth(3).locator('.an-ko-m').count(), 1)
        self.assertTrue(pg.locator('.an-campeon').is_visible())

    def test_fases_con_liguilla_del_historial(self):
        # 4 y Medio Serie A 2025, importado del historial de Baiko: octavos,
        # liguilla de cuartos (grupos A y B), semifinales, final y tercer puesto
        pg = self.pagina('#/campeonato/COMP002')
        cols = pg.locator('.an-ko-col')
        self.assertEqual(cols.count(), 4)
        self.assertEqual(pg.locator('.an-ko-col.liga .an-ko-grupo').count(), 2)
        # En cada grupo se resaltan los dos que pasan a semifinales
        self.assertEqual(pg.locator('.an-ko-col.liga .an-ko-grupo').first.locator('.an-ko-eq.gana').count(), 2)
        self.assertIn('ETXEBERRIA', pg.locator('.an-campeon').inner_text())

    def test_filtros_competicion_y_anio(self):
        pg = self.pagina('#/campeonatos')
        pg.select_option('#campSel', label='Campeonato 4 y Medio Serie A')
        # Al elegir la competición sale su año más reciente
        anios = pg.locator('#campAnio option').all_text_contents()
        self.assertEqual(anios, sorted(anios, reverse=True))
        self.assertEqual(pg.input_value('#campAnio'), pg.locator('#campAnio option').first.get_attribute('value'))
        pg.select_option('#campAnio', label='2023')
        self.assertIn('2023', pg.text_content('.an-camp-nombre'))
        self.assertIn('#/campeonato/', pg.evaluate('location.hash'))
        # Sin competiciones repetidas en el desplegable
        nombres = pg.locator('#campSel option').all_text_contents()
        self.assertEqual(len(nombres), len(set(nombres)))

    def test_clasificacion_de_campeonato(self):
        pg = self.pagina('#/campeonatos')
        pg.click('#cpTab-clasificacion')
        self.assertTrue(pg.evaluate('location.hash').endswith('/clasificacion'))
        self.assertGreater(pg.locator('#campContent table tbody tr').count(), 3)

    def test_portada_de_campeonatos(self):
        pg = self.pagina('#/campeonatos')
        # Últimos campeones: tarjetas que abren su competición
        self.assertGreater(pg.locator('.cpc-card').count(), 2)
        pg.click('.cpc-card >> nth=1')
        self.assertIn('fin', pg.get_attribute('.cp-hero .cp-estado', 'class'))
        self.assertEqual(pg.locator('.cpc-card.on').count(), 1)
        # Los que se juegan ahora (si los hay) salen destacados y abren su ficha en juego
        if pg.locator('.cpv-card').count():
            pg.click('.cpv-card >> nth=0')
            self.assertIn('vivo', pg.get_attribute('.cp-hero .cp-estado', 'class'))
            self.assertEqual(pg.locator('.cpv-card.on').count(), 1)

    def test_simulador_de_la_liguilla(self):
        # Parejas Serie B 2026 a mitad de liguilla: se recorta a los primeros
        # partidos para que haya partidos por jugar sea cual sea la fecha
        pg = self.pagina('#/campeonatos')
        n = pg.evaluate("""() => {
          const comp = Object.values(CAT_COMPETICIONES).find(c => c.nombre==='Campeonato Parejas Serie A 2026');
          const parts = PARTIDOS.filter(p => p.competicion===comp.nombre && p.fase==='eliminatoria')
            .sort((a,b)=>parseDate(a.fecha)-parseDate(b.fecha)).slice(0, 20);
          const sim = cpSimular(comp, parts);
          return [sim.quedan, sim.filas.length, Math.round(sim.filas.reduce((s,f)=>s+f.pasa,0))];
        }""")
        self.assertEqual(n, [36, 8, 4])   # 56 - 20 por jugar; 8 parejas; pasan 4

    def test_pestanas_del_campeonato(self):
        # Parejas Serie A 2026: campeones LASO / ALBISU
        pg = self.pagina('#/campeonato/COMP026')
        self.assertIn('fin', pg.get_attribute('.cp-hero .cp-estado', 'class'))
        self.assertIn('LASO', pg.inner_text('.an-campeon-nombre'))
        # Partidos: 12 por fase, «Ver todos» y buscador
        pg.click('#cpTab-partidos')
        visibles = lambda: pg.locator('#cpPanel .cp-m:visible').count()
        antes = visibles()
        pg.click('.cp-mas >> nth=0')
        self.assertGreater(visibles(), antes)
        pg.fill('#cpBuscar', 'albisu')
        self.assertTrue(all('ALBISU' in t for t in pg.locator('#cpPanel .cp-m:visible').all_inner_texts()))
        pg.click('.cp-fase-f .pf-sug >> text=Final')
        self.assertEqual(pg.locator('#cpPanel .cp-bloque').count(), 1)
        # Estadísticas e historial
        pg.click('#cpTab-estadisticas')
        self.assertEqual(pg.locator('#cpPanel .an-kpi-v').count(), 4)
        pg.click('#cpTab-historial')
        self.assertGreater(pg.locator('.cp-hist-f').count(), 1)
        self.assertEqual(pg.locator('.cp-hist-f.on').count(), 1)
        pg.click('.cp-hist-f:not(.on) .cp-hist-anio >> nth=0')
        self.assertNotIn('COMP026', pg.evaluate('location.hash'))
        self.assertTrue(pg.evaluate('location.hash').endswith('/historial'))

    def test_jornadas_del_campeonato(self):
        # Parejas Serie A 2027: la última jornada sale elegida y se puede navegar
        pg = self.pagina('#/campeonato/COMP256/jornadas')
        self.assertEqual(pg.locator('.cp-jor-f .pf-sug.on').count(), 1)
        ultima = pg.inner_text('.cp-jor-tit h3')
        self.assertGreater(pg.locator('#cpPanel .pc-card .pc-eq.r').count(), 0)
        pg.click('.cp-jor-f .pf-sug >> nth=0')
        self.assertIn('1', pg.inner_text('.cp-jor-tit h3'))
        self.assertNotEqual(pg.inner_text('.cp-jor-tit h3'), ultima)
        # Ninguna pareja juega dos veces en la misma jornada (oficiales incluidas)
        n = pg.evaluate("""() => {
          const c = CAT_COMPETICIONES['COMP256'], ps = PARTIDOS.filter(p=>p.competicion===c.nombre);
          return cpGruposJornadas(c, ps).map(g=>g.ps.length);
        }""")
        self.assertTrue(all(x <= 4 for x in n), n)
        pg.click('.cp-jor-flecha >> nth=1')
        self.assertTrue(pg.evaluate('location.hash').endswith('/jornadas'))

    def test_partidos_de_la_liguilla(self):
        # Serie B 2027: los partidos de fase «liga» salen en «Partidos», con la tarjeta roja/azul
        pg = self.pagina('#/campeonato/COMP257/partidos')
        self.assertGreater(pg.locator('#cpPanel .cp-m .pc-card').count(), 10)
        self.assertGreater(pg.locator('#cpPanel .pc-eq.r').count(), 10)

    def test_ultimos_partidos_del_perfil(self):
        pg = self.pagina('#/pelotari/laso')
        self.assertEqual(pg.inner_text('.pf-ult-f .pf-sug.on'), '10')
        suma = lambda: sum(int(pg.inner_text(f'.pf-ult-kpis > div:nth-child({i}) .an-kpi-v')) for i in (1, 2))
        self.assertEqual(suma(), 10)
        pg.click('.pf-ult-f .pf-sug >> text=25')
        self.assertEqual(suma(), 25)
        self.assertEqual(pg.locator('.pf-ult-forma .an-chip').count(), 25)
        # De un vistazo: racha y las tres filas destacadas con su barra
        self.assertEqual(pg.locator('.pf-hls .pf-hl').count(), 3)
        self.assertTrue(pg.locator('.pf-racha .an-chip').count() > 0)

    # ── Perfil y ranking ──
    def test_perfil_por_fronton_y_mejor_pareja(self):
        pg = self.pagina('#/pelotari/laso/parejas')
        self.assertTrue(pg.locator('.pf-mejor').is_visible())
        self.assertGreater(pg.locator('.vd-row').count(), 3)
        # Frontones: 10 y el botón «Ver todos»
        pg.click('#pfTab-frontones')
        self.assertTrue(pg.evaluate('location.hash').endswith('/laso/frontones'))
        self.assertEqual(pg.locator('.pf-frontones .vd-row').count(), 10)
        pg.click('.pf-ver-mas')
        self.assertGreater(pg.locator('.pf-frontones .vd-row').count(), 10)
        # Ordenar por mejor %: de mayor a menor
        pg.click('.pf-orden .seg-btn >> nth=1')
        pcts = [int(x.rstrip('%')) for x in pg.locator('.pf-frontones .vd-num b').all_inner_texts()]
        self.assertEqual(pcts, sorted(pcts, reverse=True))

    def test_pestanas_y_buscador_del_perfil(self):
        pg = self.pagina('#/pelotari/laso')
        self.assertEqual(pg.get_attribute('.pf-tab.on', 'data-tab'), 'resumen')
        self.assertTrue(pg.locator('.pf-donut').is_visible())
        # Con el teclado se pasa a la siguiente pestaña
        pg.focus('#pfTab-resumen')
        pg.keyboard.press('ArrowRight')
        self.assertEqual(pg.get_attribute('.pf-tab.on', 'data-tab'), 'parejas')
        pg.click('#pfTab-rivales')
        self.assertGreater(pg.locator('.vd-row').count(), 3)
        pg.click('#pfTab-partidos')
        self.assertEqual(pg.locator('#pfPartidosList .m-card-row').count(), 5)
        # Buscador: todos los resultados son en ese frontón
        pg.click('#pfTab-buscar')
        pg.fill('#pfBuscar', 'labrit')
        pg.wait_for_selector('#pfBuscarRes .m-card-row')
        fechas = pg.locator('#pfBuscarRes .m-card-fecha').all_inner_texts()
        self.assertTrue(fechas and all('LABRIT' in f.upper() for f in fechas))
        pg.fill('#pfBuscar', 'zzzz')
        pg.wait_for_timeout(300)
        self.assertEqual(pg.locator('#pfBuscarRes .m-card-row').count(), 0)
        # Atrás vuelve a la pestaña anterior
        pg.go_back()
        self.assertEqual(pg.get_attribute('.pf-tab.on', 'data-tab'), 'partidos')

    def test_filtros_en_la_ficha(self):
        pg = self.pagina('#/pelotari/laso')
        # Los filtros de la lista no se ven: van detrás del botón «Filtrar»
        self.assertFalse(pg.locator('#sec-pelotaris > .filter-panel').is_visible())
        self.assertFalse(pg.locator('#pfFiltros').is_visible())
        pj = lambda: int(pg.locator('.pf-sgrid .pf-s').nth(2).locator('.v').inner_text())
        total = pj()
        pg.click('#btnFiltrarPf')
        self.assertTrue(pg.locator('#pfFiltros').is_visible())
        companero = pg.locator('#pfComp option').nth(1).get_attribute('value')
        pg.select_option('#pfComp', companero)
        self.assertLess(pj(), total)
        self.assertEqual(pg.inner_text('#btnFiltrarPf .btn-filtrar-n'), '1')
        self.assertTrue(pg.locator('#pfFiltros').is_visible())          # sigue abierto
        pg.select_option('#pfAnio', '2025')
        self.assertEqual(pg.inner_text('#btnFiltrarPf .btn-filtrar-n'), '2')
        pg.click('#pfFiltros .btn-ghost')                                # limpiar
        self.assertEqual(pj(), total)
        # Al volver, la lista de pelotaris y sus filtros aparecen de nuevo
        pg.click('#btnVolver')
        self.assertTrue(pg.locator('#sec-pelotaris > .filter-panel').is_visible())

    def test_palmares_en_el_perfil(self):
        pg = self.pagina('#/pelotari/laso')
        self.assertTrue(pg.locator('.pf-palmares').is_visible())
        txapelas = int(pg.locator('.pf-palm-cifras b').first.inner_text())
        self.assertGreaterEqual(txapelas, 2)
        self.assertEqual(pg.locator('.pf-palmares .rk-txapela.camp, .pf-palmares .rk-txapela.torn').count(), txapelas)

    def test_foto_con_credito_y_sin_foto_la_inicial(self):
        pg = self.pagina('#/pelotari/laso')
        # Las peticiones a otros dominios están bloqueadas: la foto se da en línea
        with open(os.path.join(RAIZ, 'icon-192.png'), 'rb') as f:
            png = 'data:image/png;base64,' + base64.b64encode(f.read()).decode()
        foto = {'url': png,
                'autor': 'Ane', 'autor_url': 'https://commons.wikimedia.org/wiki/User:Ane',
                'licencia': 'CC BY-SA 4.0', 'licencia_url': 'https://creativecommons.org/licenses/by-sa/4.0',
                'commons': 'https://commons.wikimedia.org/wiki/File:Laso.jpg'}
        pg.evaluate("f => { FOTO_POR_NOMBRE['LASO'] = f; openPerfil(_perfilNombre); }", foto)
        pg.wait_for_function("document.querySelector('.pf-foto img').complete")
        self.assertTrue(pg.locator('.pf-foto img').is_visible())
        self.assertEqual(pg.inner_text('.pf-foto figcaption'), 'Foto: Ane · CC BY-SA 4.0 · Wikimedia Commons')
        self.assertEqual(pg.locator('.pf-foto figcaption a').evaluate_all('as => as.map(a => a.href)'),
                         [foto['autor_url'], foto['licencia_url'], foto['commons']])
        # Si la foto no carga, se queda la inicial y no se ve el crédito
        pg.evaluate("f => { FOTO_POR_NOMBRE['LASO'] = {...f, url: 'https://upload.wikimedia.org/no-carga.jpg'}; openPerfil(_perfilNombre); }", foto)
        pg.wait_for_selector('.pf-foto.sin-foto', state='attached')
        self.assertEqual(pg.inner_text('.pf-inicial'), 'L')
        self.assertFalse(pg.locator('.pf-foto figcaption').is_visible())
        # Sin foto, la inicial
        pg.evaluate("delete FOTO_POR_NOMBRE['LASO']; openPerfil(_perfilNombre)")
        self.assertEqual(pg.locator('.pf-foto img').count(), 0)
        self.assertTrue(pg.locator('.pf-inicial').is_visible())

    def test_seguir_pelotari_y_cartelera(self):
        pg = self.pagina('#/cartelera', cartelera=CARTELERA_PRUEBA)
        pg.wait_for_selector('.cart-evento')
        self.assertTrue(pg.locator('.cart-seg-tip').is_visible())
        # Un pelotari que está en la cartelera
        nombre = pg.evaluate('''() => { for(const ev of _CART_EVENTOS) for(const p of ev.partidos||[])
            for(const n of [...(p.eq1||[]), ...(p.eq2||[])]){ const r = resolverPelotari(n); if(r) return r; } return null; }''')
        self.assertIsNotNone(nombre)
        pg.evaluate(f"goToPel({nombre!r})")
        pg.wait_for_selector('#btnSeguir')
        pg.wait_for_timeout(200)
        pg.click('#btnSeguir')
        self.assertEqual(pg.get_attribute('#btnSeguir', 'aria-pressed'), 'true')
        pg.evaluate("goToNav('cartelera')")
        pg.wait_for_selector('.cart-seg')
        self.assertGreater(pg.locator('.cart-seg-fila').count(), 0)
        self.assertGreater(pg.locator('.cart-seguido').count(), 0)
        # Se guarda en el navegador y se deja de seguir
        self.assertIn(nombre, pg.evaluate('seguidos()'))
        pg.evaluate(f"toggleSeguir({nombre!r})")
        self.assertEqual(pg.evaluate('seguidos()'), [])

    def test_ficha_jpg_con_el_filtro(self):
        pg = self.pagina('#/pelotari/laso', descargas=True)
        with pg.expect_download() as d:
            pg.click('button[onclick^="descargarFicha"]')
        self.assertEqual(d.value.suggested_filename, 'ficha-laso.jpg')
        with open(d.value.path(), 'rb') as f:
            self.assertEqual(f.read(3), b'\xff\xd8\xff')          # JPEG
        # Con filtro de año y modalidad, el nombre del fichero lo indica
        pg.evaluate("activeYearPel='2025'; activeTipo='campeonato'; renderPCards(); openPerfil('LASO')")
        with pg.expect_download() as d:
            pg.click('button[onclick^="descargarFicha"]')
        self.assertEqual(d.value.suggested_filename, 'ficha-laso-campeonato-2025.jpg')

    def test_ranking_oficial(self):
        pg = self.pagina('#/ranking')
        pg.wait_for_selector('#rk2 .rk2-pod')
        self.assertEqual(pg.locator('#rk2 .rk2-pod').count(), 3)
        self.assertGreater(pg.locator('#rk2 .rk2-fila').count(), 10)
        # Ordenado por Elo, de mayor a menor
        elos = [int(x) for x in pg.locator('#rk2 .rk2-elo').all_inner_texts()]
        self.assertEqual(elos, sorted(elos, reverse=True))
        self.assertEqual(pg.locator('#rk2 .rk2-bump .rk2-linea').count(), 10)
        self.assertEqual(pg.locator('#rk2 .rk2-rec').count(), 5)
        # Zagueros: solo zagueros
        pg.click('#rk2Tabs [data-tipo="zaguero"]')
        nombres = pg.locator('#rk2 .rk2-nom .clk').all_inner_texts()
        self.assertTrue(nombres and pg.evaluate("ns => ns.every(n => getRol(n) === 'zaguero')", nombres))
        # Empresa
        pg.click('#rk2Filtros .emp-pills button:nth-child(3)')    # Baiko
        nombres = pg.locator('#rk2 .rk2-nom .clk').all_inner_texts()
        self.assertTrue(pg.evaluate("ns => ns.every(n => ['baiko','ambas'].includes(getEmpresa(n)))", nombres))
        # Las tablas de antes siguen en «Más estadísticas»
        pg.click('#rk2Mas summary')
        self.assertTrue(pg.locator('#rkContent').is_visible())

    def test_ranking_de_parejas(self):
        pg = self.pagina('#/ranking')
        pg.click('#rk2Mas summary')
        pg.click('#rktab-parejas')
        self.assertEqual(pg.locator('.rk-card').count(), 2)
        # Cada pelotari de la pareja enlaza a su perfil
        pg.locator('.rk-card .rk-name .clk').first.click()
        pg.wait_for_timeout(300)
        self.assertTrue(pg.evaluate('location.hash').startswith('#/pelotari/'))

    def test_ranking_elo(self):
        pg = self.pagina('#/ranking')
        pg.click('#rk2Mas summary')
        pg.click('#rktab-elo')
        self.assertGreaterEqual(pg.locator('#rkContent tbody tr').count(), 10)
        # Gráfico con la evolución de los cinco primeros
        self.assertEqual(pg.locator('.rk-elo-graf path').count(), 5)
        self.assertEqual(pg.locator('.rk-leyenda span').count(), 5)

    def test_ranking_tabla_ordenable(self):
        pg = self.pagina('#/ranking')
        pg.click('#rk2Mas summary')
        filas = pg.locator('.rk-tabla tbody tr')
        self.assertGreater(filas.count(), 20)
        victorias = lambda: [int(x) for x in pg.locator('.rk-tabla tbody tr td:nth-child(4)').all_inner_texts()]
        v = victorias()
        self.assertEqual(v, sorted(v, reverse=True))
        # Ordenar por partidos jugados, y al pulsar otra vez al revés
        pg.click('.rk-th button[onclick*="\'pj\'"]')
        pj = [int(x) for x in pg.locator('.rk-tabla tbody tr td:nth-child(3)').all_inner_texts()]
        self.assertEqual(pj, sorted(pj, reverse=True))
        pg.click('.rk-th button[onclick*="\'pj\'"]')
        pj = [int(x) for x in pg.locator('.rk-tabla tbody tr td:nth-child(3)').all_inner_texts()]
        self.assertEqual(pj, sorted(pj))

    def test_ranking_por_porcentaje(self):
        pg = self.pagina('#/ranking')
        pg.click('#rk2Mas summary')
        pg.click('.rk-ordenar .pill:has-text("% victorias")')
        filas = [(int(pj), int(pct.rstrip('%'))) for pj, pct in zip(
            pg.locator('.rk-tabla tbody tr td:nth-child(3)').all_inner_texts(),
            pg.locator('.rk-tabla tbody tr td:nth-child(6)').all_inner_texts())]
        con_minimo = [pct for pj, pct in filas if pj >= 10]
        self.assertEqual(con_minimo, sorted(con_minimo, reverse=True))
        self.assertTrue(all(pj >= 10 for pj, _ in filas[:len(con_minimo)]))     # los de pocos partidos, al final
        # También en Del vs Zag
        pg.click('#rktab-roles')
        pg.click('.rk-ordenar .pill:has-text("% victorias")')
        pcts = [int(x.rstrip('%')) for x in pg.locator('.rk-card').first.locator('.rk-stat.pg').all_inner_texts()]
        self.assertEqual(pcts, sorted(pcts, reverse=True))

    def test_ranking_por_categoria(self):
        pg = self.pagina('#/ranking')
        pg.click('#rk2Mas summary')
        total = sum(int(x) for x in pg.locator('.rk-tabla tbody tr td:nth-child(3)').all_inner_texts())
        pg.click('#catPillsRk [data-cat="oficial"]')
        oficiales = sum(int(x) for x in pg.locator('.rk-tabla tbody tr td:nth-child(3)').all_inner_texts())
        pg.click('#catPillsRk [data-cat="festival"]')
        festivales = sum(int(x) for x in pg.locator('.rk-tabla tbody tr td:nth-child(3)').all_inner_texts())
        self.assertLess(oficiales, total)
        self.assertEqual(oficiales + festivales, total)

    def test_ranking_titulos(self):
        pg = self.pagina('#/ranking')
        pg.click('#rk2Mas summary')
        pg.click('#ahtab-rk-hist')
        pg.click('#rktab-titulos')
        self.assertGreater(pg.locator('.rk-tabla tbody tr').count(), 5)
        self.assertGreater(pg.locator('.rk-txapela.camp').count(), 5)
        primero = int(pg.locator('.rk-tabla tbody tr').first.locator('td:nth-child(3)').inner_text())
        self.assertGreaterEqual(primero, 2)

    # ── Frontones y mapa ──
    def test_ficha_del_fronton_con_tarjetas(self):
        pg = self.pagina('#/frontones')
        pg.evaluate("abrirFronton('LABRIT')")
        pg.wait_for_selector('#frontonDetail .pc-card')
        self.assertGreaterEqual(pg.locator('#frontonDetail .pc-card .pc-eq.r').count(), 6)
        self.assertEqual(pg.locator('#frontonDetail .an-partidos').count(), 0)
        self.assertEqual(pg.locator('#frontonDetail .pc-fron').count(), 0)

    def test_mapa_de_frontones(self):
        pg = self.pagina('#/frontones')
        pg.wait_for_selector('.fmap-cluster')
        # Todos los frontones con coordenadas están en el mapa, agrupados
        self.assertGreater(pg.evaluate('_frontonCapa.getLayers().length'), 100)
        # Encuadrado en la zona de los frontones, no en toda España
        self.assertGreaterEqual(pg.evaluate('_frontonMap.getZoom()'), 7)
        # La atribución va plegada en un botón ⓘ y se abre al pulsarlo
        self.assertFalse(pg.is_visible('.fmap-atrib-txt'))
        pg.click('.fmap-atrib-btn')
        self.assertIn('OpenStreetMap', pg.text_content('.fmap-atrib-txt'))
        self.assertTrue(pg.is_visible('.fmap-atrib-txt'))

    # ── Cartelera ──
    def test_cartelera_y_calendario(self):
        pg = self.pagina('#/cartelera', descargas=True)
        pg.wait_for_timeout(500)
        botones = pg.locator('.cart-evento-btns button')
        if not botones.count():
            self.skipTest('La cartelera no tiene partidos ahora mismo')
        with pg.expect_download() as d:
            botones.first.click()
        with open(d.value.path(), encoding='utf-8', newline='') as f:
            ics = f.read()
        self.assertTrue(ics.startswith('BEGIN:VCALENDAR'))
        self.assertIn('DTSTART;TZID=Europe/Madrid:', ics)
        self.assertTrue(all(len(linea.encode()) <= 75 for linea in ics.split('\r\n')))

    def test_cartelera_lleva_a_estadisticas(self):
        pg = self.pagina('#/cartelera')
        pg.wait_for_timeout(500)
        tarjetas = pg.locator('.cart-partido-card')
        if not tarjetas.count():
            self.skipTest('La cartelera no tiene partidos ahora mismo')
        # Sin paso intermedio de "Opciones": se pulsa y va al comparador
        tarjetas.first.locator('.an-previa, .cart-partido-equipos').first.click()
        pg.wait_for_timeout(400)
        self.assertEqual(pg.evaluate('location.hash'), '#/comparador')

    def test_resultados_por_festivales(self):
        pg = self.pagina('', ancho=390)
        pg.wait_for_selector('#partVeladas .velada')
        # Por defecto, los 10 últimos festivales y sin filtros ni lista
        self.assertEqual(pg.locator('#partVeladas .velada').count(), 10)
        self.assertFalse(pg.locator('#fComp').is_visible())
        self.assertFalse(pg.locator('#mCards').is_visible())
        # «Todos los partidos»: la lista completa
        pg.click('.part-modos .seg-btn[data-modo="todos"]')
        self.assertTrue(pg.locator('#mCards .m-card-row').first.is_visible())
        self.assertFalse(pg.locator('#partVeladas').is_visible())
        # «Filtrar»: los filtros sobre todos los partidos
        pg.click('.part-modos .seg-btn[data-modo="veladas"]')
        pg.click('#btnFiltrarPart')
        self.assertTrue(pg.locator('#fComp').is_visible())
        self.assertTrue(pg.locator('#mCards').is_visible())
        pg.select_option('#fCat', 'festival')
        self.assertEqual(pg.inner_text('#btnFiltrarPart .btn-filtrar-n'), '1')

    def test_cara_a_cara_filtros_de_cada_pelotari(self):
        pg = self.pagina('#/comparador')
        pg.wait_for_selector('#h2hFil1 .ypill')
        n = lambda i: pg.locator(f'#h2hP{i} option').count() - 1
        antes = n(1)
        pg.click('#h2hFil1 button:has-text("Zagueros")')
        self.assertTrue(0 < n(1) < antes)
        self.assertEqual(n(2), antes)    # el otro selector no cambia
        opciones = pg.eval_on_selector_all('#h2hP1 option', 'os => os.slice(1).map(o => o.value)')
        self.assertTrue(pg.evaluate("ns => ns.every(n => getRol(n) === 'zaguero')", opciones))
        # El elegido sigue en la lista aunque cambie el filtro
        pg.select_option('#h2hP1', opciones[0])
        pg.click('#h2hFil1 button:has-text("Delanteros")')
        self.assertEqual(pg.eval_on_selector('#h2hP1', 's => s.value'), opciones[0])

    def test_comparador_parejas_filtros_de_cada_pareja(self):
        pg = self.pagina('#/comparador')
        pg.click('[onclick*="setCompType(\'parejas\'"]')
        pg.wait_for_selector('#c4Fil1 .ypill')
        n = lambda id: pg.locator(f'#{id} option').count() - 1
        dels, zags = n('c4d1'), n('c4z1')
        pg.click('#c4Fil1 .emp-pills button:nth-child(2)')    # Aspe
        self.assertTrue(0 < n('c4d1') < dels)
        self.assertTrue(0 < n('c4z1') < zags)
        self.assertEqual(n('c4d2'), dels)    # la otra pareja no cambia
        opciones = pg.eval_on_selector_all('#c4d1 option', 'os => os.slice(1).map(o => o.value)')
        self.assertTrue(pg.evaluate("ns => ns.every(n => ['aspe','ambas'].includes(getEmpresa(n)))", opciones))

    def test_atras_cierra_el_menu(self):
        pg = self.pagina('#/ranking', ancho=390)
        pg.click('#hamburgerBtn')
        self.assertTrue(pg.locator('#drawer.open').count())
        pg.go_back()
        pg.wait_for_timeout(300)
        self.assertEqual(pg.locator('#drawer.open').count(), 0)
        self.assertEqual(self.seccion(pg), 'sec-ranking')     # sigue en la misma sección

    def test_nombre_completo(self):
        pg = self.pagina('#/pelotaris')
        pg.wait_for_selector('#pCards .pcard')
        pg.fill('#pSearch', 'jokin')
        self.assertEqual(pg.locator('#pCards .pname').first.inner_text().split('\n')[0].strip(), 'ALTUNA III')
        pg.locator('#pCards .pcard').first.click()
        pg.wait_for_selector('.pf-completo')
        self.assertEqual(pg.inner_text('.pf-completo'), 'Jokin Altuna')

    def test_frontones_por_provincia_y_comarca(self):
        pg = self.pagina('#/frontones')
        pg.wait_for_selector('#frontonGrid .fronton-card')
        total = pg.locator('#frontonGrid .fronton-card').count()
        pg.click('#provPillsFron button:has-text("Gipuzkoa")')
        gipuzkoa = pg.locator('#frontonGrid .fronton-card').count()
        self.assertTrue(0 < gipuzkoa < total)
        # Con una provincia principal salen sus comarcas
        pg.click('#comPillsFron button:has-text("Goierri")')
        nombres = pg.locator('#frontonGrid .fname').all_inner_texts()
        self.assertTrue(0 < len(nombres) < gipuzkoa)
        self.assertTrue(pg.evaluate("n => n.every(f => geoFronton(f).comarca === 'Goierri')", nombres))
        # La Rioja también tiene comarcas; el resto, solo la provincia
        pg.click('#provPillsFron button:has-text("La Rioja")')
        self.assertGreater(pg.locator('#comPillsFron button').count(), 2)
        pg.click('#provPillsFron button:has-text("Soria")')
        self.assertEqual(pg.locator('#comPillsFron').count(), 0)
        self.assertGreater(pg.locator('#frontonGrid .fronton-card').count(), 0)

    def test_filtro_por_empresa_en_pelotaris(self):
        pg = self.pagina('#/pelotaris')
        pg.wait_for_selector('#pCards .pcard')
        total = pg.locator('#pCards .pcard').count()
        pg.click('#empPillsPel [data-emp="aspe"]')
        nombres = pg.locator('#pCards .pname').all_inner_texts()
        self.assertTrue(0 < len(nombres) < total)
        # Todos de Aspe (o de las dos) y con su logo
        self.assertTrue(pg.evaluate("n => n.every(x => ['aspe','ambas'].includes(getEmpresa(x.trim())))", nombres))
        self.assertEqual(pg.locator('#pCards .pcard .logo-emp.aspe').count(), len(nombres))
        pg.click('#empPillsPel [data-emp="todas"]')
        self.assertEqual(pg.locator('#pCards .pcard').count(), total)
        # Estado (por defecto en activo) y posición
        pg.click('#estPillsPel [data-est="todos"]')
        todos = pg.locator('#pCards .pcard').count()
        pg.click('#estPillsPel [data-est="retirados"]')
        self.assertEqual(total + pg.locator('#pCards .pcard').count(), todos)
        pg.click('#posPillsPel [data-pos="zaguero"]')
        self.assertEqual(pg.locator('.pel-group-header.del').count(), 0)

    def test_duelo_individual_desde_la_cartelera(self):
        pg = self.pagina('#/cartelera')
        pg.wait_for_timeout(500)
        i = pg.evaluate('''() => [...document.querySelectorAll('.cart-partido-card')].findIndex(c => {
            const p = JSON.parse(decodeURIComponent(c.dataset.partido));
            return (p.modalidad === 'cuatro' || p.modalidad === 'mano') && (p.eq1||[]).length === 1 && (p.eq2||[]).length === 1
              && resolverPelotari(p.eq1[0]) && resolverPelotari(p.eq2[0]); })''')
        if i < 0:
            self.skipTest('No hay partidos individuales en la cartelera ahora mismo')
        tarjeta = pg.locator('.cart-partido-card').nth(i)
        # El cara a cara de la tarjeta, si sale, es solo de esa modalidad
        filas = tarjeta.locator('.an-previa-row .an-prob-l').all_inner_texts()
        self.assertFalse(any(f.strip() == 'Cara a cara' for f in filas))
        tarjeta.locator('.cart-partido-equipos').click()
        pg.wait_for_selector('#h2hRes .duelo')
        self.assertEqual(pg.evaluate('h2hMod'), 'todas')
        self.assertTrue(pg.locator('#h2hRes .duelo-general').is_visible())
        # Los partidos van en la misma tarjeta que en el resto de listas
        self.assertGreater(pg.locator('#h2hRes .pc-card').count(), 0)
        self.assertEqual(pg.locator('#h2hRes table').count(), 0)

    def test_partido_de_la_cartelera_como_imagen(self):
        pg = self.pagina('#/cartelera', descargas=True)
        pg.wait_for_timeout(500)
        botones = pg.locator('.cart-img-btn')
        if not botones.count():
            self.skipTest('La cartelera no tiene partidos ahora mismo')
        with pg.expect_download() as d:
            botones.first.click()
        self.assertTrue(d.value.suggested_filename.startswith('partido-'))
        with open(d.value.path(), 'rb') as f:
            self.assertEqual(f.read(3), b'\xff\xd8\xff')
        self.assertEqual(pg.evaluate('location.hash'), '#/cartelera')      # no va a estadísticas

    def test_cara_a_cara_como_imagen(self):
        pg = self.pagina('#/comparador', descargas=True)
        pg.select_option('#h2hP1', 'LASO')
        pg.select_option('#h2hP2', 'JAKA')
        with pg.expect_download() as d:
            pg.click('#h2hRes button[onclick="compartirH2H()"]')
        self.assertEqual(d.value.suggested_filename, 'cara-a-cara-laso-jaka.jpg')

    def test_estadisticas_del_fronton(self):
        pg = self.pagina('#/frontones')
        pg.evaluate("abrirFronton('LABRIT')")
        pg.wait_for_selector('.an-fron-stats')
        self.assertGreater(pg.locator('.an-fron-anios > div').count(), 2)
        self.assertGreater(pg.locator('.an-fron-stats tbody tr').count(), 10)

    def test_cartelera_sin_partidos_jugados(self):
        pg = self.pagina('#/cartelera')
        r = pg.evaluate("""(() => {
          const p = PARTIDOS[0];
          const eq = e => [e.delantero, e.zaguero].filter(Boolean).map(n => n.toUpperCase());
          const jugado = {eq1: eq(p.equipo2), eq2: eq(p.equipo1)};          // al revés: da igual el orden
          const pendiente = {eq1: ['NADIE'], eq2: ['NINGUNO']};
          const ev = (ps) => ({fecha: p.fecha, hora: '18:00', fronton: p.fronton, partidos: ps});
          return {
            mixta: quitarJugados([ev([jugado, pendiente])]).map(e => e.partidos.length),
            toda_jugada: quitarJugados([ev([jugado])]).length,
            otro_dia: quitarJugados([{...ev([jugado]), fecha: '01/01/2099'}]).length,
          };
        })()""")
        self.assertEqual(r, {'mixta': [1], 'toda_jugada': 0, 'otro_dia': 1})

    def test_filtro_del_fronton(self):
        pg = self.pagina('#/frontones')
        # La pestaña solo tiene el buscador: sin filtros de modalidad ni año
        self.assertEqual(pg.locator('#pillsFron, #yearPillsFron').count(), 0)
        pg.evaluate("abrirFronton('LABRIT')")
        pg.wait_for_selector('.fr-filtro')
        total = int(pg.locator('#frontonDetail .an-kpi-v').first.inner_text())
        self.assertFalse(pg.locator('.fr-filtro-c').is_visible())        # plegado hasta pulsar «Filtro»
        pg.click('.fr-filtro summary')
        pg.select_option('.fr-filtro-c select >> nth=0', 'LASO')
        pg.wait_for_selector('.fr-pel-balance')
        con_laso = int(pg.locator('#frontonDetail .an-kpi-v').first.inner_text())
        self.assertLess(con_laso, total)
        self.assertIn('LASO', pg.locator('.fr-pel-balance').inner_text())
        anio = pg.eval_on_selector_all('.fr-filtro-c select >> nth=1 >> option', 'os => os.map(o => o.value)')[1]
        pg.select_option('.fr-filtro-c select >> nth=1', anio)
        self.assertEqual(pg.locator('.fr-filtro-n').inner_text(), '2')
        pg.click('.fr-filtro-c .btn-ghost')
        self.assertEqual(int(pg.locator('#frontonDetail .an-kpi-v').first.inner_text()), total)
        # Al abrir otro frontón el filtro se vacía
        pg.select_option('.fr-filtro-c select >> nth=0', 'LASO')
        pg.evaluate("abrirFronton('ADARRAGA')")
        self.assertEqual(pg.locator('.fr-filtro-n').count(), 0)

    def test_comparar_temporadas(self):
        pg = self.pagina('#/pelotari/laso/anios')
        pg.wait_for_selector('#pfTemporadas')
        pg.select_option('#tmpA', '2024')
        pg.select_option('#tmpB', '2025')
        cab = pg.locator('.pf-temp-tabla thead th').all_inner_texts()
        self.assertEqual(cab[1:], ['2024', '2025'])
        self.assertGreater(pg.locator('.pf-temp-mejor').count(), 0)

    def test_compartir_por_whatsapp(self):
        pg = self.pagina('#/ranking', ancho=390)
        pg.evaluate("window.open = (u) => { window.__abierto = u; }")
        pg.click('#hamburgerBtn')
        pg.click('.drawer .app-wa')
        url = pg.evaluate('window.__abierto')
        self.assertTrue(url.startswith('https://wa.me/?text='))
        self.assertIn('eskupilotastats.com', url)
        self.assertIn('%23%2Franking', url)

    def test_instalar_app(self):
        pg = self.pagina()
        visibles = lambda: pg.evaluate("[...document.querySelectorAll('.app-instalar')].filter(b => !b.hidden).length")
        self.assertEqual(visibles(), 0)            # el navegador aún no ofrece instalarla
        # El navegador avisa de que se puede instalar: aparece en el menú y el pie
        pg.evaluate("""(() => { const e = new Event('beforeinstallprompt');
          e.prompt = () => { window.__instalada = 1; }; e.userChoice = Promise.resolve({outcome: 'accepted'});
          window.dispatchEvent(e); })()""")
        self.assertEqual(visibles(), 2)
        pg.locator('.site-footer .app-instalar').click()
        pg.wait_for_timeout(200)
        self.assertEqual(pg.evaluate('window.__instalada'), 1)
        self.assertEqual(visibles(), 0)
        # Dentro de la app (abierta desde la APK) no se ofrece
        pg.evaluate("sessionStorage.setItem('eskupilota-app','1')")
        pg.evaluate("""(() => { const e = new Event('beforeinstallprompt'); e.prompt = () => {};
          e.userChoice = Promise.resolve({}); window.dispatchEvent(e); })()""")
        self.assertEqual(visibles(), 0)
        # Sin dirección de APK, el enlace de Android no sale
        self.assertEqual(pg.evaluate("[...document.querySelectorAll('.app-apk')].filter(a => !a.hidden).length"), 0)

    # ── Móvil, modo oscuro y accesibilidad ──
    def test_movil_sin_scroll_horizontal(self):
        pg = self.pagina(ancho=390)
        for ruta in ('#/resultados', '#/cartelera', '#/pelotari/laso', '#/comparador',
                     '#/ranking', '#/campeonato/COMP004', '#/frontones', '#/contacto'):
            pg.goto(self.url + ruta)
            pg.wait_for_timeout(400)
            ancho = pg.evaluate('document.documentElement.scrollWidth')
            self.assertLessEqual(ancho, 390, f'{ruta} desborda en móvil')

    def test_modo_oscuro(self):
        pg = self.pagina(esquema='dark')
        fondo = pg.evaluate('getComputedStyle(document.body).backgroundColor')
        r, g, b = map(int, re.findall(r'\d+', fondo)[:3])
        self.assertLess(r + g + b, 150, 'el fondo debería ser oscuro')

    def test_teclado(self):
        pg = self.pagina('#/pelotaris')
        tarjeta = pg.locator('.pcard').first
        self.assertEqual(tarjeta.get_attribute('role'), 'button')
        tarjeta.focus()
        pg.keyboard.press('Enter')
        pg.wait_for_timeout(300)
        self.assertTrue(pg.evaluate('location.hash').startswith('#/pelotari/'))
        # El primer Tab lleva al enlace "Saltar al contenido"
        pg.goto(self.url)
        pg.keyboard.press('Tab')
        self.assertIn('skip-link', pg.evaluate('document.activeElement.className'))

    def test_formularios_con_etiqueta(self):
        pg = self.pagina('#/pelotari/laso')     # incluye los filtros del perfil
        sin_etiqueta = pg.evaluate("""[...document.querySelectorAll('input,select,textarea')]
          .filter(el => el.type !== 'hidden' && !el.labels?.length && !el.getAttribute('aria-label'))
          .map(el => el.id)""")
        self.assertEqual(sin_etiqueta, [])

    # ── Páginas estáticas ──
    def test_paginas_de_pelotaris_coinciden_con_la_web(self):
        pg = self.pagina()
        web = pg.evaluate("""(() => {
          const act = getActivePlayers();
          const rk = Object.keys(ELO).filter(n => act.has(n.toUpperCase())).sort((a,b) => ELO[b]-ELO[a]);
          return rk.slice(0, 5).map(n => [slugify(n), Math.round(ELO[n]), rk.indexOf(n)+1]);
        })()""")
        for slug, elo, pos in web:
            pg.goto(f'{self.url}pelotari/{slug}/')
            kpis = dict(zip(pg.locator('.kpi span').all_text_contents(), pg.locator('.kpi b').all_text_contents()))
            self.assertEqual(int(kpis['Elo']), elo, slug)
            self.assertTrue(any(v == f'{pos}º' for v in kpis.values()), slug)
        pg.goto(f'{self.url}eu/pelotari/')
        self.assertEqual(pg.evaluate('document.documentElement.lang'), 'eu')


    def test_paginas_de_competiciones_y_frontones(self):
        pg = self.pagina()
        campeon = pg.evaluate("""(() => {
          const f = PARTIDOS.find(p => p.competicion === 'Campeonato Manomanista Serie A 2025' && p.fase === 'final');
          return f[f.ganador].delantero;
        })()""")
        pg.goto(f'{self.url}competicion/')
        pg.click('a[href="/competicion/campeonato-manomanista-serie-a-2025/"]')
        self.assertIn('Manomanista', pg.locator('h1').inner_text())
        self.assertIn(campeon, pg.locator('main p').first.inner_text())
        pg.click('a.cta')
        pg.wait_for_selector('#campContent .an-campeon')
        self.assertTrue(pg.evaluate('location.hash').startswith('#/campeonato/'))
        pg.goto(f'{self.url}fronton/labrit/')
        self.assertIn('Labrit', pg.locator('h1').inner_text())
        pg.click('a.cta')
        pg.wait_for_function("document.getElementById('frontonDetail').innerText.length > 0")
        self.assertEqual(pg.evaluate('location.hash'), '#/fronton/labrit')
        pg.goto(f'{self.url}eu/fronton/')
        self.assertEqual(pg.evaluate('document.documentElement.lang'), 'eu')


    # ── Porra (Supabase simulado) ──
    def pagina_porra(self, con_sesion, ancho=1300, admin=False, ligas=()):
        import base64
        import json as _json
        from datetime import datetime, timedelta, timezone
        ctx = self.navegador.new_context(viewport={'width': ancho, 'height': 900})
        self.addCleanup(ctx.close)
        uid = '00000000-0000-0000-0000-00000000000a'
        if con_sesion:
            b64 = lambda d: base64.urlsafe_b64encode(_json.dumps(d).encode()).decode().rstrip('=')
            exp = int((datetime.now(timezone.utc) + timedelta(days=30)).timestamp())
            jwt = b64({'alg': 'HS256', 'typ': 'JWT'}) + '.' + b64({'sub': uid, 'exp': exp, 'role': 'authenticated', 'aud': 'authenticated'}) + '.firma'
            sesion = {'access_token': jwt, 'refresh_token': 'r', 'token_type': 'bearer', 'expires_in': 2592000, 'expires_at': exp,
                      'user': {'id': uid, 'email': 'jon@example.com', 'aud': 'authenticated', 'role': 'authenticated'}}
            ctx.add_init_script(f"localStorage.setItem('sb-nckeadvyeymewibrqpuj-auth-token', {_json.dumps(_json.dumps(sesion))})")
        ahora = datetime.now(timezone.utc)
        inicio = (ahora + timedelta(minutes=70)).isoformat()            # se cierra 1 h antes: aún abierto
        cierre = (ahora + timedelta(minutes=10)).isoformat()
        pasado = (ahora - timedelta(hours=3)).isoformat()
        self.porra_envios = []
        self.porra_rpc = []
        respuestas = {
            'perfiles': [{'alias': 'Jon', 'admin': admin}],
            'porra_abiertos': [{'id': 'p1', 'inicio': inicio, 'competicion': 'Campeonato Manomanista Serie A 2026', 'fase': 'final',
                                'fronton': 'Bizkaia', 'eq1': ['LASO'], 'eq2': ['ALTUNA III'], 'categoria': 'campeonato',
                                'activo': None, 'pronosticable': True, 'cierre': cierre}]
                              + ([{'id': 'p2', 'inicio': inicio, 'competicion': 'Festival', 'fronton': 'Bizkaia', 'eq1': ['JAKA'],
                                   'eq2': ['DARIO'], 'categoria': 'festival', 'activo': None, 'pronosticable': False}] if admin else []),
            'porra_config': [{'modo': 'oficiales'}],
            'porra_partidos': [{'id': 'p0', 'competicion': 'Campeonato Manomanista Serie A 2026', 'categoria': 'campeonato',
                                'inicio': pasado, 'eq1': ['LASO'], 'eq2': ['JAKA'], 'estado': 'jugado', 'puntos1': 22, 'puntos2': 18},
                               {'id': 'f0', 'competicion': 'Festival', 'categoria': 'festival', 'inicio': pasado,
                                'eq1': ['A'], 'eq2': ['B'], 'estado': 'abierto'}],
            'porra_podio_torneos': [{'competicion': 'Campeonato Manomanista Serie A 2026', 'cierre': cierre}],
            'porra_podios_puntuados': [],
            'porra_ligas': list(ligas),
            'porra_miembros': [{'liga': l['id'], 'usuario': uid, 'perfiles': {'alias': 'Jon'}} for l in ligas],
            'porra_crear_liga': [{'id': 'nueva', 'codigo': 'XYZ789'}],
            'porra_ranking_anual': [{'usuario': uid, 'alias': 'Jon', 'puntos': 99, 'meses': 2, 'ganados': 1, 'mejor': 1}],
            'porra_pronosticos': [],
            'porra_puntuados': [{'usuario': uid, 'partido': 'p0', 'ganador': 1, 'tantos_perdedor': 18, 'inicio': inicio,
                                 'eq1': ['LASO'], 'eq2': ['JAKA'], 'estado': 'jugado', 'puntos1': 22, 'puntos2': 18, 'puntos': 6}],
            'porra_clasificacion': [{'usuario': uid, 'alias': 'Jon', 'puntos': 6, 'jugados': 1, 'aciertos': 1, 'exactos': 1},
                                    {'usuario': 'otro', 'alias': 'Miren', 'puntos': 3, 'jugados': 1, 'aciertos': 1, 'exactos': 0}],
        }

        def supabase(route):
            req = route.request
            tabla = req.url.split('?')[0].rstrip('/').split('/')[-1]
            if req.method == 'POST' and tabla in ('porra_crear_liga', 'porra_unirse'):
                self.porra_envios.append((tabla, _json.loads(req.post_data)))
            elif req.method == 'POST' and tabla == 'porra_podios':
                self.porra_envios.append((tabla, _json.loads(req.post_data)))
                return route.fulfill(status=201, body='')
            elif req.method == 'POST' and tabla == 'porra_pronosticos':
                self.porra_envios.append(_json.loads(req.post_data))
                return route.fulfill(status=201, body='')
            if req.method == 'POST' and tabla in ('porra_clasificacion', 'porra_ranking_anual'):
                self.porra_rpc.append((tabla, _json.loads(req.post_data)))
            if req.method == 'PATCH':
                self.porra_envios.append((tabla, req.url.split('?')[1], _json.loads(req.post_data)))
                return route.fulfill(status=204, body='')
            return route.fulfill(status=200, content_type='application/json', body=_json.dumps(respuestas.get(tabla, [])))

        pg = ctx.new_page()
        pg.set_default_timeout(15000)
        self.errores = []
        pg.on('pageerror', lambda e: self.errores.append(str(e)))
        pg.route(EXTERNO, lambda r: r.abort())
        pg.route(re.compile(r'^https://nckeadvyeymewibrqpuj\.supabase\.co/'), supabase)
        pg.goto(self.url + '#/porra', wait_until='networkidle')
        return pg

    def test_porra_sin_sesion(self):
        pg = self.pagina_porra(False)
        self.assertEqual(self.seccion(pg), 'sec-porra')
        pg.wait_for_selector('.pr-google')
        pg.wait_for_selector('#prClasifPublica .pr-clasif')
        self.assertIn('Miren', pg.locator('#prClasifPublica').inner_text())
        self.assertTrue(pg.locator('.pr-normas').is_visible())

    def test_porra_pronosticar(self):
        pg = self.pagina_porra(True, ancho=390)
        pg.wait_for_selector('.pr-partido')
        self.assertFalse(pg.locator('#kpiRow').is_visible())
        self.assertEqual(pg.locator('.pr-admin').count(), 0)
        self.assertIn('Jon', pg.locator('.pr-user').inner_text())
        self.assertEqual(pg.locator('.pr-marca select').count(), 0)     # sin ganador, sin tantos
        pg.locator('.pr-eq').nth(1).click()
        pg.wait_for_selector('.pr-eq.on')
        self.assertEqual(self.porra_envios[-1], [{'partido': 'p1', 'liga': None, 'ganador': 2, 'tantos_perdedor': None}])
        # 22 debajo del ganador y el selector de tantos debajo del otro
        self.assertEqual(pg.locator('.pr-marca').nth(1).inner_text(), '22')
        self.assertEqual(pg.locator('.pr-marca').nth(0).locator('select').count(), 1)
        pg.select_option('.pr-marca select', '20')
        pg.wait_for_function('document.querySelector(".pr-ok").textContent.length > 0')
        self.assertEqual(self.porra_envios[-1], [{'partido': 'p1', 'liga': None, 'ganador': 2, 'tantos_perdedor': 20}])
        pg.click('.pr-subtabs .pill >> nth=1')
        pg.wait_for_selector('.pr-pts.p6')
        pg.click('.pr-subtabs .pill >> nth=2')
        pg.wait_for_selector('.pr-clasif .pr-yo')
        # Por defecto, la porra del mes en curso (con los puntos para el ranking anual)
        mes = pg.evaluate('porraMesActual()')
        self.assertEqual(self.porra_rpc[-1], ('porra_clasificacion', {'liga': None, 'competiciones': None, 'mes': mes}))
        self.assertEqual(pg.locator('.pr-yo .pr-anual').inner_text(), '+50')
        # Porra de un torneo: serie A, B o entero
        valores = pg.eval_on_selector_all('.pr-sel-porra option', 'os => os.map(o => o.value)')
        self.assertIn('comp:Campeonato Manomanista Serie A 2026|Campeonato Manomanista Serie B 2026', valores)
        pg.select_option('.pr-sel-porra', 'comp:Campeonato Manomanista Serie A 2026|Campeonato Manomanista Serie B 2026')
        pg.wait_for_function('document.querySelector(".pr-clasif")')
        self.assertEqual(self.porra_rpc[-1][1]['competiciones'],
                         ['Campeonato Manomanista Serie A 2026', 'Campeonato Manomanista Serie B 2026'])
        # Ranking anual
        pg.select_option('.pr-sel-porra', 'anual:' + mes[:4])
        pg.wait_for_function('document.querySelector(".pr-clasif td") && document.querySelector(".pr-clasif").innerText.includes("99")')
        self.assertEqual(self.porra_rpc[-1], ('porra_ranking_anual', {'anio': int(mes[:4])}))
        self.assertIn('Jon', pg.locator('.pr-yo').inner_text())
        sin_desborde = pg.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        self.assertTrue(sin_desborde)

    def test_porra_ligas(self):
        liga = {'id': 'L1', 'nombre': 'Cuadrilla', 'codigo': 'ABC123', 'creador': '00000000-0000-0000-0000-00000000000a',
                'alcance': ['Campeonato Manomanista Serie A 2026']}
        pg = self.pagina_porra(True, ligas=[liga])
        pg.wait_for_selector('.pr-partido')
        # General con «mismo pronóstico»: una fila que cuenta para la general y la liga
        self.assertEqual(pg.locator('.pr-fila').count(), 1)
        self.assertEqual(pg.locator('.pr-fila .pr-ambitos span').all_inner_texts(), ['General', 'Cuadrilla'])
        pg.locator('.pr-eq').first.click()
        pg.wait_for_selector('.pr-eq.on')
        self.assertEqual([x['liga'] for x in self.porra_envios[-1]], [None, 'L1'])
        # Mis ligas → abrir la liga → pronosticar solo para ella
        pg.click('#porraContent .pr-vistas .rk-tab >> nth=1')
        pg.click('.pr-liga-item')
        pg.wait_for_selector('.pr-partido')
        pg.uncheck('.pr-mismo input')
        pg.wait_for_selector('.pr-volver')
        pg.wait_for_selector('.pr-partido')
        self.assertEqual(pg.locator('.pr-fila').count(), 1)
        pg.locator('.pr-eq').nth(1).click()
        pg.wait_for_function('document.querySelectorAll(".pr-eq.on").length === 1 && document.querySelectorAll(".pr-eq")[1].classList.contains("on")')
        self.assertEqual(self.porra_envios[-1], [{'partido': 'p1', 'liga': 'L1', 'ganador': 2, 'tantos_perdedor': None}])
        # Clasificación de la liga e invitación
        pg.click('.pr-subtabs .pill >> nth=2')
        pg.wait_for_selector('.pr-clasif')
        self.assertEqual(self.porra_rpc[-1][1]['liga'], 'L1')
        pg.click('.pr-subtabs .pill >> nth=3')
        pg.wait_for_selector('.pr-codigo')
        self.assertIn('ABC123', pg.locator('.pr-codigo').inner_text())
        self.assertIn('liga%3DABC123', pg.locator('.pr-codigo a').get_attribute('href').replace('=', '%3D'))
        # Volver a la lista y crear otra liga (un campeonato entero, A y B).
        # Uno inventado: los de verdad pueden tener ya la final y no salen.
        pg.click('.pr-volver')
        pg.evaluate("PARTIDOS.push({competicion: 'Campeonato de Prueba Serie A ' + new Date().getFullYear(), categoria: 'campeonato', fase: null})")
        pg.click('#porraContent .pr-vistas .rk-tab >> nth=1')
        pg.click('.pr-anadir summary'); pg.wait_for_selector('#prLigaComp')
        pg.fill('#prLigaNombre', 'Los del 4 y medio')
        valor = pg.evaluate("[...document.querySelectorAll('#prLigaComp option')].find(o => o.textContent.includes('Prueba')).value")
        pg.select_option('#prLigaComp', valor)
        pg.check('input[name="prSerie"][value="AB"]')
        pg.click('.pr-crear button[type="submit"]')
        pg.wait_for_timeout(500)
        anio = pg.evaluate('new Date().getFullYear()')
        self.assertIn(('porra_crear_liga', {'nombre': 'Los del 4 y medio', 'alcance': [
            f'Campeonato de Prueba Serie A {anio}', f'Campeonato de Prueba Serie B {anio}']}), self.porra_envios)
        # Liga de un mes
        pg.click('#porraContent .pr-vistas .rk-tab >> nth=1')
        pg.click('.pr-anadir summary'); pg.wait_for_selector('#prLigaNombre')
        pg.fill('#prLigaNombre', 'Noviembre cuadrilla')
        pg.check('input[name="prLigaTipo"][value="mes"]')
        mes = pg.eval_on_selector_all('#prLigaMes option', 'os => os.map(o => o.value)')[1]
        pg.select_option('#prLigaMes', mes)
        pg.click('.pr-crear button[type="submit"]')
        pg.wait_for_timeout(500)
        self.assertIn(('porra_crear_liga', {'nombre': 'Noviembre cuadrilla', 'alcance': ['mes:' + mes]}), self.porra_envios)

    def test_porra_en_euskera(self):
        pg = self.pagina_porra(True, ancho=390)
        pg.wait_for_selector('.pr-partido')
        pg.click('#langEu')
        pg.wait_for_function('document.querySelector(".pr-vistas") && document.querySelector(".pr-vistas").textContent.includes("orokorra")')
        pg.wait_for_selector('.pr-partido')
        texto = pg.locator('#porraContent').text_content()
        for es in ('Pronosticar', 'Clasificación', 'Mis ligas', 'Resultado', 'Todas las', 'Campeonato', 'entero'):
            self.assertNotIn(es, texto)
        self.assertIn('Finala', pg.locator('.pr-comp').first.inner_text())
        mes = pg.evaluate('porraMesActual()')
        opcion = pg.locator(f'.pr-sel-porra option[value="mes:{mes}"]').inner_text()
        self.assertRegex(opcion, r'^20\d\dko [a-z]+ · martxan$')

    def test_porra_podio_y_cerrados(self):
        liga = {'id': 'L1', 'nombre': 'Cuadrilla', 'codigo': 'ABC123', 'creador': '00000000-0000-0000-0000-00000000000a',
                'alcance': ['Campeonato Manomanista Serie A 2026']}
        pg = self.pagina_porra(True, ligas=[liga])
        pg.wait_for_selector('.pr-partido')
        self.assertIn('Cierra', pg.locator('.pr-velada').first.inner_text())
        # Porra del torneo individual: tarjeta del podio
        pg.select_option('.pr-sel-porra', 'comp:Campeonato Manomanista Serie A 2026')
        pg.wait_for_selector('.pr-podio')
        pg.select_option('.pr-podio select[data-rol="campeon"]', 'LASO')
        pg.select_option('.pr-podio select[data-rol="subcampeon"]', 'LASO')
        pg.click('.pr-podio .btn')
        self.assertIn('No repitas', pg.locator('.pr-podio .pr-ok').inner_text())
        pg.select_option('.pr-podio select[data-rol="subcampeon"]', 'JAKA')
        pg.click('.pr-podio .btn')
        pg.wait_for_function('document.querySelector(".pr-podio .pr-ok").textContent.includes("✓")')
        tabla, filas = self.porra_envios[-1]
        self.assertEqual(tabla, 'porra_podios')
        self.assertEqual([(f['liga'], f['campeon'], f['subcampeon']) for f in filas], [(None, 'LASO', 'JAKA'), ('L1', 'LASO', 'JAKA')])
        # Liga → Cerrados: el partido ya cerrado y lo que puso cada uno
        pg.click('#porraContent .pr-vistas .rk-tab >> nth=1')
        pg.click('.pr-liga-item')
        pg.wait_for_selector('.pr-subtabs')
        pg.click('.pr-subtabs .pill >> nth=1')
        pg.wait_for_selector('.pr-cerrado-item')
        self.assertEqual(pg.locator('.pr-cerrado-item').count(), 1)          # el festival no es de la liga
        pg.click('.pr-cerrado-item summary')
        pg.wait_for_selector('.pr-cerrado-lista td')
        self.assertIn('Jon', pg.locator('.pr-cerrado-lista').inner_text())
        self.assertIn('+6', pg.locator('.pr-cerrado-lista').inner_text())

    def test_porra_administrador(self):
        pg = self.pagina_porra(True, admin=True)
        pg.wait_for_selector('.pr-admin')
        self.assertEqual(pg.locator('.pr-partido').count(), 2)
        festival = pg.locator('.pr-partido.pr-cerrado')
        self.assertTrue(festival.locator('.pr-eq').first.is_disabled())
        festival.locator('.pr-switch input').check()
        pg.wait_for_function('document.querySelectorAll(".pr-partido").length === 2')
        self.assertIn(('porra_partidos', 'id=eq.p2', {'activo': True}), self.porra_envios)
        pg.select_option('.pr-admin select', 'todos')
        pg.wait_for_timeout(300)
        self.assertIn(('porra_config', 'id=eq.1', {'modo': 'todos'}), self.porra_envios)


if __name__ == '__main__':
    unittest.main()
