# -*- coding: utf-8 -*-
"""Instagram (tools/instagram.py) sin navegador ni red: textos, páginas y
limpieza de imágenes viejas."""

import os
import sys
import tempfile
import unittest
from datetime import date
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
import instagram as IG  # noqa: E402


def partido(e1, e2, p1, p2, cat='campeonato'):
    return {'comp': 'Campeonato Parejas Serie A 2027' if cat != 'festival' else 'Festival', 'cat': cat,
            'fase': 'Liguilla · 3ª jornada' if cat != 'festival' else '', 'fronton': 'Labrit',
            'e1': e1, 'e2': e2, 'p1': p1, 'p2': p2, 'gana1': p1 > p2}


class Textos(unittest.TestCase):
    def test_resultados_con_el_ganador_primero(self):
        t = IG.texto_resultados([partido(['ARTOLA', 'ALBISU'], ['LASO', 'LANDA'], 20, 22)], date(2026, 12, 13))
        self.assertTrue(t.startswith('🏆 Resultados del domingo 13 de diciembre'))
        self.assertIn('LASO / LANDA 22-20 ARTOLA / ALBISU (Campeonato Parejas Serie A 2027, Liguilla · 3ª jornada)', t)
        self.assertIn('#pelotavasca', t)

    def test_texto_dentro_del_limite_de_instagram(self):
        lineas = [f'línea {i} ' + 'x' * 60 for i in range(100)]
        t = IG.recortar(lineas, ['', 'cola'])
        self.assertLessEqual(len(t), IG.LIMITE_TEXTO)
        self.assertTrue(t.endswith('…\n\ncola'))
        self.assertEqual(IG.recortar(['a', 'b'], ['c']), 'a\nb\nc')

    def test_nombres_cortos(self):
        self.assertEqual(IG.corto('Campeonato Parejas Serie A 2027'), 'Parejas Serie A 2027')
        self.assertEqual(IG.corto('Torneo San Fermín 2026'), 'Torneo San Fermín 2026')
        self.assertEqual(IG.fase_corta('Liguilla · 3ª jornada'), '3ª jornada')


class Paginas(unittest.TestCase):
    def test_cuatro_partidos_por_imagen(self):
        ps = [partido(['A', 'B'], ['C', 'D'], 22, i) for i in range(6)]
        paginas = IG.html_resultados(ps, date(2026, 12, 13))
        self.assertEqual(len(paginas), 2)
        self.assertIn('1/2', paginas[0])
        self.assertEqual(paginas[1].count('class="card"'), 2)

    def test_escapa_el_html(self):
        p = IG.html_resultados([partido(['<b>X</b>', 'Y'], ['Z', 'W'], 22, 1)], date(2026, 12, 13))[0]
        self.assertIn('&lt;b&gt;X&lt;/b&gt;', p)

    def test_clasificacion_con_simulacion(self):
        c = {'id': 'COMP1', 'nombre': 'Campeonato Parejas Serie A 2027', 'cat': 'campeonato', 'jornada': 3, 'pj': 12,
             'liga': True, 'tabla': [{'n': ['A', 'B'], 'pj': 3, 'g': 3, 'p': 0, 'dif': 18}],
             'sim': {'quedan': 44, 'filas': [{'n': ['A', 'B'], 'pasa': 0.9, 'g': 3}]}}
        paginas = IG.html_clasificacion(c)
        self.assertEqual(len(paginas), 2)
        self.assertIn('PAREJAS SERIE A 2027'.lower(), paginas[0].lower())
        self.assertIn('90%', paginas[1])
        self.assertIn('Favorita para semifinales: A / B (90%)', IG.texto_clasificacion(c))


class Limpieza(unittest.TestCase):
    def test_borra_solo_las_imagenes_viejas(self):
        with tempfile.TemporaryDirectory() as d, mock.patch.object(IG, 'IG_DIR', d):
            for f in ('20261101-0937-resultados-1.jpg', '20261210-0937-cartelera-1.jpg', 'otra.jpg'):
                open(os.path.join(d, f), 'w').close()
            IG.limpiar_imagenes(date(2026, 12, 15))
            self.assertEqual(sorted(os.listdir(d)), ['20261210-0937-cartelera-1.jpg', 'otra.jpg'])


class Publicar(unittest.TestCase):
    def test_sin_secretos_no_publica(self):
        with tempfile.TemporaryDirectory() as d, mock.patch.object(IG, 'PENDIENTES', os.path.join(d, 'p.json')), \
                mock.patch.dict(os.environ, {'IG_ACCESS_TOKEN': '', 'IG_USER_ID': ''}), \
                mock.patch.object(IG, 'publicar_post') as pub:
            with open(IG.PENDIENTES, 'w') as fh:
                fh.write('[{"clave": "x", "imagenes": ["ig/a.jpg"], "texto": "t"}]')
            self.assertEqual(IG.publicar(), 0)
            pub.assert_not_called()

    def test_carrusel(self):
        llamadas = []

        def api(metodo, ruta, token, **p):
            llamadas.append((metodo, ruta, p))
            return {'id': f'id{len(llamadas)}', 'status_code': 'FINISHED'}

        with mock.patch.object(IG, 'api', side_effect=api):
            mid = IG.publicar_post(['https://w/a.jpg', 'https://w/b.jpg'], 'texto', 'TOKEN', '123')
        posts = [(r, p) for m, r, p in llamadas if m == 'POST']
        self.assertEqual([p.get('is_carousel_item') for r, p in posts[:2]], ['true', 'true'])
        self.assertEqual(posts[2][1]['media_type'], 'CAROUSEL')
        self.assertEqual(posts[3][0], '123/media_publish')
        self.assertTrue(mid)


class Cuenta(unittest.TestCase):
    def test_dice_la_cuenta_sin_publicar(self):
        with mock.patch.dict(os.environ, {'IG_ACCESS_TOKEN': 't', 'IG_USER_ID': '1784'}), \
                mock.patch.object(IG, 'api', return_value={'username': 'eskupilotastats', 'name': 'E'}) as api:
            self.assertEqual(IG.cuenta(), 0)
        self.assertEqual(api.call_args[0][:2], ('GET', '1784'))


class Presentacion(unittest.TestCase):
    def test_logo_y_texto_en_los_dos_idiomas(self):
        t = IG.texto_presentacion()
        self.assertIn('¡Hola!', t)
        self.assertIn('Kaixo!', t)
        self.assertLessEqual(len(t), IG.LIMITE_TEXTO)
        self.assertTrue(os.path.exists(os.path.join(IG.RAIZ, IG.LOGO)))
