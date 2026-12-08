# -*- coding: utf-8 -*-
import shapely
import geopandas as gdp
from shapely import force_2d
from shapely.geometry import MultiPolygon
from shapely.validation import make_valid
from iplanrio.pipelines_utils.logging import log

def corrigir_geometria(geom):
    if geom is None or geom.is_empty:
        return None

    try:
        # 1. Correção topológica básica inicial
        geom = force_2d(geom)
        geom = geom.simplify(tolerance=0.000001, preserve_topology=True)
        geom = make_valid(geom)

        # 2. Garante orientação correta (Mão Direita para o BigQuery)
        if geom.geom_type == 'MultiPolygon':
            poligonos = []
            for p in geom.geoms:
                if not p.is_empty:
                    poligonos.append(shapely.geometry.polygon.orient(p.buffer(0), sign=1.0))
            geom_final = MultiPolygon(poligonos)
        else:
            geom_final = shapely.geometry.polygon.orient(geom.buffer(0), sign=1.0)

        # Teste rápido de geração de WKT: se o próprio Shapely falhar aqui, o except captura
        _ = geom_final.wkt

        return geom_final

    except Exception as e:
        # Qualquer falha ou erro matemático retorna None imediatamente
        log(f"Falha na geração de geometria: {e}", level="warning")
        return None

def format_isp_data(type: str, name_field: str, data: list[dict]):
    print("Limpando e formatando dados...")
    gdf = gdp.GeoDataFrame.from_features(data["features"])
    gdf["geometry"] = gdf["geometry"].apply(force_2d)
    gdf["geometry"] = gdf["geometry"].apply(make_valid)
    gdf["geometry"] = gdf["geometry"].simplify(tolerance=0.000001, preserve_topology=True)
    gdf["geometry"] = gdf["geometry"].apply(make_valid)
    # Elimina anéis degenerados em uma grade de aproximadamente 0,1 mm.
    gdf["geometry"] = gdf["geometry"].apply(lambda geom: shapely.set_precision(geom, grid_size=1e-9))
    gdf["geometry"] = gdf["geometry"].apply(shapely.orient_polygons)
    gdf["geometria"] = gdf.geometry.to_wkt(rounding_precision=-1)

    for identifier, wkt in zip(gdf[type.lower()], gdf["geometria"]):
        geometry = shapely.from_wkt(wkt) if wkt else None
        if geometry is None or geometry.is_empty or not geometry.is_valid:
            reason = shapely.is_valid_reason(geometry) if geometry is not None else "missing geometry"
            raise ValueError(f"Geometria inválida para {type} {identifier}: {reason}")

    gdf = gdf[[type.lower(), name_field, "geometria"]]

    return gdf.to_dict(orient="records")
