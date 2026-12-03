"""
=============================================================================
 INSTITUTO FEDERAL DE SANTA CATARINA - IFSC
 PROJETO INTEGRADOR II (Versão 2.0 - Arquitetura Horária MLOps Nacional)
 ALUNO: Anderson Martins Lorenzoni

 Script 0/3: 0_config_polos_ibge_v2.py
 Descrição: Descoberta Automática de Polos Geo-Industriais via APIs
            Oficiais do IBGE (SIDRA e Malhas Geográficas), com Geocoding
            via Open-Meteo e sincronização segura com AWS S3 via
            'pipeline_core_v2.py'.
            - Mapeamento oficial corrigido das 27 UFs e 5 Regiões para os
              subsistemas ONS (incluindo NORTE -> NORTE).
            - População municipal via SIDRA Tabela 6579 / variável 9324
              (População residente estimada), com fallback automático para
              Tabela 4714 / variável 93 (Censo 2022).
            - Participação industrial via SIDRA Tabela 5938 / variável 518
              (% VAB Indústria no VAB Total), com fallback automático para
              razão explícita das variáveis 517 (VAB Indústria) / 498 (VAB Total).
            - Fórmula unificada de score geo-industrial para 'peso_uf' e
              'peso_geo', com renormalização após validação de coordenadas.
            - Persistência local atômica (CSV/JSON) e relógio operacional BRT.
=============================================================================
"""

import os
import json
import time
import unicodedata
import requests
import pandas as pd
import numpy as np

import pipeline_core_v2 as core

print("=" * 88)
print("0/3 - DESCOBERTA AUTOMÁTICA DE POLOS (API SIDRA/IBGE + GEOCODING OPEN-METEO) V2.0")
print("=" * 88)

# ============================================================================
# 1. PARAMETRIZAÇÃO VIA PIPELINE_CORE_V2
# ============================================================================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_CTX = core.inicializar_ambiente(BASE_DIR, nome_log_config=True)

PASTA_DADOS = ENV_CTX['pasta_dados']
REGIOES_PROCESSAR = ENV_CTX['regioes_processar']
TODAS_REGIOES_BRASIL = core.TODAS_REGIOES_BRASIL
HEADERS = core.HEADERS_HTTP

ATUALIZAR_IBGE = ENV_CTX['obter_config']('ATUALIZAR_IBGE', 'false').lower() == 'true'
PAUSA_API_SEG = 0.6
MAX_POLOS_POR_UF = 8
PART_IND_DEFAULT_PCT = 15.0
TAMANHO_LOTE_OPEN_METEO = 12

ARQ_CACHE_COORDS_IBGE = os.path.join(PASTA_DADOS, 'V2_CACHE_COORDENADAS_IBGE.csv')
ARQ_JSON_POLOS_HTML   = os.path.join(PASTA_DADOS, 'V2_METADADOS_POLOS_HTML.json')

# Mapeamento oficial de Unidades da Federação (27 UFs) por Região e Subsistema ONS
ESTADOS_POR_REGIAO = {
    'SUL': {
        'subsistema_ons': 'SUL',
        'estados': {
            'PARANA':            {'sigla': 'PR', 'cod_uf': '41', 'capital': 'Curitiba'},
            'SANTA CATARINA':    {'sigla': 'SC', 'cod_uf': '42', 'capital': 'Florianópolis'},
            'RIO GRANDE DO SUL': {'sigla': 'RS', 'cod_uf': '43', 'capital': 'Porto Alegre'}
        }
    },
    'SUDESTE': {
        'subsistema_ons': 'SUDESTE',
        'estados': {
            'SAO PAULO':      {'sigla': 'SP', 'cod_uf': '35', 'capital': 'São Paulo'},
            'MINAS GERAIS':   {'sigla': 'MG', 'cod_uf': '31', 'capital': 'Belo Horizonte'},
            'RIO DE JANEIRO': {'sigla': 'RJ', 'cod_uf': '33', 'capital': 'Rio de Janeiro'},
            'ESPIRITO SANTO': {'sigla': 'ES', 'cod_uf': '32', 'capital': 'Vitória'}
        }
    },
    'CENTRO_OESTE': {
        'subsistema_ons': 'SUDESTE',
        'estados': {
            'GOIAS':              {'sigla': 'GO', 'cod_uf': '52', 'capital': 'Goiânia'},
            'DISTRITO FEDERAL':   {'sigla': 'DF', 'cod_uf': '53', 'capital': 'Brasília'},
            'MATO GROSSO':        {'sigla': 'MT', 'cod_uf': '51', 'capital': 'Cuiabá'},
            'MATO GROSSO DO SUL': {'sigla': 'MS', 'cod_uf': '50', 'capital': 'Campo Grande'}
        }
    },
    'NORDESTE': {
        'subsistema_ons': 'NORDESTE',
        'estados': {
            'BAHIA':               {'sigla': 'BA', 'cod_uf': '29', 'capital': 'Salvador'},
            'PERNAMBUCO':          {'sigla': 'PE', 'cod_uf': '26', 'capital': 'Recife'},
            'CEARA':               {'sigla': 'CE', 'cod_uf': '23', 'capital': 'Fortaleza'},
            'MARANHAO':            {'sigla': 'MA', 'cod_uf': '21', 'capital': 'São Luís'},
            'PARAIBA':             {'sigla': 'PB', 'cod_uf': '25', 'capital': 'João Pessoa'},
            'RIO GRANDE DO NORTE': {'sigla': 'RN', 'cod_uf': '24', 'capital': 'Natal'},
            'ALAGOAS':             {'sigla': 'AL', 'cod_uf': '27', 'capital': 'Maceió'},
            'SERGIPE':             {'sigla': 'SE', 'cod_uf': '28', 'capital': 'Aracaju'},
            'PIAUI':               {'sigla': 'PI', 'cod_uf': '22', 'capital': 'Teresina'}
        }
    },
    'NORTE': {
        'subsistema_ons': 'NORTE',
        'estados': {
            'PARA':      {'sigla': 'PA', 'cod_uf': '15', 'capital': 'Belém'},
            'AMAZONAS':  {'sigla': 'AM', 'cod_uf': '13', 'capital': 'Manaus'},
            'TOCANTINS': {'sigla': 'TO', 'cod_uf': '17', 'capital': 'Palmas'},
            'RONDONIA':  {'sigla': 'RO', 'cod_uf': '11', 'capital': 'Porto Velho'},
            'ACRE':      {'sigla': 'AC', 'cod_uf': '12', 'capital': 'Rio Branco'},
            'AMAPA':     {'sigla': 'AP', 'cod_uf': '16', 'capital': 'Macapá'},
            'RORAIMA':   {'sigla': 'RR', 'cod_uf': '14', 'capital': 'Boa Vista'}
        }
    }
}


def s3_download_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_download_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


def s3_upload_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_upload_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


def normalizar_chave_municipio(nome):
    s = unicodedata.normalize('NFKD', str(nome)).encode('ascii', 'ignore').decode('ascii')
    return ' '.join(s.upper().split())


def calcular_score_polo(pop_ibge, ind_part_ibge):
    """
    Score unificado de demanda populacional e intensidade industrial usado
    consistentemente para eleição de polos, peso estadual ('peso_uf') e
    peso regional ('peso_geo').
    """
    return float(pop_ibge) * (0.55 + 0.45 * (float(ind_part_ibge) / 20.0))


def consultar_json_seguro(url, params=None, tentativas=4, timeout=35):
    for t in range(1, tentativas + 1):
        try:
            time.sleep(PAUSA_API_SEG)
            r = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            if r.status_code == 400:
                detalhe = r.text.strip().replace('\n', ' ')[:220]
                print(f"      [ERRO API HTTP 400] Parâmetros rejeitados em {url} | Detalhe: {detalhe}")
                return None
            time.sleep(1.5 * t)
        except Exception as e:
            if t == tentativas:
                print(f"      [AVISO API] Falha definitiva em {url}: {e}")
            time.sleep(1.5 * t)
    return None


def parsear_populacao_sidra(dados):
    """Extrai mapa {cod_ibge: {municipio, pop_ibge, ...}} do retorno JSON do SIDRA."""
    mapa_pop = {}
    if not (isinstance(dados, list) and len(dados) > 1):
        return mapa_pop

    for row in dados[1:]:
        cod_mun = str(row.get('D1C', '')).strip()
        nome_raw = str(row.get('D1N', '')).strip()
        nome_mun = nome_raw.split(' - ')[0].split(' (')[0].strip()
        try:
            pop_val = float(str(row.get('V', '0')).replace(',', '.').strip())
        except ValueError:
            pop_val = 0.0
        if cod_mun and pop_val > 0:
            mapa_pop[cod_mun] = {
                'cod_ibge': cod_mun,
                'municipio': nome_mun,
                'chave_norm': normalizar_chave_municipio(nome_mun),
                'pop_ibge': pop_val
            }
    return mapa_pop


def obter_populacao_municipios_uf(cod_uf):
    """
    Consulta a API SIDRA/IBGE para todos os municípios de uma UF:
      1. Tabela 6579 / variável 9324 (População residente estimada - mais recente)
      2. Fallback: Tabela 4714 / variável 93 (População residente - Censo 2022)
    """
    urls = [
        f"https://apisidra.ibge.gov.br/values/t/6579/n6/in%20n3%20{cod_uf}/v/9324/p/last",
        f"https://apisidra.ibge.gov.br/values/t/4714/n6/in%20n3%20{cod_uf}/v/93/p/last",
    ]
    for url in urls:
        dados = consultar_json_seguro(url)
        mapa_pop = parsear_populacao_sidra(dados)
        if mapa_pop:
            return mapa_pop
    return {}


def parsear_participacao_industrial_sidra_5938(dados):
    """
    Extrai a participação do VAB da Indústria no VAB Total (%) a partir do JSON
    da Tabela 5938 do SIDRA/IBGE usando explicitamente os códigos de variável:
      - 518: Participação do VAB da indústria no VAB total (%) [direto]
      - 498 / 517: VAB Total e VAB da Indústria (Mil Reais) [cálculo explícito]
    """
    mapa_ind = {}
    if not (isinstance(dados, list) and len(dados) > 1):
        return mapa_ind

    vab_total_mun = {}
    vab_ind_mun = {}
    for row in dados[1:]:
        cod_mun = str(row.get('D1C', '')).strip()
        cod_var = str(row.get('D2C', '')).strip()
        val_raw = str(row.get('V', '')).strip()
        try:
            val_f = float(val_raw.replace(',', '.'))
        except ValueError:
            continue
        if not cod_mun or val_f <= 0:
            continue

        if cod_var == '518':
            mapa_ind[cod_mun] = round(float(np.clip(val_f, 5.0, 55.0)), 2)
        elif cod_var == '517':
            vab_ind_mun[cod_mun] = val_f
        elif cod_var == '498':
            vab_total_mun[cod_mun] = val_f

    for cod_mun, v_tot in vab_total_mun.items():
        if cod_mun in mapa_ind:
            continue
        v_ind = vab_ind_mun.get(cod_mun, 0.0)
        if v_tot > 0 and v_ind > 0:
            pct = float(np.clip((v_ind / v_tot) * 100.0, 5.0, 55.0))
            mapa_ind[cod_mun] = round(pct, 2)
    return mapa_ind


def obter_participacao_industrial_municipios_uf(cod_uf):
    """
    Consulta a API SIDRA/IBGE (Tabela 5938) para obter a participação industrial
    no VAB municipal:
      1. Variável 518 (% direta do VAB da Indústria no VAB Total)
      2. Fallback: Variáveis 498 (VAB Total) e 517 (VAB Indústria)
    """
    urls = [
        f"https://apisidra.ibge.gov.br/values/t/5938/n6/in%20n3%20{cod_uf}/v/518/p/last",
        f"https://apisidra.ibge.gov.br/values/t/5938/n6/in%20n3%20{cod_uf}/v/498,517/p/last",
    ]
    for url in urls:
        dados = consultar_json_seguro(url, timeout=45)
        mapa_ind = parsear_participacao_industrial_sidra_5938(dados)
        if mapa_ind:
            return mapa_ind
    return {}


def carregar_cache_coordenadas():
    if not os.path.exists(ARQ_CACHE_COORDS_IBGE):
        s3_download_v2(ARQ_CACHE_COORDS_IBGE, os.path.basename(ARQ_CACHE_COORDS_IBGE), obrigatorio=False)
    if os.path.exists(ARQ_CACHE_COORDS_IBGE):
        try:
            df_c = pd.read_csv(ARQ_CACHE_COORDS_IBGE, dtype={'cod_ibge': str})
            return df_c.drop_duplicates('cod_ibge', keep='last').reset_index(drop=True)
        except Exception as e:
            print(f"   [AVISO CACHE COORDS] Falha ao ler '{os.path.basename(ARQ_CACHE_COORDS_IBGE)}': {e}")
    return pd.DataFrame(columns=['cod_ibge', 'municipio', 'sigla_uf', 'lat', 'lon', 'fonte_coord'])


def buscar_coordenada_municipio(cod_ibge, nome_mun, sigla_uf, cache_df):
    hit = cache_df[cache_df['cod_ibge'].astype(str) == str(cod_ibge)]
    if not hit.empty:
        r0 = hit.iloc[0]
        if pd.notna(r0['lat']) and pd.notna(r0['lon']):
            return float(r0['lat']), float(r0['lon']), str(r0.get('fonte_coord', 'CACHE'))

    # 1. API de Malhas Geográficas do IBGE (centroide)
    url_malha = f"https://servicodados.ibge.gov.br/api/v3/malhas/municipios/{cod_ibge}/metadados"
    dados_m = consultar_json_seguro(url_malha, timeout=20)
    if isinstance(dados_m, list) and dados_m:
        centro = dados_m[0].get('centroide', {})
        lat_m = centro.get('latitude')
        lon_m = centro.get('longitude')
        if lat_m is not None and lon_m is not None:
            return float(lat_m), float(lon_m), 'IBGE_MALHAS'

    # 2. Fallback: Geocoding Open-Meteo
    url_geo = "https://geocoding-api.open-meteo.com/v1/search"
    dados_g = consultar_json_seguro(
        url_geo,
        params={'name': nome_mun, 'count': 5, 'language': 'pt', 'format': 'json'},
        timeout=20
    )
    if isinstance(dados_g, dict) and isinstance(dados_g.get('results'), list):
        for res in dados_g['results']:
            admin1 = normalizar_chave_municipio(res.get('admin1', ''))
            if str(res.get('country_code', '')).upper() == 'BR' and (
                sigla_uf in admin1 or normalizar_chave_municipio(nome_mun) == normalizar_chave_municipio(res.get('name', ''))
            ):
                if 'latitude' in res and 'longitude' in res:
                    return float(res['latitude']), float(res['longitude']), 'OPEN_METEO_GEO'

    return None, None, 'INDISPONIVEL'


def construir_malha_regiao(regiao_nome, cache_coords_df):
    info_reg = ESTADOS_POR_REGIAO[regiao_nome]
    sub_ons = info_reg['subsistema_ons']
    estados_dict = info_reg['estados']

    linhas_polos = []
    meta_estados = {}
    polos_default_ind = 0
    total_municipios_avaliados = 0

    for nome_uf, info_uf in estados_dict.items():
        sig_uf = info_uf['sigla']
        cod_uf = info_uf['cod_uf']
        cap_nome = normalizar_chave_municipio(info_uf['capital'])

        print(f"   -> Varrendo municípios de {nome_uf} ({sig_uf})...")
        mapa_pop = obter_populacao_municipios_uf(cod_uf)
        mapa_ind = obter_participacao_industrial_municipios_uf(cod_uf)

        candidatos = []
        for cod_mun, m_pop in mapa_pop.items():
            total_municipios_avaliados += 1
            pop_v = float(m_pop['pop_ibge'])
            if cod_mun in mapa_ind:
                ind_v = float(mapa_ind[cod_mun])
                usou_default = False
            else:
                ind_v = PART_IND_DEFAULT_PCT
                usou_default = True

            score_mun = calcular_score_polo(pop_v, ind_v)
            eh_capital = (m_pop['chave_norm'] == cap_nome)
            candidatos.append({
                'cod_ibge': cod_mun,
                'municipio': m_pop['municipio'],
                'pop_ibge': pop_v,
                'ind_part_ibge': ind_v,
                'usou_default_ind': usou_default,
                'score_mun': score_mun,
                'capital': eh_capital
            })

        candidatos.sort(key=lambda x: (x['capital'], x['score_mun']), reverse=True)
        eleitos = candidatos[:MAX_POLOS_POR_UF]
        for c_el in eleitos:
            if c_el['usou_default_ind']:
                polos_default_ind += 1

        cidades_meta = []
        for rank_idx, c_el in enumerate(eleitos, start=1):
            lat_v, lon_v, fonte_c = buscar_coordenada_municipio(
                c_el['cod_ibge'], c_el['municipio'], sig_uf, cache_coords_df
            )
            if lat_v is not None and lon_v is not None:
                print(f"      -> [{fonte_c}] {c_el['municipio']} ({sig_uf}) ({c_el['cod_ibge']}): lat={lat_v:.4f}, lon={lon_v:.4f}")
                cache_coords_df = pd.concat([
                    cache_coords_df[cache_coords_df['cod_ibge'].astype(str) != str(c_el['cod_ibge'])],
                    pd.DataFrame([{
                        'cod_ibge': str(c_el['cod_ibge']),
                        'municipio': c_el['municipio'],
                        'sigla_uf': sig_uf,
                        'lat': lat_v,
                        'lon': lon_v,
                        'fonte_coord': fonte_c
                    }])
                ], ignore_index=True)

            linhas_polos.append({
                'regiao': regiao_nome,
                'subsistema_ons': sub_ons,
                'uf': nome_uf,
                'sigla_uf': sig_uf,
                'ranking_uf': rank_idx,
                'municipio': f"{c_el['municipio']} ({sig_uf})",
                'cod_ibge': str(c_el['cod_ibge']),
                'lat': lat_v,
                'lon': lon_v,
                'capital': bool(c_el['capital']),
                'pop_ibge': c_el['pop_ibge'],
                'ind_part_ibge': c_el['ind_part_ibge'],
                'score_polo': c_el['score_mun'],
                'peso_uf': 0.0,
                'peso_geo': 0.0,
                'lote_api_open_meteo': 1
            })
            cidades_meta.append({
                'ranking_uf': rank_idx,
                'municipio': f"{c_el['municipio']} ({sig_uf})",
                'cod_ibge': str(c_el['cod_ibge']),
                'lat': lat_v,
                'lon': lon_v,
                'capital': bool(c_el['capital']),
                'pop_ibge': c_el['pop_ibge'],
                'ind_part_ibge': c_el['ind_part_ibge'],
                'peso_uf_pct': 0.0,
                'peso_regiao_pct': 0.0,
                'lote_api': 1
            })

        meta_estados[nome_uf] = {
            'sigla_uf': sig_uf,
            'qtd_polos': 0,
            'peso_regional_pct': 0.0,
            'cidades': cidades_meta
        }

    if not linhas_polos:
        raise RuntimeError(
            f"Nenhum município obtido na API SIDRA/IBGE para a região {regiao_nome}. "
            f"Verifique conectividade e disponibilidade da API SIDRA."
        )

    df_polos = pd.DataFrame(linhas_polos).dropna(subset=['lat', 'lon']).reset_index(drop=True)
    if df_polos.empty:
        raise RuntimeError(f"Nenhum polo com coordenadas válidas obtido para a região {regiao_nome}.")

    # Fórmula unificada para peso estadual (peso_uf) e peso regional (peso_geo)
    soma_por_uf = df_polos.groupby('uf')['score_polo'].transform('sum')
    df_polos['peso_uf'] = (df_polos['score_polo'] / np.where(soma_por_uf > 0, soma_por_uf, 1.0)).round(6)

    soma_global = float(df_polos['score_polo'].sum()) or 1.0
    df_polos['peso_geo'] = df_polos['score_polo'] / soma_global
    df_polos['lote_api_open_meteo'] = (np.arange(len(df_polos)) // TAMANHO_LOTE_OPEN_METEO) + 1
    df_polos.drop(columns=['score_polo'], inplace=True)

    peso_por_uf_pct = (df_polos.groupby('uf')['peso_geo'].sum() * 100.0).to_dict()
    mapa_uf_cod = df_polos.set_index('cod_ibge')['peso_uf'].to_dict()
    mapa_geo_cod = df_polos.set_index('cod_ibge')['peso_geo'].to_dict()
    mapa_lote_cod = df_polos.set_index('cod_ibge')['lote_api_open_meteo'].to_dict()

    for uf_k, u_info in meta_estados.items():
        u_info['peso_regional_pct'] = round(float(peso_por_uf_pct.get(uf_k, 0.0)), 2)
        cids_validos = []
        for c_m in u_info['cidades']:
            cod_m = str(c_m['cod_ibge'])
            if cod_m in mapa_geo_cod:
                c_m['peso_uf_pct'] = round(float(mapa_uf_cod[cod_m]) * 100.0, 2)
                c_m['peso_regiao_pct'] = round(float(mapa_geo_cod[cod_m]) * 100.0, 2)
                c_m['lote_api'] = int(mapa_lote_cod[cod_m])
                cids_validos.append(c_m)
        u_info['qtd_polos'] = len(cids_validos)
        u_info['cidades'] = cids_validos

    if polos_default_ind > 0:
        print(f"   [AUDITORIA IBGE - {regiao_nome}] {polos_default_ind} polo(s) usaram participação industrial padrão ({PART_IND_DEFAULT_PCT:.1f}%) por ausência no SIDRA.")

    return df_polos, {
        'regiao': regiao_nome,
        'subsistema_ons': sub_ons,
        'total_polos': int(len(df_polos)),
        'total_municipios_varridos': int(total_municipios_avaliados),
        'polos_com_ind_default': int(polos_default_ind),
        'estados': meta_estados
    }, cache_coords_df


def executar_script_0():
    if not os.path.exists(ARQ_JSON_POLOS_HTML):
        s3_download_v2(ARQ_JSON_POLOS_HTML, os.path.basename(ARQ_JSON_POLOS_HTML), obrigatorio=False)

    if not ATUALIZAR_IBGE:
        print("\n[MODO AUTOMÁTICO] ATUALIZAR_IBGE=false. Sincronizando malhas de polos existentes do S3/disco...")
        for reg in REGIOES_PROCESSAR:
            arq_csv = os.path.join(PASTA_DADOS, f'V2_POLOS_{reg}.csv')
            if not os.path.exists(arq_csv):
                s3_download_v2(arq_csv, os.path.basename(arq_csv), obrigatorio=False)
            if os.path.exists(arq_csv):
                df_chk = pd.read_csv(arq_csv)
                sub_esperado = ESTADOS_POR_REGIAO[reg]['subsistema_ons']
                sub_arquivo = str(df_chk['subsistema_ons'].iloc[0]).upper() if ('subsistema_ons' in df_chk.columns and not df_chk.empty) else 'DESCONHECIDO'
                print(f"   -> {reg:<13}: {len(df_chk)} polos disponíveis em '{os.path.basename(arq_csv)}' (Subsistema: {sub_arquivo}).")
                if sub_arquivo != sub_esperado:
                    print(
                        f"   [ALERTA AUDITORIA] '{os.path.basename(arq_csv)}' registra subsistema '{sub_arquivo}', "
                        f"mas o oficial é '{sub_esperado}'. Execute o Script 0 com ATUALIZAR_IBGE=true para atualizar."
                    )
            else:
                print(f"   [AVISO] '{os.path.basename(arq_csv)}' não encontrado localmente nem no S3.")
        print("\n[CONCLUÍDO] Script 0/3 executado em modo leitura/sincronização.")
        return

    cache_coords_df = carregar_cache_coordenadas()
    meta_html = {'regioes': {}}
    if os.path.exists(ARQ_JSON_POLOS_HTML):
        try:
            with open(ARQ_JSON_POLOS_HTML, 'r', encoding='utf-8') as f:
                meta_html = json.load(f)
            if 'regioes' not in meta_html or not isinstance(meta_html['regioes'], dict):
                meta_html['regioes'] = {}
        except Exception as e:
            print(f"   [AVISO MANIFESTO] Falha ao ler '{os.path.basename(ARQ_JSON_POLOS_HTML)}': {e}")
            meta_html = {'regioes': {}}

    meta_html['ultima_atualizacao_ibge'] = core.agora_brt().strftime('%d/%m/%Y %H:%M')
    meta_html['criterios_aplicados'] = {
        'tabela_populacao_sidra': '6579 (var 9324) com fallback 4714 (var 93)',
        'tabela_vab_sidra': '5938 (var 518 % VAB Indústria, fallback var 517 / var 498)',
        'formula_score': 'pop_ibge * (0.55 + 0.45 * (ind_part_ibge / 20.0))',
        'max_polos_por_uf': MAX_POLOS_POR_UF,
        'fallback_ind_pct': PART_IND_DEFAULT_PCT,
        'tamanho_lote_open_meteo': TAMANHO_LOTE_OPEN_METEO
    }

    for reg in REGIOES_PROCESSAR:
        print(f"\n[DESCOBERTA IBGE] Consultando API SIDRA/IBGE para todos os estados da Região {reg}...")
        df_polos_r, reg_meta, cache_coords_df = construir_malha_regiao(reg, cache_coords_df)
        arq_csv_r = os.path.join(PASTA_DADOS, f'V2_POLOS_{reg}.csv')
        core.salvar_csv_atomico(df_polos_r, arq_csv_r)

        core.salvar_csv_atomico(cache_coords_df, ARQ_CACHE_COORDS_IBGE)
        s3_upload_v2(ARQ_CACHE_COORDS_IBGE, os.path.basename(ARQ_CACHE_COORDS_IBGE))
        s3_upload_v2(arq_csv_r, os.path.basename(arq_csv_r))

        meta_html['regioes'][reg] = reg_meta
        qtd_lotes = int(df_polos_r['lote_api_open_meteo'].max())
        print(f"[RESUMO {reg}] -> {len(df_polos_r)} Polos eleitos em {df_polos_r['uf'].nunique()} UFs | "
              f"Subsistema: {reg_meta['subsistema_ons']} | {qtd_lotes} lote(s) Open-Meteo")
        print("-" * 88)
        for uf_k, u_info in reg_meta['estados'].items():
            cids_resumo = ", ".join(
                f"{c['municipio'].split(' (')[0]} ({c['peso_uf_pct']:.1f}%)" for c in u_info['cidades']
            )
            print(f"- {uf_k:<20} ({u_info['sigla_uf']}) | Peso Regional: {u_info['peso_regional_pct']:5.2f}% | "
                  f"Polos ({u_info['qtd_polos']}): {cids_resumo}")

    core.salvar_json_atomico(meta_html, ARQ_JSON_POLOS_HTML)
    s3_upload_v2(ARQ_JSON_POLOS_HTML, os.path.basename(ARQ_JSON_POLOS_HTML))

    print("\n" + "=" * 88)
    print(f"[SUCESSO] Script 0/3 concluído! CSVs e Manifesto HTML atualizados em '{PASTA_DADOS}'.")
    print("=" * 88)


if __name__ == '__main__':
    executar_script_0()
