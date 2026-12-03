"""
=============================================================================
 INSTITUTO FEDERAL DE SANTA CATARINA - IFSC
 PROJETO INTEGRADOR II (Versão 2.0 - Arquitetura Horária MLOps Nacional)
 ALUNO: Anderson Martins Lorenzoni

 Módulo Auxiliar: pipeline_core_v2.py
 Descrição: Biblioteca interna compartilhada pelos scripts do pipeline V2.0.
            Centraliza:
            1. Carregamento seguro de configuração (Variáveis de Ambiente >
               'config_local.json' ignorado pelo Git > padrões relativos),
               incluindo a trava de governança 'ALLOW_BOOTSTRAP_MEMORIA'.
            2. Relógio operacional padronizado em 'America/Sao_Paulo'
               ('agora_brt'), eliminando desvios de fuso horário entre
               execução local (BRT) e GitHub Actions (UTC).
            3. Persistência local atômica ('salvar_csv_atomico' e
               'salvar_json_atomico') e sincronização segura com AWS S3
               ('s3_download_v2' e 's3_upload_v2'), sem expor prefixo/bucket
               em logs e diferenciando ausência real (404/NoSuchKey) de
               falhas transitórias ou de permissão.
            4. Requisições HTTP resilientes ao Open-Meteo com tratamento de
               HTTP 429 (rate-limit) e backoff exponencial em 5xx.
            5. Calendário brasileiro ponderado por UF ('peso_geo'), evitando
               que feriados estaduais parem 100% da atividade regional.
            6. Conversão semi-horária da Carga Programada ONS (UTC -> BRT) e
               normalização de grade horária contínua para cálculos de defasagem.
=============================================================================
"""

import os
import time
import json
import requests
import pandas as pd
import numpy as np

try:
    import boto3
    from botocore.exceptions import ClientError
    TEM_BOTO3 = True
except ImportError:
    boto3 = None
    ClientError = Exception
    TEM_BOTO3 = False

TIMEZONE_OPERACIONAL = 'America/Sao_Paulo'

TODAS_REGIOES_BRASIL = ['SUL', 'SUDESTE', 'CENTRO_OESTE', 'NORDESTE', 'NORTE']

NOMES_REGIOES_EXIBICAO = {
    'SUL':          'Região Sul',
    'SUDESTE':      'Região Sudeste',
    'CENTRO_OESTE': 'Região Centro-Oeste',
    'NORDESTE':     'Região Nordeste',
    'NORTE':        'Região Norte'
}

MAPA_CODIGOS_ONS = {
    'SUL':          ['S', 'SUL'],
    'SUDESTE':      ['SE', 'SUDESTE', 'SUDESTE/CENTRO-OESTE', 'SE/CO'],
    'CENTRO_OESTE': ['SE', 'SUDESTE', 'SUDESTE/CENTRO-OESTE', 'SE/CO'],
    'NORDESTE':     ['NE', 'NORDESTE'],
    'NORTE':        ['N', 'NORTE']
}

MAPA_AREA_PROGRAMADA_ONS = {
    'SUL':          'S',
    'SUDESTE':      'SECO',
    'CENTRO_OESTE': 'SECO',
    'NORDESTE':     'NE',
    'NORTE':        'N'
}

MAPA_UFS_POR_REGIAO_PADRAO = {
    'SUL': [
        ('PR', 'PARANA'), ('SC', 'SANTA CATARINA'), ('RS', 'RIO GRANDE DO SUL')
    ],
    'SUDESTE': [
        ('SP', 'SAO PAULO'), ('MG', 'MINAS GERAIS'), ('RJ', 'RIO DE JANEIRO'), ('ES', 'ESPIRITO SANTO')
    ],
    'CENTRO_OESTE': [
        ('GO', 'GOIAS'), ('DF', 'DISTRITO FEDERAL'), ('MT', 'MATO GROSSO'), ('MS', 'MATO GROSSO DO SUL')
    ],
    'NORDESTE': [
        ('BA', 'BAHIA'), ('PE', 'PERNAMBUCO'), ('CE', 'CEARA'), ('MA', 'MARANHAO'),
        ('PB', 'PARAIBA'), ('RN', 'RIO GRANDE DO NORTE'), ('AL', 'ALAGOAS'), ('SE', 'SERGIPE'), ('PI', 'PIAUI')
    ],
    'NORTE': [
        ('PA', 'PARA'), ('AM', 'AMAZONAS'), ('TO', 'TOCANTINS'), ('RO', 'RONDONIA'),
        ('AC', 'ACRE'), ('AP', 'AMAPA'), ('RR', 'RORAIMA')
    ]
}

# Feriados estaduais/distritais por UF (formato MM-DD); feriados móveis específicos são tratados no construtor.
FERIADOS_ESTADUAIS_POR_UF = {
    # Região Sul
    'PR': ['12-19'],
    'SC': [],
    'RS': ['09-20'],
    # Região Sudeste
    'SP': ['07-09'],
    'MG': ['04-21'],
    'RJ': ['04-23'],
    'ES': [],
    # Região Centro-Oeste
    'GO': ['10-24'],
    'DF': ['04-21', '11-30'],
    'MT': [],
    'MS': ['10-11'],
    # Região Nordeste
    'BA': ['07-02'],
    'PE': ['03-06'],
    'CE': ['03-19', '03-25'],
    'MA': ['07-28'],
    'PB': ['08-05'],
    'RN': ['10-03'],
    'AL': ['06-24', '09-16'],
    'SE': ['07-08'],
    'PI': ['10-19'],
    # Região Norte
    'PA': ['08-15'],
    'AM': ['09-05'],
    'TO': ['10-05'],
    'RO': ['01-04'],
    'AC': ['01-23', '06-15', '09-05', '11-17'],
    'AP': ['03-19', '09-13'],
    'RR': ['10-05'],
}

LIMIAR_FERIADO_ATIPICO = 0.35
HEADERS_HTTP = {'User-Agent': 'IFSC-ProjetoIntegrador-MLOpsV2/2.0'}


def agora_brt():
    """
    Retorna o instante atual no fuso operacional America/Sao_Paulo (BRT/UTC-3)
    como Timestamp sem timezone (naive), mantendo consistência com as séries
    horárias do ONS e Open-Meteo tanto em execução local quanto no GitHub Actions.
    """
    try:
        return pd.Timestamp.now(tz=TIMEZONE_OPERACIONAL).tz_localize(None)
    except Exception:
        return pd.Timestamp.now(tz='UTC').tz_localize(None) - pd.Timedelta(hours=3)


def salvar_csv_atomico(df, caminho_destino, **kwargs):
    """
    Grava um DataFrame em CSV de forma atômica (escrita em arquivo temporário
    no mesmo diretório seguida de os.replace), prevenindo arquivos truncados
    em caso de interrupção durante a escrita.
    """
    pasta = os.path.dirname(os.path.abspath(caminho_destino))
    if pasta:
        os.makedirs(pasta, exist_ok=True)
    tmp_path = f"{caminho_destino}.{os.getpid()}.tmp"
    if 'index' not in kwargs:
        kwargs['index'] = False
    try:
        df.to_csv(tmp_path, **kwargs)
        os.replace(tmp_path, caminho_destino)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise


def salvar_json_atomico(dados, caminho_destino, indent=4):
    """
    Grava um dicionário/lista em JSON UTF-8 de forma atômica (escrita em
    arquivo temporário seguida de os.replace).
    """
    pasta = os.path.dirname(os.path.abspath(caminho_destino))
    if pasta:
        os.makedirs(pasta, exist_ok=True)
    tmp_path = f"{caminho_destino}.{os.getpid()}.tmp"
    try:
        with open(tmp_path, 'w', encoding='utf-8') as f:
            json.dump(dados, f, indent=indent, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, caminho_destino)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise


def inicializar_ambiente(base_dir, nome_log_config=True):
    """
    Carrega 'config_local.json' (se existir), aplica prioridade de variáveis de
    ambiente e retorna um dicionário estruturado com pastas, S3, SMTP, regiões
    e flags de governança do pipeline.
    """
    arq_config_local = os.path.join(base_dir, 'config_local.json')
    config_local = {}

    if os.path.exists(arq_config_local):
        try:
            with open(arq_config_local, 'r', encoding='utf-8') as f:
                config_local = json.load(f)
            if nome_log_config:
                print(f"   [CONFIG] Configuração local carregada de '{os.path.basename(arq_config_local)}'.")
        except Exception as e:
            print(f"   [CONFIG AVISO] Falha ao ler '{os.path.basename(arq_config_local)}': {e}")

    def obter_config(chave, padrao=''):
        val_env = os.environ.get(chave)
        if val_env is not None and str(val_env).strip() != '':
            return str(val_env).strip()
        val_loc = config_local.get(chave)
        if val_loc is not None and str(val_loc).strip() != '':
            return str(val_loc).strip()
        return padrao

    def resolver_caminho(valor, padrao_relativo):
        val = valor.strip() if valor else padrao_relativo
        return val if os.path.isabs(val) else os.path.join(base_dir, val)

    for k_aws in ('AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_DEFAULT_REGION'):
        if not os.environ.get(k_aws) and config_local.get(k_aws):
            os.environ[k_aws] = str(config_local[k_aws]).strip()
    if not os.environ.get('AWS_DEFAULT_REGION') and config_local.get('AWS_REGION'):
        os.environ['AWS_DEFAULT_REGION'] = str(config_local['AWS_REGION']).strip()

    pasta_dados_v1 = resolver_caminho(obter_config('PASTA_DADOS_V1', 'DATA_SET'), 'DATA_SET')
    pasta_dados    = resolver_caminho(obter_config('PASTA_DADOS', 'DATA_SET_V2'), 'DATA_SET_V2')
    os.makedirs(pasta_dados, exist_ok=True)

    regiao_env = obter_config('ONS_SUBSISTEMA', 'TODAS').upper()
    if regiao_env in ('TODAS', 'ALL', 'BRASIL', ''):
        regioes_processar = list(TODAS_REGIOES_BRASIL)
    else:
        regioes_processar = [r.strip() for r in regiao_env.split(',') if r.strip() in TODAS_REGIOES_BRASIL]
        if not regioes_processar:
            regioes_processar = list(TODAS_REGIOES_BRASIL)

    email_remetente = (
        obter_config('EMAIL_REMETENTE') or
        obter_config('SMTP_USER') or
        obter_config('EMAIL_USER')
    )
    email_senha = (
        obter_config('EMAIL_SENHA') or
        obter_config('SMTP_PASSWORD') or
        obter_config('EMAIL_PASSWORD')
    )
    email_destinatario = (
        obter_config('EMAIL_DESTINATARIO') or
        obter_config('EMAIL_TO') or
        email_remetente
    )

    try:
        smtp_port = int(obter_config('SMTP_PORT', '587'))
    except ValueError:
        smtp_port = 587

    aws_bucket = obter_config('AWS_BUCKET_NAME', '')
    allow_bootstrap_memoria = obter_config('ALLOW_BOOTSTRAP_MEMORIA', 'false').lower() == 'true'
    rodando_github_actions = os.environ.get('GITHUB_ACTIONS', '').strip().lower() == 'true'

    return {
        'base_dir': base_dir,
        'config_local': config_local,
        'obter_config': obter_config,
        'resolver_caminho': resolver_caminho,
        'pasta_dados_v1': pasta_dados_v1,
        'pasta_dados': pasta_dados,
        'regiao_env': regiao_env,
        'regioes_processar': regioes_processar,
        'gerar_png_todas_ufs': obter_config('GERAR_PNG_TODAS_UFS', 'true').lower() == 'true',
        'allow_bootstrap_memoria': allow_bootstrap_memoria,
        'rodando_github_actions': rodando_github_actions,
        's3_ativo': bool(TEM_BOTO3 and aws_bucket),
        'aws_bucket': aws_bucket,
        's3_prefix_v2': obter_config('AWS_S3_PREFIX_V2', 'energia_brasil_v2').strip('/'),
        'smtp_server': obter_config('SMTP_SERVER', 'smtp.gmail.com'),
        'smtp_port': smtp_port,
        'email_remetente': email_remetente,
        'email_senha': email_senha,
        'email_destinatario': email_destinatario,
    }


def s3_download_v2(env_ctx, caminho_local, nome_objeto_s3, obrigatorio=False):
    """
    Baixa um objeto do prefixo V2 no AWS S3 de forma atômica (via arquivo
    temporário + os.replace), sem expor nome de bucket ou prefixo nos logs.
    - Retorna False se o objeto não existir ainda (NoSuchKey / 404), exceto se
      'obrigatorio=True' (caso em que lança FileNotFoundError).
    - Lança RuntimeError em falhas de rede, credenciais ou permissão para evitar
      que erros transitórios sejam tratados como ausência de histórico congelado.
    """
    bucket = env_ctx.get('aws_bucket', '')
    prefix = env_ctx.get('s3_prefix_v2', 'energia_brasil_v2').strip('/')
    if not (TEM_BOTO3 and bucket):
        if obrigatorio:
            raise FileNotFoundError(
                f"S3 não configurado para baixar objeto obrigatório '{nome_objeto_s3}'."
            )
        return False

    chave = f"{prefix}/{nome_objeto_s3}" if prefix else nome_objeto_s3
    pasta = os.path.dirname(os.path.abspath(caminho_local))
    if pasta:
        os.makedirs(pasta, exist_ok=True)
    tmp_path = f"{caminho_local}.{os.getpid()}.dl.tmp"

    try:
        s3 = boto3.client('s3')
        s3.download_file(bucket, chave, tmp_path)
        os.replace(tmp_path, caminho_local)
        print(f"      [S3 V2] Sincronizado objeto: {nome_objeto_s3}")
        return True
    except ClientError as e:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        err_info = e.response.get('Error', {}) if hasattr(e, 'response') else {}
        code = str(err_info.get('Code', ''))
        status_code = str(e.response.get('ResponseMetadata', {}).get('HTTPStatusCode', '')) if hasattr(e, 'response') else ''
        if code in ('404', 'NoSuchKey', 'NotFound') or status_code == '404':
            if obrigatorio:
                raise FileNotFoundError(
                    f"Objeto obrigatório ausente no S3: '{nome_objeto_s3}'. "
                    f"Se for o primeiro bootstrap intencional, habilite ALLOW_BOOTSTRAP_MEMORIA=true."
                ) from e
            return False
        raise RuntimeError(
            f"Falha ao baixar '{nome_objeto_s3}' do S3 (código {code or status_code or 'erro'}): "
            f"{err_info.get('Message', type(e).__name__)}"
        ) from e
    except Exception as e:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise RuntimeError(
            f"Erro inesperado ao sincronizar '{nome_objeto_s3}' do S3 ({type(e).__name__}): {e}"
        ) from e


def s3_upload_v2(env_ctx, caminho_local, nome_objeto_s3, obrigatorio=False):
    """
    Envia um arquivo local para o prefixo V2 no AWS S3 sem expor nome de bucket
    ou prefixo nos logs. Se 'obrigatorio=True' e o upload falhar, lança RuntimeError.
    """
    bucket = env_ctx.get('aws_bucket', '')
    prefix = env_ctx.get('s3_prefix_v2', 'energia_brasil_v2').strip('/')
    if not (TEM_BOTO3 and bucket):
        if obrigatorio:
            raise RuntimeError(
                f"S3 não configurado para upload obrigatório do objeto '{nome_objeto_s3}'."
            )
        return False
    if not os.path.exists(caminho_local):
        if obrigatorio:
            raise FileNotFoundError(
                f"Arquivo local ausente para upload obrigatório no S3: '{nome_objeto_s3}'."
            )
        return False

    chave = f"{prefix}/{nome_objeto_s3}" if prefix else nome_objeto_s3
    try:
        s3 = boto3.client('s3')
        s3.upload_file(caminho_local, bucket, chave)
        print(f"      [S3 V2] Upload concluído: {nome_objeto_s3}")
        return True
    except Exception as e:
        msg = f"Falha no upload de '{nome_objeto_s3}' para o S3 ({type(e).__name__}): {e}"
        if obrigatorio:
            raise RuntimeError(msg) from e
        print(f"      [S3 V2 AVISO] {msg}")
        return False


def requisicao_segura_open_meteo(url, pausa_base=2.5, max_tentativas=6, timeout=75):
    """
    Executa requisição ao Open-Meteo respeitando rate-limit (HTTP 429) e aplicando
    backoff exponencial em indisponibilidade temporária do servidor (5xx).
    Interrompe imediatamente em HTTP 400 (parâmetro/período inválido).
    """
    for tentativa in range(1, max_tentativas + 1):
        try:
            time.sleep(pausa_base)
            resp = requests.get(url, headers=HEADERS_HTTP, timeout=timeout)
            if resp.status_code == 200:
                dados = resp.json()
                if isinstance(dados, dict) and dados.get('error'):
                    motivo = str(dados.get('reason', ''))
                    print(f"      [PROTEÇÃO API] Open-Meteo solicitou pausa ({motivo}). Aguardando 62s...")
                    time.sleep(62.0)
                    continue
                return dados
            elif resp.status_code == 400:
                print(f"      [ERRO HTTP 400] Requisição rejeitada pela Open-Meteo (parâmetros inválidos).")
                return None
            elif resp.status_code == 429:
                print(f"      [PROTEÇÃO IP - HTTP 429] Limite por minuto atingido. Aguardando 65s (tentativa {tentativa}/{max_tentativas})...")
                time.sleep(65.0)
            elif resp.status_code in (500, 502, 503, 504):
                espera = min(60.0, 10.0 * (2 ** (tentativa - 1)))
                print(f"      [AVISO HTTP {resp.status_code}] Backoff {espera:.0f}s (tentativa {tentativa}/{max_tentativas})...")
                time.sleep(espera)
            else:
                print(f"      [AVISO HTTP {resp.status_code}] Retentando em 10s (tentativa {tentativa}/{max_tentativas})...")
                time.sleep(10.0)
        except Exception as e:
            espera = min(40.0, 10.0 * tentativa)
            print(f"      [AVISO REDE] Tentativa {tentativa} falhou ({e}). Aguardando {espera:.0f}s...")
            time.sleep(espera)
    return None


def calcular_pascoa(ano):
    """Algoritmo de Meeus/Jones/Butcher para o domingo de Páscoa gregoriano."""
    a = ano % 19
    b = ano // 100
    c = ano % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    mes = (h + l - 7 * m + 114) // 31
    dia = ((h + l - 7 * m + 114) % 31) + 1
    return pd.Timestamp(ano, mes, dia)


def construir_calendario_ponderado_regiao(anos_lista, df_polos_regiao):
    """
    Constrói o calendário operativo regional ponderando os feriados estaduais pela
    participação geo-industrial (peso_geo) de cada UF na região.
    """
    feriados_nacionais = set()
    semana_carnaval = set()
    recesso_fim_ano = set()

    for ano in anos_lista:
        pascoa = calcular_pascoa(ano)
        fixos_nac = [
            f"{ano}-01-01", f"{ano}-04-21", f"{ano}-05-01", f"{ano}-09-07",
            f"{ano}-10-12", f"{ano}-11-02", f"{ano}-11-15", f"{ano}-11-20", f"{ano}-12-25"
        ]
        moveis_nac = [
            (pascoa - pd.Timedelta(days=48)).strftime('%Y-%m-%d'),
            (pascoa - pd.Timedelta(days=47)).strftime('%Y-%m-%d'),
            (pascoa - pd.Timedelta(days=2)).strftime('%Y-%m-%d'),
            (pascoa + pd.Timedelta(days=60)).strftime('%Y-%m-%d')
        ]
        feriados_nacionais.update(pd.to_datetime(fixos_nac + moveis_nac).normalize())

        for d_offset in range(-50, -45):
            semana_carnaval.add((pascoa + pd.Timedelta(days=d_offset)).normalize())

        recesso_fim_ano.update(pd.date_range(start=f"{ano}-12-23", end=f"{ano}-12-31", freq='D').normalize())
        recesso_fim_ano.update(pd.date_range(start=f"{ano}-01-01", end=f"{ano}-01-03", freq='D').normalize())

    pesos_uf = df_polos_regiao.groupby('sigla_uf')['peso_geo'].sum().to_dict()
    soma_u = sum(pesos_uf.values())
    if soma_u > 0:
        pesos_uf = {k: float(v) / soma_u for k, v in pesos_uf.items()}

    feriados_por_uf = {}
    for sig_uf in pesos_uf:
        f_uf = set(feriados_nacionais)
        extras_uf = FERIADOS_ESTADUAIS_POR_UF.get(sig_uf, [])
        for ano in anos_lista:
            if extras_uf:
                f_uf.update(pd.to_datetime([f"{ano}-{dm}" for dm in extras_uf]).normalize())
            if sig_uf == 'ES':
                f_uf.add((calcular_pascoa(ano) + pd.Timedelta(days=8)).normalize())
        feriados_por_uf[sig_uf] = f_uf

    dt_ini_cal = pd.Timestamp(f"{min(anos_lista)}-01-01")
    dt_fim_cal = pd.Timestamp(f"{max(anos_lista)}-12-31")
    todas_datas = pd.date_range(start=dt_ini_cal, end=dt_fim_cal, freq='D').normalize()

    peso_feriado        = np.zeros(len(todas_datas), dtype=float)
    peso_ponte          = np.zeros(len(todas_datas), dtype=float)
    peso_vespera        = np.zeros(len(todas_datas), dtype=float)
    peso_pre_vespera    = np.zeros(len(todas_datas), dtype=float)
    dia_util_industrial = np.zeros(len(todas_datas), dtype=float)
    peso_retomada       = np.zeros(len(todas_datas), dtype=float)

    eh_dia_semana  = (todas_datas.dayofweek < 5)
    eh_sexta       = (todas_datas.dayofweek == 4)
    eh_segunda     = (todas_datas.dayofweek == 0)
    eh_carn        = todas_datas.isin(semana_carnaval)
    eh_rec         = todas_datas.isin(recesso_fim_ano)
    ontem_carn_rec = (todas_datas - pd.Timedelta(days=1)).isin(semana_carnaval | recesso_fim_ano)

    for sig_uf, w_uf in pesos_uf.items():
        f_uf = feriados_por_uf[sig_uf]
        eh_f = todas_datas.isin(f_uf)
        eh_v = (todas_datas + pd.Timedelta(days=1)).isin(f_uf)
        eh_pv = (todas_datas + pd.Timedelta(days=2)).isin(f_uf)
        eh_p = (eh_sexta & (todas_datas - pd.Timedelta(days=1)).isin(f_uf)) | (
            eh_segunda & (todas_datas + pd.Timedelta(days=1)).isin(f_uf)
        )
        eh_du = eh_dia_semana & (~eh_f) & (~eh_p) & (~eh_carn) & (~eh_rec)
        eh_ret = eh_du & ((todas_datas - pd.Timedelta(days=1)).isin(f_uf) | ontem_carn_rec)

        peso_feriado        += w_uf * eh_f.astype(float)
        peso_ponte          += w_uf * eh_p.astype(float)
        peso_vespera        += w_uf * eh_v.astype(float)
        peso_pre_vespera    += w_uf * eh_pv.astype(float)
        dia_util_industrial += w_uf * eh_du.astype(float)
        peso_retomada       += w_uf * eh_ret.astype(float)

    return {
        'peso_feriado':        dict(zip(todas_datas, np.round(peso_feriado, 4))),
        'peso_ponte':          dict(zip(todas_datas, np.round(peso_ponte, 4))),
        'peso_vespera':        dict(zip(todas_datas, np.round(peso_vespera, 4))),
        'peso_pre_vespera':    dict(zip(todas_datas, np.round(peso_pre_vespera, 4))),
        'dia_util_industrial': dict(zip(todas_datas, np.round(dia_util_industrial, 4))),
        'peso_retomada':       dict(zip(todas_datas, np.round(peso_retomada, 4))),
        'semana_carnaval':     semana_carnaval,
        'recesso_fim_ano':     recesso_fim_ano,
    }


def converter_carga_programada_semi_horaria_para_1h(df_raw):
    """
    Converte 'din_referenciautc' (fim do intervalo de 30 min em UTC+0) para o início
    da hora em 'America/Sao_Paulo' (-30 min + floor('h')) e agrega por média horária.
    """
    if df_raw is None or df_raw.empty:
        return pd.DataFrame(columns=['DataHora', 'Carga_Programada_MW'])
    if 'din_referenciautc' not in df_raw.columns or 'val_cargaglobalprogramada' not in df_raw.columns:
        return pd.DataFrame(columns=['DataHora', 'Carga_Programada_MW'])

    df_b = df_raw.copy()
    dt_utc = pd.to_datetime(df_b['din_referenciautc'], utc=True, errors='coerce')
    try:
        dt_brt = dt_utc.dt.tz_convert(TIMEZONE_OPERACIONAL).dt.tz_localize(None)
    except Exception:
        dt_brt = dt_utc.dt.tz_localize(None) - pd.Timedelta(hours=3)

    df_b['DataHora'] = (dt_brt - pd.Timedelta(minutes=30)).dt.floor('h')
    df_b['Carga_Programada_MW'] = pd.to_numeric(df_b['val_cargaglobalprogramada'], errors='coerce')
    df_b = df_b[['DataHora', 'Carga_Programada_MW']].dropna()
    if df_b.empty:
        return pd.DataFrame(columns=['DataHora', 'Carga_Programada_MW'])

    df_h = df_b.groupby('DataHora', as_index=False)['Carga_Programada_MW'].mean()
    return df_h.sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)


def reindexar_grade_horaria(df_in, col_tempo='DataHora'):
    """
    Reindexa o DataFrame para uma grade horária contínua de 1h entre o menor e o
    maior timestamp válido, garantindo que deslocamentos temporais (shift) sejam
    exatos em horas e evitando lacunas silenciosas.
    """
    if df_in is None or df_in.empty or col_tempo not in df_in.columns:
        return df_in.copy() if df_in is not None else pd.DataFrame()

    df_ord = df_in.copy()
    df_ord[col_tempo] = pd.to_datetime(df_ord[col_tempo], errors='coerce').dt.tz_localize(None).dt.floor('h')
    df_ord = df_ord.dropna(subset=[col_tempo]).sort_values(col_tempo).drop_duplicates(col_tempo, keep='last')
    if df_ord.empty:
        return df_ord.reset_index(drop=True)

    grade_completa = pd.date_range(start=df_ord[col_tempo].min(), end=df_ord[col_tempo].max(), freq='h')
    df_grade = df_ord.set_index(col_tempo).reindex(grade_completa)
    df_grade.index.name = col_tempo
    return df_grade.reset_index()
