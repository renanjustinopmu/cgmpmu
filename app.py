# app.py - Sistema completo de registro de horas (Flask + SQLite)
# Salve este arquivo como app.py e rode:
# python -m venv venv
# source venv/bin/activate  (ou venv\Scripts\activate no Windows)
# pip install flask
# python app.py

from flask import Flask, render_template_string, request, redirect, session, send_file, Response, jsonify
import io
import csv
import json
from datetime import date
import os
import psycopg2
import psycopg2.extras
from psycopg2 import IntegrityError
from datetime import datetime
from urllib.parse import quote
from urllib.parse import urlencode
import re
import time
import unicodedata
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed

def parse_data_excel(valor):
    if not valor:
        return None

    if isinstance(valor, datetime):
        return valor

    try:
        return datetime.strptime(str(valor).strip(), "%d/%m/%Y %H:%M:%S")
    except ValueError:
        try:
            return datetime.strptime(str(valor).strip(), "%d/%m/%Y")
        except ValueError:
            return None


def data_padrao_2026():
    hoje = date.today()
    if hoje.year == 2026:
        return hoje.isoformat()
    return "2026-01-01"

from datetime import datetime, date

def fmt(d):
    if not d:
        return ""

    # Se vier como date ou datetime (PostgreSQL / Supabase)
    if isinstance(d, (date, datetime)):
        return d.strftime("%d/%m/%Y")

    # Se vier como string yyyy-mm-dd
    if isinstance(d, str):
        try:
            return datetime.strptime(d[:10], "%Y-%m-%d").strftime("%d/%m/%Y")
        except:
            return d

    return str(d)

def fmt_br(valor):
    try:
        return f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except:
        return "0,00"

def parse_hora(h):
    if not h:
        return None
    h = h.strip()
    if len(h) == 5:        # HH:MM
        return datetime.strptime(h, "%H:%M")
    else:                 # HH:MM:SS
        return datetime.strptime(h, "%H:%M:%S")

from datetime import datetime, date

from datetime import datetime, date

def calcular_prazo(dt_inicio, dt_previsao_fim, dt_conclusao=None):

    if not dt_inicio or not dt_previsao_fim:
        return "", ""

    try:
        inicio = datetime.strptime(str(dt_inicio)[:10], "%Y-%m-%d").date()
        fim = datetime.strptime(str(dt_previsao_fim)[:10], "%Y-%m-%d").date()

        prazo_total = (fim - inicio).days

        if prazo_total <= 0:
            return "", ""

        # ==================================================
        # 🔵 1) SE JÁ CONCLUÍDO
        # ==================================================
        if dt_conclusao:
            conclusao = datetime.strptime(str(dt_conclusao)[:10], "%Y-%m-%d").date()

            if conclusao <= fim:
                dias_antes = (fim - conclusao).days
                return (
                    f"{prazo_total} dias",
                    f"<span style='color:#16a34a;font-weight:bold;'>Concluído {dias_antes} dias antes ✔</span>"
                )
            else:
                atraso = (conclusao - fim).days
                return (
                    f"{prazo_total} dias",
                    f"<span style='color:#dc2626;font-weight:bold;'>Atraso de {atraso} dias ⚠</span>"
                )

        # ==================================================
        # 🔵 2) EM ANDAMENTO
        # ==================================================
        hoje = date.today()

        # Se ainda não iniciou
        if hoje < inicio:
            restante = prazo_total
        else:
            restante = (fim - hoje).days

        # 🔴 Já estourou
        if restante < 0:
            return (
                f"{prazo_total} dias",
                f"<span style='color:#dc2626;font-weight:bold;'>Atrasado {-restante} dias ⚑</span>"
            )

        # 🔹 Percentual do prazo restante
        percentual_restante = restante / prazo_total
        percentual_restante = max(0, min(1, percentual_restante))

        # 🔹 Regra de cores baseada no prazo restante
        if percentual_restante >= 0.7:
            bandeira = "<span style='color:#16a34a;font-size:18px;'>⚑</span>"
        elif percentual_restante >= 0.3:
            bandeira = "<span style='color:#facc15;font-size:18px;'>⚑</span>"
        else:
            bandeira = "<span style='color:#dc2626;font-size:18px;'>⚑</span>"

        return f"{prazo_total} dias", f"{restante} dias {bandeira}"

    except Exception as e:
        print("Erro calcular_prazo:", e)
        return "", ""

app = Flask(__name__)
app.secret_key = 'troque_esta_chave'

# -------------------------
# Helpers
# -------------------------
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://postgres.dppcedgeybwhcochkjqv:cgmagdt2025@aws-1-sa-east-1.pooler.supabase.com:5432/postgres"
)

def get_db():
    return psycopg2.connect(
        DATABASE_URL,
        cursor_factory=psycopg2.extras.RealDictCursor
    )

def init_db():
    con = get_db()
    cur = con.cursor()

    cur.execute("""
    CREATE TABLE IF NOT EXISTS colaboradores (
        id SERIAL PRIMARY KEY,
        nome TEXT,
        login TEXT UNIQUE,
        senha TEXT,
        perfil TEXT
    );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS projeto_paint (
        id SERIAL PRIMARY KEY,
        classificacao TEXT,
        item_paint TEXT UNIQUE,
        tipo_atividade TEXT,
        objeto TEXT,
        objetivo_geral TEXT,
        dt_ini DATE,
        dt_fim DATE,
        hh_atual INTEGER DEFAULT 0
    );
    """)

        # OS
    cur.execute('''
CREATE TABLE IF NOT EXISTS os (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    codigo TEXT UNIQUE,
    item_paint TEXT,
    resumo TEXT,
    unidade TEXT,
    supervisao TEXT,
    coordenacao TEXT,
    equipe TEXT,
    observacao TEXT,
    status TEXT,
    plan INTEGER DEFAULT 0,
    exec INTEGER DEFAULT 0,
    rp INTEGER DEFAULT 0,
    rf INTEGER DEFAULT 0,
    dt_conclusao TEXT
)
''')

    cur.execute("""
    CREATE TABLE IF NOT EXISTS delegacoes (
        id SERIAL PRIMARY KEY,
        requisicoes TEXT,
        os_codigo TEXT,
        colaborador_id INTEGER REFERENCES colaboradores(id),
        data_inicio DATE,
        status TEXT DEFAULT 'Em Andamento',
        grau TEXT,
        data_fim DATE,
        criterio TEXT
    );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS horas (
        id SERIAL PRIMARY KEY,
        colaborador_id INTEGER REFERENCES colaboradores(id),
        data DATE,
        item_paint TEXT,
        os_codigo TEXT,
        atividade TEXT,
        duracao TEXT,
        hora_inicio TIME,
        hora_fim TIME,
        duracao_minutos INTEGER,
        delegacao_id INTEGER REFERENCES delegacoes(id),
        observacoes TEXT
    );
    """)
    
    cur.execute("""
    CREATE TABLE IF NOT EXISTS atendimentos (
        id SERIAL PRIMARY KEY,
    
        -- vínculo com o lançamento de horas
        hora_id INTEGER REFERENCES horas(id) ON DELETE CASCADE,
        colaborador_id INTEGER REFERENCES colaboradores(id),
    
        -- identificação da OS
        os_codigo TEXT,
        os_resumo TEXT,
    
        -- dados do atendimento
        responsaveis_consultoria TEXT,   -- "Nome A, Nome B"
        macro TEXT,
        diretoria TEXT,
        atividade TEXT,
        data_consultoria DATE,
        assunto TEXT,
        participantes_externos TEXT,
        entidades TEXT,                  -- "CM, SEGOV, SMGAS"
        meio_contato TEXT,               -- Presencial | Email | Telefone
        observacao TEXT,
    
        -- dados derivados da hora
        duracao_minutos INTEGER,
        data_lancamento DATE,
    
        created_at TIMESTAMP DEFAULT NOW()
    );
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS consultorias (
        id SERIAL PRIMARY KEY,
    
        -- vínculo com o lançamento de horas
        hora_id INTEGER REFERENCES horas(id) ON DELETE CASCADE,
        colaborador_id INTEGER REFERENCES colaboradores(id),
    
        -- identificação da OS
        os_codigo TEXT,
        os_resumo TEXT,
    
        -- dados da consultoria
        responsaveis TEXT,   -- "Nome A, Nome B"
        data_consul DATE,
        assunto TEXT,
        secretarias TEXT,                  -- "CM, SEGOV, SMGAS"
        meio TEXT,               -- Presencial | Email | Telefone
        tipo TEXT,
        palavras_dhave TEXT,
        num_oficio TEXT,
        observacao TEXT,
    
        -- dados derivados da hora
        duracao_minutos INTEGER,
        data_lancamento DATE,
    
        created_at TIMESTAMP DEFAULT NOW()
    );

        CREATE TABLE IF NOT EXISTS requisicoes (
    id SERIAL PRIMARY KEY,

    -- chave de negócio
    chave TEXT UNIQUE,               -- ex: 1000/2026/CGM
    requisicao_num TEXT,             -- 1000/2026
    sigla TEXT,                      -- CGM

    -- dados importados do XLSX
    secretaria TEXT,
    tipo_documento TEXT,
    valor_requisicao NUMERIC(15,2),
    nome_solicitante TEXT,
    data_criacao TIMESTAMP,
    status_atual TEXT,
    data_tramitacao TIMESTAMP,
    natureza_despesa TEXT,
    item_despesa TEXT,
    nome_fornecedor TEXT,
    edital TEXT,
    contrato TEXT,
    data_medicao TEXT,
    data_liquidacao TEXT,
    empenho TEXT,
    ficha_despesa TEXT,

    -- controle de carga
    data_corte DATE,

    -- CAMPOS DE ANÁLISE (preenchidos depois)
    tipo TEXT CHECK (tipo IN ('CONTRATAÇÃO','LIQUIDAÇÃO','ADITAMENTO')),
    status_analise TEXT CHECK (status_analise IN ('ANDAMENTO','ANALISANDO','ANALISADO')),
    criterio TEXT CHECK (criterio IN ('MATERIALIDADE','RELEVÂNCIA','RISCO','ENGENHARIA')),

    servidor_id INTEGER REFERENCES colaboradores(id),

    nota TEXT CHECK (nota IN ('SIM','NÃO')),
    num_nota TEXT,
    oficio TEXT,
    monitoramento TEXT CHECK (monitoramento IN ('SIM','NÃO')),
    monitoramento_resposta TEXT,

    observacoes TEXT,
    valor_posterior NUMERIC(15,2),

    created_at TIMESTAMP DEFAULT NOW()
);
    
    """)

    con.commit()
    con.close()

# -------------------------
# Seed inicial
# -------------------------
COLABS = [
    "Alexandra Kátia", "Ana Paula Vilela", "Anatole Reis", "Aurélio Feitosa", "Caprice Cardoso", "Carlos Augusto",
    "Fernanda Lima", "Grazielle Carrijo", "Laianne Fogaça", "Marcelo Marques", "Maria Cristina", "Mariana Mota",
    "Mariana Cavanha", "Michelle Terêncio", "Paula Renata", "Paulo Sérgio", "Priscilla da Silva", "Syria Galvão",
    "Thamy Ponciano", "Tiago Pinheiro"
]

ITEMS_PAINT = [
    'O-1', 'O-2', 'O-3', 'O-4', 'O-5', 'O-6', 'O-7',
    'P-1', 'P-2', 'P-3', 'P-4', 'P-5', 'P-6', 'P-7', 'P-8', 'P-10', 'P-11', 'P-12', 'P-13', 'P-14', 'P-15', 'P-16',
    'P-17', 'P-18', 'P-19', 'P-20', 'P-21', 'P-22', 'P-23', 'P-24', 'P-25', 'P-26', 'P-27', 'P-28', 'P-29', 'P-30',
    'P-31', 'P-32', 'P-33', 'P-34', 'P-35', 'P-36', 'P-37', 'P-38', 'P-39', 'P-40', 'P-41', 'P-42', 'P-43', 'P-44',
    'P-45', 'P-46', 'P-47', 'P-48'
]


# --------- Seed compatível com Flask 3 ---------

def executar_seed():
    init_db()
    con = get_db()
    cur = con.cursor()

    # seed colaboradores
    for c in COLABS:
        login = c.lower().replace(' ', '.')
        try:
            cur.execute('INSERT INTO colaboradores (nome,login,senha,perfil) VALUES (%s,%s,%s,%s)',
                        (c, login, '123', 'comum'))
        except IntegrityError:
            con.rollback()

    # admin
    try:
        cur.execute('INSERT INTO colaboradores (nome,login,senha,perfil) VALUES (%s,%s,%s,%s)',
                    ('Renan Justino', 'renan.justino', '123', 'admin'))
    except IntegrityError:
        con.rollback()

    # projeto_paint base
    for it in ITEMS_PAINT:
        try:
            cur.execute(
                'INSERT INTO projeto_paint (classificacao, item_paint, tipo_atividade, objeto, objetivo_geral, dt_ini, dt_fim, hh_atual) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)',
                ('Obrigatório', it, '', '', '', None, None, 0))
        except IntegrityError:
            con.rollback()

    con.commit()
    con.close()


# -------------------------
# Templates base (usamos render_template_string para facilitar entrega única)
# -------------------------
BASE = """
<!doctype html>
<html>
<head>
<style>

    /* ---------------------- TEMA GLOBAL ---------------------- */
    body {
        background: #e9f1fb;
        color: #1d2a3a;
        font-family: "Segoe UI", sans-serif;
        margin: 0;
        padding: 20px 40px;   /* 👈 cria margem interna lateral */
    }

    h1, h2, h3, h4 {
        color: #1e4f9c;
        margin-bottom: 10px;
    }

    header {
    display:flex;
    justify-content:space-between;
    align-items:center;
}

    .small {
        font-size:0.9em;
        color:#555;
    }

    a { 
        color: #1e4f9c; 
        text-decoration: none; 
    }
    a:hover { 
        color: #3b7ae0; 
    }

    /* ---------------------- CONTAINER ---------------------- */
    .container {
        max-width: 1200px;
        margin: auto;
        padding: 20px;
    }

    /* ---------------------- BOTÕES ---------------------- */
    .btn {
        background: #1e74d9;
        color: white !important;
        padding: 8px 16px;
        border-radius: 6px;
        border: none;
        font-size: 14px;
        cursor: pointer;
        display: inline-block;
        text-align: center;
        transition: 0.2s;
    }

    .btn:hover {
        background: #3a8af0;
    }

    .btn-danger {
        background: #d9534f !important;
    }

    .btn-danger:hover {
        background: #e6736f !important;
    }

    /* ---------------------- INPUTS / SELECTS / TEXTAREA ---------------------- */
    input, select, textarea {
        background: #ffffff;
        border: 1px solid #c3d4ea;
        color: #1d2a3a;
        padding: 8px;
        border-radius: 6px;
        width: 100%;
        margin-top: 4px;
        margin-bottom: 12px;
        font-size: 14px;
    }

    input:focus, select:focus, textarea:focus {
        border-color: #1e74d9;
        outline: none;
        box-shadow: 0 0 0 3px rgba(30, 116, 217, 0.28);
    }

    textarea {
        min-height: 100px;
        resize: vertical;
    }

    /* ---------------------- CARD ---------------------- */
    .card {
        background: #ffffff;
        border: 1px solid #d3e0f0;
        padding: 20px;
        border-radius: 12px;
        margin-bottom: 25px;
        box-shadow: 0 2px 8px rgba(0, 0, 0, 0.06);

        /* texto corrigido */
        color: #1d2a3a !important;
    }

    /* ---------------------- TABELAS ---------------------- */
    table {
        border-collapse: collapse;
        margin-top: 15px;
        background: #ffffff;
        border-radius: 12px;
        overflow: hidden;
        font-size: 14px;
        box-shadow: 0 2px 6px rgba(0,0,0,0.05);
    }

    th {
        background: #dce8fb;
        padding: 10px;
        text-align: left;
        color: #1e4f9c;
        font-weight: 600;
        border-bottom: 1px solid #c7d5ee;
    }

    td {
        padding: 9px 12px;
        border-top: 1px solid #e1e8f2;
        color: #1d2a3a;
    }

    tr:nth-child(even) {
        background: #f4f8ff;
    }

    tr:hover {
        background: #e9f2ff;
    }

    /* ---------------------- TOPBAR ---------------------- */
    .topbar {
        background: #1e74d9;
        padding: 15px 25px;
        color: white !important;
        font-size: 18px;
        font-weight: bold;
        display: flex;
        align-items: center;
        column-gap: 20px;
        flex-wrap: wrap;
    }

    .topbar a {
        color: white !important;
        font-weight: 500;
        opacity: 0.95;
    }

    .topbar a:hover {
        opacity: 1;
    }

    /* ---------------------- MENU LINKS (corrigido) ---------------------- */
.menu-links a {
    margin-right: 16px;
    padding: 7px 12px;
    border-radius: 6px;

    /* Fundo mais sólido e claro */
    background: #ffffff;

    /* Texto azul escuro para boa leitura */
    color: #1e4f9c !important;

    font-size: 14px;
    font-weight: 600;
    border: 1px solid #c5d7f2;

    transition: 0.2s;
}

.menu-links a:hover {
    background: #d9e8ff;        /* azul claro no hover */
    color: #124a99 !important;  /* azul mais forte */
    border-color: #a8c6f2;
}
/* ---------------------- coluna requisicoes largura ---------------------- */
    .col-requisicoes {
        max-width: 320px;
        white-space: normal;
        word-break: break-word;
    }

/* ---------------------- MENU AGRUPADO ---------------------- */

.navbar {
    display:flex;
    gap:14px;
    flex-wrap:wrap;
    margin-top:10px;
}

.menu-group {
    position:relative;
}

.menu-btn {
    padding:8px 14px;
    border-radius:8px;
    font-weight:600;
    border:none;
    cursor:pointer;
    font-size:14px;
}

.dropdown {
    display:none;
    position:absolute;
    top:38px;
    left:0;
    background:white;
    border:1px solid #d8e2f0;
    border-radius:10px;
    box-shadow:0 6px 14px rgba(0,0,0,0.08);
    min-width:180px;
    z-index:100;
}

.dropdown a {
    display:block;
    padding:9px 12px;
    color:#1d2a3a !important;
    font-size:14px;
}

.dropdown a:hover {
    background:#f2f6ff;
}

.dropdown {
    display:none;
    position:absolute;
    top:38px;
    left:0;
    background:white;
    border:1px solid #d8e2f0;
    border-radius:10px;
    box-shadow:0 6px 14px rgba(0,0,0,0.08);
    min-width:180px;
    z-index:100;
}

.menu-group.active .dropdown {
    display:block;
}

/* cores por grupo */

.menu1 { background:#e8f1ff; color:#1e4f9c; }
.menu2 { background:#e8fff1; color:#1c7a48; }
.menu3 { background:#fff3e8; color:#b76a1c; }
.menu4 { background:#f0e8ff; color:#6a3fb2; }
.menu5 { background:#ffe8e8; color:#a83232; }
.menu6 { background:#e9f8ff; color:#1c7aa6; }
.menu7 { background:#eeeeee; color:#444; }
    
/* ---------------------- CSS MINHAS DELEGACOES ---------------------- */
.btn {
    padding:6px 10px;
    border:none;
    cursor:pointer;
    border-radius:4px;
    font-weight:bold;
}

.all { background:#ccc; }
.andamento { background:#ffb3b3; }
.analisando { background:#ffe699; }
.analisado { background:#b6f2c2; }

tr.andamento { background:#ffe5e5; }
tr.analisando { background:#fff6d6; }
tr.analisado { background:#e6ffed; }

</style>


  <meta charset='utf-8'>
  <title>Gestão do PAINT</title>
  <link rel="icon" type="image/png" href="https://i.ibb.co/M5ZcxYj6/favicon.png">

</head>
<body>
<header>
  <div>
    <h2>Sistema de Gestão do PAINT</h2>
    {% if user %}
      <div class='small'>Logado como: <strong>{{user}}</strong> ({{perfil}})</div>
    {% endif %}
  </div>
  <div>
    {% if user %}
      <div class="navbar">
        
        <!-- MENU -->
        <div class="menu-group">
        <button class="menu-btn menu1">🏠 Menu</button>
        <div class="dropdown">
        <a href="/menu">🏠 Menu</a>
        <a href="/lancar">⏱ Lançar Horas</a>
        <a href="/avisos">📢 Avisos</a> 
        </div>
        </div>
        
        <!-- RELATÓRIOS -->
        <div class="menu-group">
        <button class="menu-btn menu2">📊 Relatórios</button>
        <div class="dropdown">
        <a href="/relatorios">📊 Relatórios</a>
        </div>
        </div>
        
        <!-- REQUISIÇÕES -->
        <div class="menu-group">
        <button class="menu-btn menu3">📄 Requisições/N.A</button>
        <div class="dropdown">
        {% if perfil == 'admin' %}
        <a href="/requisicoes">📄 Requisições</a>
        <a href="/requisicoes/importar">📥 Import</a>
        <a href="/requisicoes_eng">🏗️ Requisições Eng.</a>
        {% else %}
        <a href="/minhas_delegacoes">📄 Requisições</a>
        <a href="/requisicoes_eng">🏗️ Requisições Eng.</a>
        {% endif %}
        <a href="/notas-auditoria">🧾 Notas Auditoria</a>
        </div>
        </div>
        
        <!-- ATENDIMENTOS -->
        <div class="menu-group">
        <button class="menu-btn menu4">🧑‍💻 Atendimentos</button>
        <div class="dropdown">
        
        {% if perfil == 'admin' %}
        <a href="/atendimentos">🧑‍💻 Atendimentos</a>
        {% else %}
        <a href="/atendimentos">🧑‍💻 Meus Atendimentos</a>
        {% endif %}
        
        {% if perfil == 'admin' %}
        <a href="/consultorias">💬 Consultorias</a>
        {% else %}
        <a href="/consultorias">💬 Minhas Consultorias</a>
        {% endif %}
        
        </div>
        </div>

        <!-- RECOMENDAÇÕES -->
        <div class="menu-group">
        <button class="menu-btn menu8">📋 Recomendações</button>
        <div class="dropdown">
        <a href="/recomendacoes">📝 Cadastrar</a>
        <a href="/recomendacoes/listar">📋 Listagem</a>
        </div>
        </div>
        
        <!-- GERENCIAL -->
        {% if perfil=='admin' %}
        <div class="menu-group">
        <button class="menu-btn menu5">⚙ Gerencial</button>
        <div class="dropdown">
        <a href="/paint">🎨 PAINT</a>
        <a href="/os">🧾 O.S - Cadastro</a>
        <a href="/os/gestao">🗂️ O.S - Gestão</a>
        <a href="/os/rh">👨‍👩‍👧‍👦 O.S - RH</a>
        <a href="/colaboradores">👥 Colaboradores</a>
        </div>
        </div>
        {% endif %}
        
        <!-- PAINEL -->
        <div class="menu-group">
        <button class="menu-btn menu6">📈 Painel</button>
        <div class="dropdown">
        <a href="/admin_projetos">📂 Projetos</a>
        <a href="/painel_requisicoes">📊 Painel Reqs. Prev.</a>
        <a href="/painel_audit">🔎 Painel Audit. 2026</a>
        <a href="/painel_reqs_engenharia">🏗️ Painel  Reqs. Eng. 2026</a>
        
        {% if perfil == 'admin' %}
        <a href="/visao">📉 Visão/h</a>
        {% endif %}
        
        </div>
        </div>
        
        <!-- SAIR -->
        <div class="menu-group">
        <button class="menu-btn menu7">🚪 Conta</button>
        <div class="dropdown">
        <a href="/logout">🚪 Sair</a>
        </div>
        </div>
        
        </div>
    {% endif %}
  </div>
</header>
<hr>
<div>
  {% block content %}{% endblock %}
</div>
<script>

document.querySelectorAll(".menu-btn").forEach(btn => {

    btn.addEventListener("click", function(e){

        let group = this.parentElement

        document.querySelectorAll(".menu-group").forEach(g=>{
            if(g !== group){
                g.classList.remove("active")
            }
        })

        group.classList.toggle("active")

        e.stopPropagation()
    })

})

document.addEventListener("click", function(){
    document.querySelectorAll(".menu-group").forEach(g=>{
        g.classList.remove("active")
    })
})

</script>
</body>
</html>
"""

@app.route('/', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        login = request.form.get('login')
        senha = request.form.get('senha')

        con = get_db()
        cur = con.cursor()
        cur.execute(
            'SELECT id,nome,perfil FROM colaboradores WHERE login=%s AND senha=%s',
            (login, senha)
        )
        row = cur.fetchone()
        con.close()

        if row:
            session['user'] = row['nome']
            session['perfil'] = row['perfil']
            session['user_id'] = row['id']
            return redirect('/menu')
        else:
            conteudo = f"""
                {HEADER_LOGIN}
                <h3 style="text-align:center;">Login</h3>
                <p style="color:red;text-align:center;">Login inválido</p>
                {LOGIN_FORM}
            """

            return render_template_string(
                BASE.replace('{% block content %}{% endblock %}', conteudo),
                user=None,
                perfil=None
            )

    conteudo = f"""
        {HEADER_LOGIN}
        <h3 style="text-align:center;">Login</h3>
        {LOGIN_FORM}
    """

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', conteudo),
        user=None,
        perfil=None
    )

LOGIN_FORM = """
<form method="post" style="max-width:380px;margin:0 auto;">
    <div>
        <label>Login</label>
        <input name="login" required>
    </div>

    <div>
        <label>Senha</label>
        <input type="password" name="senha" required>
    </div>

    <div style="margin-top:15px;">
        <button class="btn" style="width:100%;">Entrar</button>
    </div>
</form>
"""

HEADER_LOGIN = """
<div style="width:100%; text-align:center; margin-bottom:30px;">
    <img
        src="https://i.ibb.co/gFv5XWJp/8-Controladoria-geral.png"
        alt="Controladoria-Geral do Município"
        style="max-height:90px; margin-bottom:15px;"
    >

    <h1 style="
        font-size:28px;
        font-weight:800;
        color:#000;
        margin:0;
        letter-spacing:1px;
    ">
        Controladoria-Geral<br>
    </h1>

    <div style="
        width:100%;
        height:6px;
        background:#000;
        margin-top:15px;
    "></div>
</div>
"""

@app.route('/logout')
def logout():
    session.clear()
    return redirect('/')

@app.route('/menu')
def menu():
    if 'user' not in session:
        return redirect('/')

    status_options = [
        "Não Iniciado",
        "Em Andamento",
        "Pausado",
        "Aguardando Servidor",
        "Concluído"
    ]

    def badge_class(s):
        return {
            "Não Iniciado": "st-nao",
            "Em Andamento": "st-and",
            "Pausado": "st-pausado",
            "Aguardando Servidor": "st-aguard",
            "Concluído": "st-ok"
        }.get(s, "")

    user = session['user']

    con = get_db()
    cur = con.cursor()

    cur.execute("""
        SELECT *
        FROM os
        WHERE 
        (
            equipe ILIKE %s OR
            coordenacao ILIKE %s OR
            supervisao ILIKE %s
        )
        AND (status IS NULL OR status <> 'Concluido')
        ORDER BY codigo
    """, (f"%{user}%", f"%{user}%", f"%{user}%"))

    oss = cur.fetchall()

    cur.execute("""
        SELECT os_codigo, status, observacao
        FROM os_status_user
        WHERE colaborador = %s
    """, (user,))

    status_map = {
        r['os_codigo']: r for r in cur.fetchall()
    }

    con.close()

    html = f"""
    <style>
    .top-actions {{
        display:flex;
        justify-content:center;
        gap:20px;
        margin:20px 0;
    }}
    
    .btn-big {{
        border:2px solid #2c5aa0;
        padding:10px 20px;
        border-radius:10px;
        text-decoration:none;
        font-weight:bold;
        color:#2c5aa0;
    }}
    
    .linha {{
        display:grid;
        grid-template-columns: 1fr 2fr 1fr 3fr 70px 70px; /* ↑ espaço */
        align-items:center;
        border:2px solid #2c5aa0;
        border-radius:10px;
        padding:10px;
        margin-bottom:10px;
        gap:15px; /* ↑ espaçamento geral */
    }}
    
    .linha input {{
        width:100%;
        border:none;
        background:transparent;
        border-bottom:1px solid #ccc;
    }}
    
    .icon-btn {{
        width:42px;
        height:42px;
        min-width:42px;   /* evita encolher */
        min-height:42px;
        border-radius:50%;
        display:flex;
        align-items:center;
        justify-content:center;
        text-decoration:none;
        font-size:18px;   /* ↑ ícone maior */
    }}
    
    .clock {{    
    background:#dfe9f8;   /* mais forte */
    color:#2c5aa0;        /* deixa o ícone mais visível */
    }}
    
    .info {{ background:#2c5aa0; color:white; }}
    
    .linha a.icon-btn {{
    justify-self:center;
}}

    .status-box {{
        display:flex;
        align-items:center;
        gap:5px;
    }}
    
    .badge {{
        padding:4px 8px;
        border-radius:8px;
        font-size:12px;
        color:white;
        font-weight:bold;
    }}
    
    .st-nao {{ background:#7f8c8d; }}
    .st-and {{ background:#3498db; }}
    .st-pausado {{ background:#e67e22; }}
    .st-aguard {{ background:#9b59b6; }}
    .st-ok {{ background:#27ae60; }}
    
    select.status {{
        border:none;
        background:transparent;
    }}
    </style>

    <div class="top-actions">
        <a class="btn-big" href="/lancar">⏱ LANÇAR HORAS</a>
        <a class="btn-big" href="/relatorios">📊 RELATÓRIO</a>
    </div>

    <h2>Minhas Ordens de Serviço</h2>
    """

    for r in oss:
        st = status_map.get(r['codigo'], {})

        html += f"""
        <div class="linha" data-os="{r['codigo']}">
        
            <div><b>{r['codigo']}</b></div>
        
            <div>{r['resumo']}</div>
        
            <div class="status-box">
                <span class="badge {badge_class(st.get('status'))}">
                    {st.get('status') or '-'}
                </span>
        
                <select class="status">
                    <option value=""></option>
        """
        for opt in status_options:
            sel = "selected" if st.get("status") == opt else ""
            html += f"<option {sel}>{opt}</option>"
        
        html += f"""
                </select>
            </div>
        
            <div>
                <input class="obs"
                       value="{st.get('observacao','') or ''}"
                       placeholder="Observação">
            </div>
        
            <a class="icon-btn clock"
               href="/lancar?os={r['codigo']}">⏱</a>
        
            <a class="icon-btn info"
               href="/os/view/{r['id']}">i</a>
        
        </div>
        """

    html += """
    <script>
    document.querySelectorAll(".linha input").forEach(inp=>{
        inp.addEventListener("change", function(){

            let row = this.closest(".linha")
            let os = row.dataset.os
            let status = row.querySelector(".status").value
            let obs = row.querySelector(".obs").value

            fetch("/menu/os_status", {
                method:"POST",
                headers:{"Content-Type":"application/x-www-form-urlencoded"},
                body:
                    "os="+encodeURIComponent(os)+
                    "&status="+encodeURIComponent(status)+
                    "&obs="+encodeURIComponent(obs)
            })
        })
    })
    </script>
    <script>
document.querySelectorAll(".linha").forEach(row=>{

    const select = row.querySelector(".status")
    const obs = row.querySelector(".obs")
    const badge = row.querySelector(".badge")

    function salvar(){
        fetch("/menu/os_status", {
            method:"POST",
            headers:{"Content-Type":"application/x-www-form-urlencoded"},
            body:
                "os="+encodeURIComponent(row.dataset.os)+
                "&status="+encodeURIComponent(select.value)+
                "&obs="+encodeURIComponent(obs.value)
        })

        badge.innerText = select.value

        badge.className = "badge " + ({
            "Não Iniciado":"st-nao",
            "Em Andamento":"st-and",
            "Pausado":"st-pausado",
            "Aguardando Servidor":"st-aguard",
            "Concluído":"st-ok"
        }[select.value] || "")
    }

    select.addEventListener("change", salvar)
    obs.addEventListener("change", salvar)

})
</script>
    """

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', html),
        user=session['user'],
        perfil=session['perfil']
    )

@app.route('/menu/os_status', methods=['POST'])
def salvar_status_os():
    if 'user' not in session:
        return '', 403

    os_codigo = request.form.get('os')
    status = request.form.get('status')
    obs = request.form.get('obs')
    user = session['user']

    con = get_db()
    cur = con.cursor()

    cur.execute("""
        INSERT INTO os_status_user (os_codigo, colaborador, status, observacao)
        VALUES (%s,%s,%s,%s)
        ON CONFLICT (os_codigo, colaborador)
        DO UPDATE SET
            status = EXCLUDED.status,
            observacao = EXCLUDED.observacao,
            updated_at = now()
    """, (os_codigo, user, status, obs))

    con.commit()
    con.close()

    return '', 204

@app.route('/avisos', methods=['GET','POST'])
def avisos():
    if 'user' not in session:
        return redirect('/')

    from datetime import timedelta

    def fmt_data(dt):
        if not dt:
            return ''
        from datetime import datetime, timedelta
    
        if isinstance(dt, str):
            try:
                dt = datetime.fromisoformat(dt)
            except:
                return dt  # fallback
    
        return (dt - timedelta(hours=3)).strftime('%d/%m/%Y %H:%M')
        
    user = session['user']
    con = get_db()
    cur = con.cursor()

    if request.method == 'POST':
        msg = request.form.get('mensagem')
        parent = request.form.get('parent_id') or None

        delete_id = request.form.get('delete_id')

        if delete_id:
            cur.execute("""
                DELETE FROM avisos_posts
                WHERE id = %s AND colaborador = %s
            """, (delete_id, user))
            con.commit()
            return redirect('/avisos')

        cur.execute("""
            INSERT INTO avisos_posts (colaborador, mensagem, parent_id)
            VALUES (%s,%s,%s)
        """, (user, msg, parent))

        con.commit()

    cur.execute("""
        SELECT *
        FROM avisos_posts
        ORDER BY created_at DESC
        LIMIT 100
    """)

    posts = cur.fetchall()
    con.close()

    # organizar threads
    tree = {}
    for p in posts:
        tree.setdefault(p['parent_id'], []).append(p)

    def render(parent=None, nivel=0):
        html = ""
        for p in tree.get(parent, []):
            html += f"""
            <div style="
                margin-left:{nivel*20}px;
                border:1px solid #ccc;
                border-radius:10px;
                padding:10px;
                margin-bottom:10px;
                background:white;
            ">
                <div style="font-size:12px;color:#666">
                    <b>{p['colaborador']}</b> - {fmt_data(p['created_at'])}
                </div>

                <div>{p['mensagem']}</div>

                <div style="display:flex; gap:10px; margin-top:5px;">
                <button onclick="responder({p['id']})">Responder</button>
            
                <form method="post" style="display:inline;">
                    <input type="hidden" name="delete_id" value="{p['id']}">
                    <button style="background:#e74c3c;color:white;border:none;border-radius:5px;cursor:pointer;">
                        🗑
                    </button>
                </form>
            </div>

                <form method="post" id="resp_{p['id']}" style="display:none;margin-top:5px;">
                    <input type="hidden" name="parent_id" value="{p['id']}">
                    <textarea name="mensagem" style="width:100%;height:60px"></textarea>
                    <button>Enviar</button>
                </form>
            """

            html += render(p['id'], nivel+1)
            html += "</div>"

        return html

    html = """
    <h2>📢 Avisos</h2>

    <form method="post">
        <textarea name="mensagem" style="width:100%;height:80px"></textarea>
        <br><br>
        <button>Postar</button>
    </form>
    <br>
    """

    html += render()

    html += """
    <script>
    function responder(id){
        let f = document.getElementById("resp_"+id)
        f.style.display = (f.style.display=="none") ? "block" : "none"
    }
    </script>
    """

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', html),
        user=session['user'],
        perfil=session['perfil']
    )

# -------------------------
# Colaboradores (admin)
# -------------------------
@app.route('/colaboradores', methods=['GET', 'POST'])
def colaboradores():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    ADMIN_MASTER_ID = 21
    admin_master = session.get("user_id") == ADMIN_MASTER_ID

    con = get_db()
    cur = con.cursor()
    acao = request.form.get('acao')

    # -------------------------
    # BLOQUEIO DE AÇÕES
    # -------------------------
    if acao and not admin_master:
        con.close()
        return "Ação não permitida para este usuário"

    # -------------------------
    # NOVO COLABORADOR
    # -------------------------
    if acao == 'novo':
        cur.execute("""
            INSERT INTO colaboradores (nome, login, senha, perfil)
            VALUES (%s,%s,%s,%s)
        """, (
            request.form['nome'],
            request.form['login'],
            request.form['senha'],
            request.form['perfil']
        ))
        con.commit()

    # -------------------------
    # EDITAR COLABORADOR
    # -------------------------
    elif acao == 'editar':
        cid = request.form['id']

        cur.execute("SELECT nome FROM colaboradores WHERE id=%s", (cid,))
        antigo = cur.fetchone()
        if not antigo:
            con.close()
            return "Colaborador não encontrado"

        cur.execute("""
            UPDATE colaboradores
            SET nome=%s, login=%s, perfil=%s
            WHERE id=%s
        """, (
            request.form['nome'],
            request.form['login'],
            request.form['perfil'],
            cid
        ))

        if request.form.get('senha'):
            cur.execute(
                "UPDATE colaboradores SET senha=%s WHERE id=%s",
                (request.form['senha'], cid)
            )

        if antigo['nome'] != request.form['nome']:
            cur.execute("""
                UPDATE atendimentos
                SET responsaveis_consultoria =
                    REPLACE(responsaveis_consultoria, %s, %s)
                WHERE responsaveis_consultoria ILIKE %s
            """, (
                antigo['nome'],
                request.form['nome'],
                f"%{antigo['nome']}%"
            ))

        con.commit()

    # -------------------------
    # EXCLUIR COLABORADOR
    # -------------------------
    elif acao == 'excluir':
        cid = request.form['id']

        cur.execute(
            "SELECT COUNT(*) AS qtd FROM horas WHERE colaborador_id=%s",
            (cid,)
        )
        if cur.fetchone()['qtd'] > 0:
            con.close()
            return "Não é possível excluir colaborador com horas lançadas"

        cur.execute("DELETE FROM delegacoes WHERE colaborador_id=%s", (cid,))
        cur.execute("DELETE FROM atendimentos WHERE colaborador_id=%s", (cid,))
        cur.execute("DELETE FROM colaboradores WHERE id=%s", (cid,))
        con.commit()

    # -------------------------
    # LISTAGEM
    # -------------------------
    cur.execute("""
        SELECT
            c.id,
            c.nome,
            c.login,
            c.perfil,
            COALESCE(
                ARRAY_AGG(DISTINCT h.item_paint)
                FILTER (WHERE h.item_paint IS NOT NULL),
                '{}'
            ) AS projetos,
            COALESCE(SUM(h.duracao_minutos), 0) AS total_minutos
        FROM colaboradores c
        LEFT JOIN horas h ON h.colaborador_id = c.id
        GROUP BY c.id
        ORDER BY c.nome
    """)
    colaboradores = cur.fetchall()
    con.close()

    # -------------------------
    # HTML
    # -------------------------
    html = "<h3>Colaboradores</h3>"

    # ➕ NOVO (somente admin 21)
    if admin_master:
        html += """
        <details style="margin-bottom:15px;">
            <summary style="cursor:pointer;">➕ Novo Colaborador</summary>
            <form method="post">
                <input type="hidden" name="acao" value="novo">
                <input name="nome" placeholder="Nome" required>
                <input name="login" placeholder="Login" required>
                <input name="senha" type="password" placeholder="Senha" required>
                <select name="perfil">
                    <option value="comum">comum</option>
                    <option value="admin">admin</option>
                </select>
                <button class="btn">Cadastrar</button>
            </form>
        </details>
        """

    html += """
    <table>
        <tr>
            <th>Nome</th>
            <th>Login</th>
            <th>Perfil</th>
            <th>Projetos PAINT</th>
            <th>Total Horas</th>
            <th>Ações</th>
        </tr>
    """

    for c in colaboradores:
        hh = c['total_minutos'] // 60
        mm = c['total_minutos'] % 60
        total = f"{hh:02d}:{mm:02d}"
        projetos = ", ".join(c['projetos']) if c['projetos'] else "-"

        html += f"""
        <tr>
            <td><a href="/colaborador/{c['id']}">{c['nome']}</a></td>
            <td>{c['login']}</td>
            <td>{c['perfil']}</td>
            <td>{projetos}</td>
            <td>{total}</td>
            <td>
        """

        # ✏️ / 🗑 somente admin 21
        if admin_master:
            html += f"""
                <details style="display:inline-block;">
                    <summary style="cursor:pointer;">✏️</summary>
                    <form method="post">
                        <input type="hidden" name="acao" value="editar">
                        <input type="hidden" name="id" value="{c['id']}">
                        <input name="nome" value="{c['nome']}" required>
                        <input name="login" value="{c['login']}" required>
                        <input name="senha" type="password" placeholder="Nova senha">
                        <select name="perfil">
                            <option value="comum" {'selected' if c['perfil']=='comum' else ''}>comum</option>
                            <option value="admin" {'selected' if c['perfil']=='admin' else ''}>admin</option>
                        </select>
                        <button class="btn">Salvar</button>
                    </form>
                </details>

                <form method="post" style="display:inline;"
                      onsubmit="return confirm('Excluir colaborador?');">
                    <input type="hidden" name="acao" value="excluir">
                    <input type="hidden" name="id" value="{c['id']}">
                    <button class="btn" style="background:#c00;">🗑</button>
                </form>
            """
        else:
            html += "—"

        html += "</td></tr>"

    html += "</table>"

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', html),
        user=session['user'],
        perfil=session['perfil']
    )

# -------------------------
# Detalhes do Colaborador (admin)
# -------------------------
@app.route('/colaborador/<int:cid>')
def colaborador_detalhes(cid):
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()

    # -------------------------
    # Nome do colaborador
    # -------------------------
    cur.execute("SELECT nome FROM colaboradores WHERE id=%s", (cid,))
    col = cur.fetchone()
    if not col:
        con.close()
        return "Colaborador não encontrado"

    nome = col['nome']

    # -------------------------
    # Total por OS (agrupado)
    # -------------------------
    cur.execute("""
        SELECT
            os_codigo,
            item_paint,
            SUM(duracao_minutos) AS minutos
        FROM horas
        WHERE colaborador_id = %s
        GROUP BY os_codigo, item_paint
        ORDER BY item_paint, os_codigo
    """, (cid,))
    por_os = cur.fetchall()

    # -------------------------
    # Total por Item PAINT
    # -------------------------
    cur.execute("""
        SELECT
            item_paint,
            SUM(duracao_minutos) AS minutos
        FROM horas
        WHERE colaborador_id = %s
        GROUP BY item_paint
        ORDER BY item_paint
    """, (cid,))
    por_paint = cur.fetchall()

    con.close()

    # -------------------------
    # Helper
    # -------------------------
    def minutos_para_hhmm(minutos):
        minutos = int(minutos or 0)
        return f"{minutos//60:02d}:{minutos%60:02d}"

    # -------------------------
    # HTML
    # -------------------------
    html = f"<h3>Horas de {nome}</h3>"
    html += "<div style='display:flex; gap:40px; align-items:flex-start;'>"

    # ---- Tabela PAINT
    html += """
    <div style='width:45%;'>
        <h4>Total por Item PAINT</h4>
        <table>
            <tr><th>Item</th><th>Total (HH:MM)</th></tr>
    """
    for r in por_paint:
        html += f"""
        <tr>
            <td>{r['item_paint'] or '-'}</td>
            <td>{minutos_para_hhmm(r['minutos'])}</td>
        </tr>
        """
    html += "</table></div>"

    # ---- Tabela OS
    html += """
    <div style='width:50%;'>
        <h4>Total por O.S. (agrupado por Item PAINT)</h4>
        <table>
            <tr><th>OS</th><th>Item PAINT</th><th>Total (HH:MM)</th></tr>
    """
    for r in por_os:
        html += f"""
        <tr>
            <td>{r['os_codigo'] or '-'}</td>
            <td>{r['item_paint'] or '-'}</td>
            <td>{minutos_para_hhmm(r['minutos'])}</td>
        </tr>
        """
    html += "</table></div>"

    html += "</div>"
    html += "<br><a class='btn' href='/colaboradores'>Voltar</a>"

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        user=session['user'],
        perfil=session['perfil']
    )

from datetime import datetime

# -------------------------
# Editar Projeto PAINT
# -------------------------
@app.route('/projeto/edit/<int:id>', methods=['GET', 'POST'])
def editar_projeto(id):
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()

    cur.execute("SELECT * FROM projeto_paint WHERE id = %s", (id,))
    projeto = cur.fetchone()

    if not projeto:
        con.close()
        return "Projeto não encontrado", 404

    item_antigo = projeto["item_paint"]

    if request.method == 'POST':
        classificacao = request.form.get('classificacao')
        item_novo = request.form.get('item_paint')
        tipo = request.form.get('tipo_atividade')
        objeto = request.form.get('objeto')
        objetivo = request.form.get('objetivo')
        dt_ini = request.form.get('dt_ini') or None
        dt_fim = request.form.get('dt_fim') or None
        hh_atual = request.form.get('hh_atual') or 0
        obs = request.form.get('obs')

        try:
            # ---- atualiza projeto ----
            cur.execute("""
                UPDATE projeto_paint
                SET classificacao=%s, item_paint=%s, tipo_atividade=%s, objeto=%s,
                    objetivo_geral=%s, dt_ini=%s, dt_fim=%s, hh_atual=%s, obs=%s
                WHERE id=%s
            """, (classificacao, item_novo, tipo, objeto,
                  objetivo, dt_ini, dt_fim, hh_atual, obs, id))

            # ---- CASCADE MANUAL ----
            if item_antigo != item_novo:
                cur.execute(
                    "UPDATE os SET item_paint=%s WHERE item_paint=%s",
                    (item_novo, item_antigo)
                )
                cur.execute(
                    "UPDATE horas SET item_paint=%s WHERE item_paint=%s",
                    (item_novo, item_antigo)
                )

            con.commit()

        except Exception as e:
            con.rollback()
            con.close()
            return f"Erro ao atualizar projeto: {e}"

        con.close()
        return redirect('/paint')

    con.close()

    # ----- FORMULÁRIO HTML PRÉ-PREENCHIDO -----

    html = f"""
    <h3>Editar Projeto PAINT – {projeto['item_paint']}</h3>

    <form method='post'>
      <div>Classificação:
        <select name='classificacao'>
            <option value='Prioritário'  {"selected" if projeto["classificacao"] == "Prioritário" else ""}>Prioritário</option>
            <option value='Obrigatório'  {"selected" if projeto["classificacao"] == "Obrigatório" else ""}>Obrigatório</option>
            <option value='Complementar' {"selected" if projeto["classificacao"] == "Complementar" else ""}>Complementar</option>
            <option value='Novo'         {"selected" if projeto["classificacao"] == "Novo" else ""}>Novo</option>
        </select>
      </div>

      <div>Item PAINT:
        <input name='item_paint' value='{projeto["item_paint"]}' required>
      </div>

      <div>Tipo de Atividade:
        <input name='tipo_atividade' value='{projeto["tipo_atividade"] or ""}'>
      </div>

      <div>Objeto:
        <textarea name='objeto' rows='3'>{projeto["objeto"] or ""}</textarea>
      </div>

      <div>Objetivo Geral:
        <textarea name='objetivo' rows='3'>{projeto["objetivo_geral"] or ""}</textarea>
      </div>

      <div>Data Inicial:
        <input type='date' name='dt_ini' value='{projeto["dt_ini"] or ""}'>
      </div>

      <div>Data Final:
        <input type='date' name='dt_fim' value='{projeto["dt_fim"] or ""}'>
      </div>

      <div>HH Atual:
        <input type='number' name='hh_atual' value='{projeto["hh_atual"] or 0}'>
      </div>

      <div>Observações:
        <textarea name='obs' rows='4'>{projeto["obs"] or ""}</textarea>
      </div>

      <button class='btn'>Salvar alterações</button>
      <a class='btn' href='/paint'>Voltar</a>
    </form>
    """

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        user=session['user'], perfil=session['perfil']
    )

# -------------------------
# Projetos PAINT - list / add
# -------------------------
@app.route('/paint', methods=['GET', 'POST'])
def paint():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()

    # ---------------- SALVAR NOVO PROJETO ----------------
    if request.method == 'POST':
        classificacao = request.form.get('classificacao')
        item = request.form.get('item_paint')
        tipo = request.form.get('tipo_atividade')
        objeto = request.form.get('objeto')
        objetivo = request.form.get('objetivo')
        dt_ini = request.form.get('dt_ini') or None
        dt_fim = request.form.get('dt_fim') or None

        try:
            cur.execute("""
                INSERT INTO projeto_paint
                (classificacao, item_paint, tipo_atividade, objeto, objetivo_geral, dt_ini, dt_fim)
                VALUES (%s,%s,%s,%s,%s,%s,%s)
            """, (classificacao, item, tipo, objeto, objetivo, dt_ini, dt_fim))
            con.commit()
        except Exception:
            con.rollback()

    # ---------------- BUSCAR PROJETOS ----------------
    cur.execute("""
        SELECT *
        FROM projeto_paint
        ORDER BY item_paint
    """)
    projetos = cur.fetchall()

    # ---------------- SOMATÓRIO DE HORAS (UMA QUERY) ----------------
    cur.execute("""
        SELECT
            item_paint,
            SUM(
                (SPLIT_PART(duracao, ':', 1)::int * 60) +
                 SPLIT_PART(duracao, ':', 2)::int
            ) AS minutos
        FROM horas
        GROUP BY item_paint
    """)
    horas_rows = cur.fetchall()

    # mapa item_paint -> minutos
    mapa_horas = {
        r["item_paint"]: r["minutos"] or 0
        for r in horas_rows
    }

    con.close()

    # ---------------- HTML ----------------
    html = "<h3>Cadastrar Projeto PAINT</h3>"
    html += """
    <form method='post'>
      <div>Classificação:
        <select name='classificacao'>
          <option value="Obrigatório">Obrigatório</option>
          <option value="Prioritário">Prioritário</option>
          <option value="Complementar">Complementar</option>
          <option value="Novo">Novo</option>
        </select>
      </div>
      <div>Item PAINT (ex: O-1): <input name='item_paint' required></div>
      <div>Tipo de Atividade: <input name='tipo_atividade'></div>
      <div>Objeto: <input name='objeto'></div>
      <div>Objetivo Geral: <input name='objetivo'></div>
      <div>Data Inicial: <input type='date' name='dt_ini'></div>
      <div>Data Final: <input type='date' name='dt_fim'></div>
      <div><button class='btn'>Adicionar</button></div>
    </form>
    """

    # ---------------- IMPORTAÇÃO EM LOTE ----------------
    html += """
    <h3>Importar múltiplos Projetos PAINT</h3>
    <form method='post' action='/paint/import'>
        <p>Cole os dados abaixo (uma linha por projeto, separando colunas por TAB ou ;):</p>
        <textarea name='bulk_data' rows='15' style='width:100%'></textarea>
        <div><button class='btn'>Importar Projetos</button></div>
    </form>
    """

    # ---------------- LISTAGEM ----------------
    html += "<h4>Projetos cadastrados</h4>"
    html += """
    <input type="text" id="searchPaint" placeholder="Pesquisar projetos..."
           style="width:100%; padding:6px; margin:8px 0;">

    <script>
    document.getElementById("searchPaint").addEventListener("keyup", function() {
        let filter = this.value.toLowerCase();
        let rows = document.querySelectorAll("#tabelaPaint tbody tr");
        rows.forEach(row => {
            row.style.display = row.innerText.toLowerCase().includes(filter) ? "" : "none";
        });
    });
    </script>
    """

    html += """
    <div style="margin-bottom:10px;">
        <a class='btn btn-danger' href='/projeto/delete_all'
           onclick="return confirm('Deseja realmente excluir TODOS os Projetos PAINT?');">
           Excluir todos
        </a>
    </div>
    """

    html += """
    <table id="tabelaPaint">
      <tr>
        <th>Item</th>
        <th>Classif.</th>
        <th>Tipo</th>
        <th>Dt. Início</th>
        <th>Dt. Fim</th>
        <th>HH Atual</th>
        <th>HH Executada</th>
        <th>% Executado</th>
        <th>Ações</th>
      </tr>
    """

    for p in projetos:
        minutos = mapa_horas.get(p["item_paint"], 0)

        hh = minutos // 60
        mm = minutos % 60
        soma = f"{hh:02d}:{mm:02d}"

        if p["hh_atual"] and p["hh_atual"] > 0:
            total_prev = p["hh_atual"] * 60
            percentual = (minutos / total_prev) * 100
            percentual_fmt = f"{percentual:.2f}%"
        else:
            percentual_fmt = "0%"

        html += f"""
        <tr>
          <td>{p['item_paint']}</td>
          <td>{p['classificacao']}</td>
          <td>{p['tipo_atividade'] or ''}</td>
          <td>{fmt(p['dt_ini'])}</td>
          <td>{fmt(p['dt_fim'])}</td>
          <td>{p['hh_atual']}</td>
          <td>{soma}</td>
          <td>{percentual_fmt}</td>
          <td>
            <a class='btn' href='/projeto/edit/{p["id"]}'>Editar</a>
            <a class='btn btn-danger'
               href='/projeto/delete/{p["id"]}'
               onclick="return confirm('Excluir este projeto?');">
               Excluir
            </a>
          </td>
        </tr>
        """

    html += "</table>"

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        user=session['user'],
        perfil=session['perfil']
    )

from datetime import datetime

from datetime import datetime
from psycopg2 import IntegrityError

@app.route('/paint/import', methods=['POST'])
def paint_import():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    data = request.form.get('bulk_data')
    if not data:
        return "Nenhum dado fornecido"

    con = get_db()
    cur = con.cursor()

    linhas = data.strip().splitlines()
    inseridos = 0
    ignorados = 0

    def conv_data(d):
        d = d.strip()
        if not d or d == "***":
            return None
        try:
            return datetime.strptime(d, "%d/%m/%Y").date()
        except:
            return None

    for i, linha in enumerate(linhas):
        linha = linha.strip()
        if not linha:
            continue

        # ignora cabeçalho
        if i == 0 and linha.lower().startswith("classificação"):
            continue

        # Google Sheets → TAB
        cols = linha.split('\t')

        if len(cols) < 6:
            ignorados += 1
            continue

        classificacao = cols[0].strip()
        item_paint   = cols[1].strip()
        tipo         = cols[2].strip()
        objeto       = cols[3].strip()
        objetivo     = cols[4].strip()
        dt_ini       = conv_data(cols[5])

        dt_fim = conv_data(cols[6]) if len(cols) > 6 else None

        # HH atual
        hh_atual = 0
        if len(cols) > 7 and cols[7].strip():
            try:
                hh_atual = int(float(cols[7].replace(",", ".")))
            except:
                hh_atual = 0

        if not item_paint:
            ignorados += 1
            continue

        try:
            cur.execute("""
                INSERT INTO projeto_paint
                (classificacao, item_paint, tipo_atividade, objeto,
                 objetivo_geral, dt_ini, dt_fim, hh_atual)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                classificacao,
                item_paint,
                tipo,
                objeto,
                objetivo,
                dt_ini,
                dt_fim,
                hh_atual
            ))
            inseridos += 1

        except IntegrityError:
            con.rollback()
            ignorados += 1
            continue

    con.commit()
    con.close()

    return f"""
    <h3>Importação concluída</h3>
    <p>✅ Inseridos: <b>{inseridos}</b></p>
    <p>⚠️ Ignorados (duplicados ou inválidos): <b>{ignorados}</b></p>
    <a href="/paint">Voltar</a>
    """

@app.route('/projeto/delete/<int:id>')
def projeto_delete(id):
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()
    cur.execute("DELETE FROM projeto_paint WHERE id=%s", (id,))
    con.commit()
    con.close()
    return redirect('/paint')


@app.route('/projeto/delete_all')
def delete_all_projetos():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()
    cur.execute("DELETE FROM projeto_paint")
    con.commit()
    con.close()
    return redirect('/paint')

# -------------------------
# OS - list / add
# -------------------------
@app.route('/os', methods=['GET', 'POST'])
def os_page():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()

    # Carrega colaboradores
    cur.execute('SELECT nome FROM colaboradores ORDER BY nome')
    colabs = [r['nome'] for r in cur.fetchall()]

    if request.method == 'POST':
        codigo = request.form.get('codigo')
        item = request.form.get('item_paint')
        resumo = request.form.get('resumo')
        unidade = ", ".join(request.form.getlist("unidade"))
        supervisao = ", ".join(request.form.getlist('supervisao'))
        coordenacao = ", ".join(request.form.getlist('coordenacao'))
        equipe = ", ".join(request.form.getlist('equipe'))
        observacao = request.form.get('observacao')
        status = request.form.get('status')

        plan = 1 if request.form.get('plan') == 'on' else 0
        exec_ = 1 if request.form.get('exec') == 'on' else 0
        rp = 1 if request.form.get('rp') == 'on' else 0
        rf = 1 if request.form.get('rf') == 'on' else 0

        dt_inicio = request.form.get("dt_inicio") or None
        dt_previsao_fim = request.form.get("dt_previsao_fim") or None
        dt_conclusao = request.form.get("dt_conclusao") or None

        try:
            cur.execute(
                '''INSERT INTO os
                (codigo,item_paint,resumo,unidade,supervisao,coordenacao,equipe,
                 observacao,status,plan,exec,rp,rf,dt_inicio,dt_previsao_fim,dt_conclusao)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                (codigo, item, resumo, unidade, supervisao, coordenacao, equipe,
                 observacao, status, plan, exec_, rp, rf,
                 dt_inicio, dt_previsao_fim, dt_conclusao)
            )
            con.commit()
        except IntegrityError:
            con.rollback()

    # Lista OS
    cur.execute('SELECT * FROM os ORDER BY codigo')
    rows = cur.fetchall()

    # Lista itens PAINT
    cur.execute('SELECT item_paint FROM projeto_paint ORDER BY item_paint')
    items = [r['item_paint'] for r in cur.fetchall()]

    con.close()

    html = '<h3>Cadastrar O.S</h3>'
    html += "<form method='post'>"
    html += "<div>Código (ex: OS-001): <input name='codigo' required></div>"

    html += "<div>Item PAINT: <select name='item_paint'>"
    for it in items:
        html += f"<option value='{it}'>{it}</option>"
    html += "</select></div>"

    html += "<div>Resumo: <input name='resumo' style='width:300px'></div>"

    html += """
    <div>
        Unidade:
        <select name='unidade' multiple size='5'>
            <option value='DAC'>DAC</option>
            <option value='DIRAE'>DIRAE</option>
            <option value='DMAD'>DMAD</option>
            <option value='DOSE'>DOSE</option>
            <option value='DACGR'>DACGR</option>
        </select>
    </div>
    """

    html += "<div>Supervisão:<br><select name='supervisao' multiple size='6' style='width:260px'>"
    for c in colabs:
        html += f"<option value='{c}'>{c}</option>"
    html += "</select></div>"

    html += "<div>Coordenação:<br><select name='coordenacao' multiple size='6' style='width:260px'>"
    for c in colabs:
        html += f"<option value='{c}'>{c}</option>"
    html += "</select></div>"

    html += "<div>Equipe:<br><select name='equipe' multiple size='7' style='width:260px'>"
    for c in colabs:
        html += f"<option value='{c}'>{c}</option>"
    html += "</select></div>"

    html += "<div>Observação: <input name='observacao'></div>"
    html += "<div>Status: <select name='status'><option>Andamento</option><option>RP-Syria</option><option>RP-MariaCristina</option><option>Concluido</option></select></div>"

    html += "<div>Flags: \
        <label><input type='checkbox' name='plan'> PLAN</label> \
        <label><input type='checkbox' name='exec'> EXEC</label> \
        <label><input type='checkbox' name='rp'> RP</label> \
        <label><input type='checkbox' name='rf'> RF</label></div>"

    html += "<div>Data início: <input type='date' name='dt_inicio'></div>"
    html += "<div>Previsão fim: <input type='date' name='dt_previsao_fim'></div>"
    html += "<div>Data conclusão: <input type='date' name='dt_conclusao'></div>"

    html += "<div><button class='btn'>Adicionar OS</button></div>"
    html += "</form>"

    # Pesquisa
    html += """
    <div style="margin: 15px 0;">
        <input type="text" id="searchInput" placeholder="Pesquisar..."
               style="padding:8px;width:100%;font-size:16px;">
    </div>

    <script>
    document.addEventListener("DOMContentLoaded", function() {
        const input = document.getElementById("searchInput");

        input.addEventListener("keyup", function() {
            let filter = input.value.toLowerCase();
            let rows = document.querySelectorAll("#tabelaOS tbody tr");

            rows.forEach(row => {
                let text = row.innerText.toLowerCase();
                row.style.display = text.includes(filter) ? "" : "none";
            });
        });
    });
    </script>
    """

    html += """
    <h4>O.S cadastradas</h4>
    
    <div style="margin-bottom:15px; display:flex; gap:10px;">
        <a class='btn' href='/os/import'
           style="background:#2563eb; color:white; padding:6px 12px; border-radius:6px; text-decoration:none;">
           ⬆ Importar
        </a>
    
        <a class='btn btn-danger' href='/os/delete_all'
           style="background:#dc2626; color:white; padding:6px 12px; border-radius:6px; text-decoration:none;"
           onclick="return confirm('⚠ Deseja realmente EXCLUIR TODAS as O.S? Essa ação não pode ser desfeita!');">
           🗑 Excluir Todas
        </a>
    </div>
    """

    html += """
    <table id="tabelaOS">
    <thead>
    <tr>
        <th>Código</th>
        <th>Item PAINT</th>
        <th>Resumo</th>
        <th>Status</th>
        <th>Início</th>
        <th>Prev. Fim</th>
        <th>Prazo</th>
        <th>Restante</th>
        <th>PLAN</th>
        <th>EXEC</th>
        <th>RP</th>
        <th>RF</th>
        <th>Ações</th>
    </tr>
    </thead>
    <tbody>
    """

    for r in rows:
        prazo, restante = calcular_prazo(r['dt_inicio'], r['dt_previsao_fim'],r['dt_conclusao'])
        html += f"""
        <tr>
            <td>{r['codigo']}</td>
            <td>{r['item_paint']}</td>
            <td>{r['resumo']}</td>
            <td>{r['status']}</td>
            <td>{fmt(r['dt_inicio'])}</td>
            <td>{fmt(r['dt_previsao_fim'])}</td>
            <td>{prazo}</td>
            <td>{restante}</td>
            <td>{"<span style='color:#2563eb;font-size:18px;'>●</span>" if r['plan'] else "<span style='color:#dc2626;font-size:18px;'>●</span>"}</td>
            <td>{"<span style='color:#2563eb;font-size:18px;'>●</span>" if r['exec'] else "<span style='color:#dc2626;font-size:18px;'>●</span>"}</td>
            <td>{"<span style='color:#2563eb;font-size:18px;'>●</span>" if r['rp'] else "<span style='color:#dc2626;font-size:18px;'>●</span>"}</td>
            <td>{"<span style='color:#2563eb;font-size:18px;'>●</span>" if r['rf'] else "<span style='color:#dc2626;font-size:18px;'>●</span>"}</td>
            <td>
                <a class='btn' href='/os/view/{r["id"]}'>Ver</a>
                <a class='btn' href='/os/edit/{r["id"]}'>Editar</a>
                <a class='btn btn-danger' href='/os/delete/{r["id"]}'
                   onclick="return confirm('Deseja realmente excluir esta O.S?');">
                   Excluir
                </a>
            </td>
        </tr>
        """

    html += "</tbody></table>"

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', html),
        user=session['user'],
        perfil=session['perfil'],
        fmt=fmt
    )

@app.route('/os/gestao')
def os_gestao():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()

    cur.execute("SELECT * FROM os ORDER BY codigo")
    rows = cur.fetchall()

    con.close()

    def fmt_data(d):
        if not d:
            return '-'
        if isinstance(d, str):
            try:
                d = datetime.fromisoformat(d)
            except:
                return d
        return d.strftime('%d/%m/%Y')

    def pct(v):
        v = int(v or 0)
        if v == 100:
            return f"<span class='pct-ok'>🏁 {v}%</span>"
        return f"{v}%"

    html = """
    <style>
    .titulo-page {
        text-align:center;
        font-size:28px;
        font-weight:bold;
        margin:20px 0;
        color:#2c5aa0;
    }

    .filtro {
        margin-bottom:20px;
    }

    .filtro input {
        width:100%;
        padding:10px;
        font-size:16px;
        border-radius:8px;
        border:1px solid #ccc;
    }

    .linha {
        display:grid;
        grid-template-columns: 1fr 2fr 1fr 2fr 1fr 0.7fr 0.7fr 0.7fr 0.7fr 0.5fr 0.5fr;
        gap:10px;
        align-items:center;
        border:2px solid #2c5aa0;
        border-radius:12px;
        padding:10px;
        margin-bottom:10px;
        background:#eef3fb;
        font-size:14px;
    }

    .header {
        font-weight:bold;
        background:#dbe7ff;
    }

    .cell {
        border-right:2px solid #2c5aa0;
        padding-right:8px;
    }

    .cell:last-child {
        border-right:none;
    }

    .icon-btn {
        display:flex;
        justify-content:center;
        align-items:center;
        width:34px;
        height:34px;
        border-radius:50%;
        text-decoration:none;
        font-size:16px;
        font-weight:bold;
        transition:0.2s;
    }

    .icon-view {
        background:#dbeafe;
        color:#1d4ed8;
    }
    
    .icon-view:hover {
        background:#bfdbfe;
    }
    
    .icon-edit {
        background:#fef3c7;
        color:#b45309;
    }
    
    .icon-edit:hover {
        background:#fde68a;
    }

    .pct-ok {
        font-weight: bold;
        color: #15803d;
        background: #dcfce7;
        padding: 2px 6px;
        border-radius: 6px;
    }
    </style>

    <div class="titulo-page">
        Controle das Ordens de Serviço
    </div>

    <div class="filtro">
        <input type="text" id="searchInput" placeholder="Filtrar...">
    </div>

    <div class="linha header">
        <div class="cell">OS</div>
        <div class="cell">Descrição</div>
        <div class="cell">Diretoria</div>
        <div class="cell">Equipe</div>
        <div class="cell">Prazo</div>
        <div class="cell">Planej.</div>
        <div class="cell">Exec.</div>
        <div class="cell">RP</div>
        <div class="cell">RF</div>
        <div>Ver</div>
        <div>Editar</div>
    </div>
    """

    for r in rows:
    
        data_fim_prazo = (
            r['dt_previsao_fim']
            if r['dt_previsao_fim']
            else r['rf_dt_envio_sup']
        )
    
        html += f"""
        <div class="linha row">
            <div class="cell">{r['codigo']}</div>
            <div class="cell">{r['resumo'] or ''}</div>
            <div class="cell">{r['unidade'] or ''}</div>
            <div class="cell">{r['equipe'] or ''}</div>
            <div class="cell">{fmt_data(data_fim_prazo)}</div>
            <div class="cell">{pct(r.get('plan0100'))}</div>
            <div class="cell">{pct(r.get('exec0100'))}</div>
            <div class="cell">{pct(r.get('rp0100'))}</div>
            <div class="cell">{pct(r.get('rf0100'))}</div>
            <a href="/os/view/{r['id']}" class="icon-btn icon-view">ℹ</a>
            <a href="/os/edit/{r['id']}" class="icon-btn icon-edit">✏</a>
        </div>
        """

    html += """
    <script>
    document.getElementById("searchInput").addEventListener("keyup", function() {
        let filter = this.value.toLowerCase();
        let rows = document.querySelectorAll(".row");

        rows.forEach(row => {
            let text = row.innerText.toLowerCase();
            row.style.display = text.includes(filter) ? "" : "none";
        });
    });
    </script>
    """

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', html),
        user=session['user'],
        perfil=session['perfil']
    )

@app.route('/os/rh')
def os_rh():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'
        
    def fmt_horas(mins):
        if not mins:
            return "00:00"
        h = mins // 60
        m = mins % 60
        return f"{h:02d}:{m:02d}"

    con = get_db()
    cur = con.cursor()

    # JOIN entre OS e status por usuário
    cur.execute("""
        SELECT 
            c.nome AS colaborador,
            o.codigo AS os_codigo,
            o.resumo,
            s.status,
            s.observacao,
            COALESCE(SUM(h.duracao_minutos),0) AS total_min
        FROM os o
        
        JOIN colaboradores c ON 
            o.equipe ILIKE '%' || c.nome || '%' OR
            o.coordenacao ILIKE '%' || c.nome || '%' OR
            o.supervisao ILIKE '%' || c.nome || '%'
        
        LEFT JOIN os_status_user s
            ON s.os_codigo = o.codigo
            AND s.colaborador = c.nome
        
        LEFT JOIN horas h
            ON h.os_codigo = o.codigo
            AND h.colaborador_id = c.id
        
        GROUP BY c.nome, o.codigo, o.resumo, s.status, s.observacao
        ORDER BY o.codigo, c.nome
    """)

    rows = cur.fetchall()
    con.close()

    html = """
    <style>
    .titulo-page {
        text-align:center;
        font-size:28px;
        font-weight:bold;
        margin:20px 0;
        color:#2c5aa0;
    }

    .filtro {
        margin-bottom:20px;
    }

    .filtro input {
        width:100%;
        padding:10px;
        font-size:16px;
        border-radius:8px;
        border:1px solid #ccc;
    }

    .linha {
        display:grid;
        grid-template-columns: 1.2fr 1fr 2fr 1.2fr 3fr 1fr;
        gap:10px;
        align-items:center;
        border:2px solid #2c5aa0;
        border-radius:12px;
        padding:10px;
        margin-bottom:10px;
        background:#eef3fb;
        font-size:14px;
    }

    .header {
        font-weight:bold;
        background:#dbe7ff;
    }

    .cell {
        border-right:2px solid #2c5aa0;
        padding-right:8px;
    }

    .cell:last-child {
        border-right:none;
    }

    .badge {
        padding:4px 8px;
        border-radius:8px;
        font-size:12px;
        color:white;
        font-weight:bold;
        display:inline-block;
    }

    .st-nao { background:#c4083d; }
    .st-and { background:#3498db; }
    .st-pausado { background:#e67e22; }
    .st-aguard { background:#9b59b6; }
    .st-ok { background:#27ae60; }
    </style>

    <div class="titulo-page">
        Controle de Pessoal das Ordens de Serviço
    </div>

    <div class="filtro">
        <input type="text" id="searchInput" placeholder="Filtrar...">
    </div>

    <div class="linha header">
        <div class="cell">Servidor</div>
        <div class="cell">OS</div>
        <div class="cell">Descrição</div>
        <div class="cell">Status</div>
        <div>Observação</div>
        <div>Total Horas</div>
    </div>
    """

    def badge_class(s):
        return {
            "Não Iniciado": "st-nao",
            "Em Andamento": "st-and",
            "Pausado": "st-pausado",
            "Aguardando Servidor": "st-aguard",
            "Concluído": "st-ok"
        }.get(s, "")

    for r in rows:
        html += f"""
        <div class="linha row">
            <div class="cell">{r['colaborador']}</div>
            <div class="cell">{r['os_codigo']}</div>
            <div class="cell">{r['resumo'] or ''}</div>
            <div class="cell">
                <span class="badge {badge_class(r['status'])}">
                    {r['status'] or '-'}
                </span>
            </div>
            <div>{r['observacao'] or ''}</div>
            <div><b>{fmt_horas(r['total_min'])}</b></div>
        </div>
        """

    html += """
    <script>
    document.getElementById("searchInput").addEventListener("keyup", function() {
        let filter = this.value.toLowerCase();
        let rows = document.querySelectorAll(".row");

        rows.forEach(row => {
            let text = row.innerText.toLowerCase();
            row.style.display = text.includes(filter) ? "" : "none";
        });
    });
    </script>
    """

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', html),
        user=session['user'],
        perfil=session['perfil']
    )

@app.route('/os/delete/<int:id>')
def os_delete(id):
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()
    cur.execute("DELETE FROM os WHERE id=%s", (id,))
    con.commit()
    con.close()
    return redirect('/os')

@app.route('/os/delete_all')
def os_delete_all():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    con = get_db()
    cur = con.cursor()
    cur.execute("DELETE FROM os")  # apaga todos os registros
    con.commit()
    con.close()
    return redirect('/os')


from datetime import datetime
from flask import request

@app.route('/os/view/<int:id>')
def os_view(id):
    import html as html_lib
    if 'user' not in session:
        return redirect('/')
        
    user = session['user']
    perfil = session['perfil']

    con = get_db()
    try:
        cur = con.cursor()

        # verifica se é participante da OS
        cur.execute("""
            SELECT 1
            FROM os
            WHERE id = %s
              AND (
                equipe ILIKE %s OR
                coordenacao ILIKE %s OR
                supervisao ILIKE %s
              )
        """, (id, f"%{user}%", f"%{user}%", f"%{user}%"))
        
        participa = cur.fetchone()
        
        # regra de acesso
        if perfil != 'admin' and not participa:
            con.close()
            return 'Acesso negado'
    
        # OS
        cur.execute("SELECT * FROM os WHERE id=%s", (id,))
        os = cur.fetchone()
    
        if not os:
            con.close()
            return "O.S não encontrada"
    
        # ---------------- FILTROS ----------------
        modo = request.args.get('modo', 'recentes')  # recentes | todos | mes
        mes = request.args.get('mes')
        ano = datetime.now().year
    
        # ---------------- QUERY DINÂMICA ----------------
        sql = """
            SELECT h.data, h.duracao_minutos, h.atividade, h.observacoes, c.nome as colaborador
            FROM horas h
            JOIN colaboradores c ON c.id = h.colaborador_id
            WHERE h.os_codigo = %s
            AND (
                h.observacoes IS NULL
                OR h.observacoes NOT ILIKE 'Lançamento automático%%'
            )
        """
        params = [os['codigo']]
    
        if modo == 'mes' and mes:
            sql += " AND EXTRACT(MONTH FROM h.data) = %s AND EXTRACT(YEAR FROM h.data) = %s"
            params += [mes, ano]
    
        sql += " ORDER BY h.data DESC, h.id DESC"
    
        if modo == 'todos':
            sql += " LIMIT 1000"  # proteção
        elif modo == 'recentes':
            sql += " LIMIT 100"
    
        cur.execute(sql, tuple(params))
        horas = cur.fetchall()
    
        # HORAS POR COLABORADOR
        cur.execute("""
            SELECT 
                c.nome as colaborador,
                SUM(h.duracao_minutos) as minutos
            FROM horas h
            JOIN colaboradores c ON c.id = h.colaborador_id
            WHERE h.os_codigo = %s
            GROUP BY c.nome
            ORDER BY minutos DESC
        """, (os['codigo'],))
        
        horas_colab = cur.fetchall()
        total_min = sum([hc['minutos'] or 0 for hc in horas_colab])
    
        cur.execute("""
            SELECT status,
                   COUNT(*) as qtd,
                   STRING_AGG(colaborador, ', ') as nomes
            FROM os_status_user
            WHERE os_codigo = %s
            GROUP BY status
        """, (os['codigo'],))
        
        status_data = cur.fetchall()
        labels = [s['status'] or 'Sem status' for s in status_data]
        values = [s['qtd'] for s in status_data]
        nomes = [s['nomes'] for s in status_data]
    finally:
        con.close()

    # ---------------- HELPERS ----------------
    def fmt_data(d):
        return d.strftime('%d/%m/%Y') if d else ''

    def fmt_horas(mins):
        if not mins:
            return "00:00"
        return f"{mins//60:02d}:{mins%60:02d}"

    def tipo_label(t):
        if not t:
            return ''
        return t.replace("1. ", "").replace("2. ", "").replace("3. ", "").replace("4. ", "")

    def active(cond):
        return "style='background:#2c5aa0;color:white;'" if cond else ""

    # ---------------- HTML ----------------
    html = f"""
    <style>
    .card {{
        border:2px solid #2c5aa0;
        border-radius:15px;
        padding:20px;
        margin-bottom:20px;
        background:#eef3fb;
    }}
    .titulo {{
        font-size:22px;
        font-weight:bold;
        display:flex;
        align-items:center;
        gap:10px;
        margin-bottom:10px;
        color:#2c5aa0;
    }}
    table {{
        width:100%;
        border-collapse:collapse;
        margin-top:10px;
    }}
    th {{
        background:#2c5aa0;
        color:white;
        padding:8px;
        text-align:left;
    }}
    td {{
        padding:8px;
        border-bottom:1px solid #ccc;
    }}
    .filtros {{
        display:flex;
        gap:8px;
        flex-wrap:wrap;
        margin-bottom:10px;
    }}
    .btn {{
        padding:5px 10px;
        border:1px solid #2c5aa0;
        border-radius:6px;
        text-decoration:none;
        font-weight:bold;
        color:#2c5aa0;
    }}
    </style>

    <div class="titulo">
        📄 Ordem de Serviço nº {os['codigo']}
    </div>

    <div class="card">
        <div class="titulo">🕒 Histórico de Lançamentos</div>

        <div class="filtros">
            <a class="btn" {active(modo=='recentes')} href="/os/view/{os['id']}?modo=recentes">Recentes</a>
            <a class="btn" {active(modo=='todos')} href="/os/view/{os['id']}?modo=todos">Todos</a>
    """

    meses = [
        ("01","Jan"),("02","Fev"),("03","Mar"),("04","Abr"),
        ("05","Mai"),("06","Jun"),("07","Jul"),("08","Ago"),
        ("09","Set"),("10","Out"),("11","Nov"),("12","Dez")
    ]

    for m, nome in meses:
        html += f"""
        <a class="btn" {active(modo=='mes' and mes==m)}
           href="/os/view/{os['id']}?modo=mes&mes={m}">
           {nome}
        </a>
        """

    html += """
        </div>

        <table>
            <tr>
                <th>Servidor</th>
                <th>Data</th>
                <th>Duração</th>
                <th>Tipo</th>
                <th>Observação</th>
            </tr>
    """

    for h in horas:
        obs_raw = h["observacoes"] or ""
    
        obs_full = html_lib.escape(obs_raw)
    
        obs_short = obs_raw.strip()
        if len(obs_short) > 120:
            obs_short = obs_short[:120] + "..."
        obs_short = html_lib.escape(obs_short)

        html += f"""
        <tr>
            <td>{h['colaborador']}</td>
            <td>{fmt_data(h['data'])}</td>
            <td>{fmt_horas(h['duracao_minutos'])}</td>
            <td>{tipo_label(h['atividade'])}</td>
            <td title="{obs_full}">{obs_short}</td>
        </tr>
        """

    html += """
        </table>
    </div>
    """

    html += """
    <div class="card">
        <div class="titulo">👥 Horas por Colaborador</div>
    
        <table>
            <tr>
                <th>Servidor</th>
                <th>Horas</th>
            </tr>
    """

    for hc in horas_colab:
        html += f"""
        <tr>
            <td>{hc['colaborador']}</td>
            <td>{fmt_horas(hc['minutos'])}</td>
        </tr>
        """
    
    # TOTAL FORA DO LOOP
    html += f"""
    <tr style="font-weight:bold; background:#f0f0f0;">
        <td>TOTAL GERAL</td>
        <td>{fmt_horas(total_min)}</td>
    </tr>
    """
    html += """
        </table>
    </div>
    """
    if status_data:
        html += """
        <div class="card" style="max-width:500px; margin:auto;">
            <div class="titulo">📊 Status dos Colaboradores</div>
            <canvas id="graficoStatus" style="max-height:300px;"></canvas>
        </div>
        
        <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
        
        <script>
        const ctx = document.getElementById('graficoStatus');
        
        if (ctx) {{
            const data = {{
                labels: {labels},
                datasets: [{{
                    data: {values}
                }}]
            }};
        
            const nomes = {nomes};
        
            new Chart(ctx, {{
                type: 'pie',
                data: data,
                options: {{
                    responsive: true,
                    maintainAspectRatio: false,
                    plugins: {{
                        tooltip: {{
                            callbacks: {{
                                label: function(context) {{
                                    let i = context.dataIndex;
                                    let total = context.dataset.data.reduce((a,b)=>a+b,0);
                                    let val = context.dataset.data[i];
                                    let perc = ((val/total)*100).toFixed(1);
    
                                    return context.label + ": " + val + " (" + perc + "%)\\n" + nomes[i];
                                }}
                            }}
                        }}
                    }}
                }}
            }});
        }}
        </script>
        """.format(
            labels=labels,
            values=values,
            nomes=nomes
        )

    return render_template_string(
        BASE.replace('{% block content %}{% endblock %}', html),
        user=session['user'],
        perfil=session['perfil']
    )
    
@app.route('/os/edit/<int:id>', methods=['GET', 'POST'])
def os_edit(id):
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return 'Acesso negado'

    def to_int(v):
        try:
            return int(v)
        except:
            return 0

    def fmt_date_input(d):
        if not d:
            return ''
        if isinstance(d, str):
            return d[:10]  # já vem como 'YYYY-MM-DD' ou 'YYYY-MM-DD HH:MM:SS'
        return d.strftime('%Y-%m-%d')
    
    def fmt_horas(mins):
        return f"{mins//60:02d}:{mins%60:02d}"

    def checked(v):
        return 'checked' if str(v) == '1' else ''

    con = get_db()
    cur = con.cursor()

    cur.execute("SELECT * FROM os WHERE id=%s", (id,))
    os = cur.fetchone()

    if not os:
        con.close()
        return "O.S não encontrada"

    codigo_antigo = os["codigo"]

    # carregar dados auxiliares (igual ao seu código)
    cur.execute('SELECT nome FROM colaboradores ORDER BY nome')
    colabs = [r['nome'] for r in cur.fetchall()]

    cur.execute('SELECT item_paint FROM projeto_paint ORDER BY item_paint')
    items = [r['item_paint'] for r in cur.fetchall()]

    cur.execute("""
        SELECT
            atividade,
            SUM(duracao_minutos) AS minutos
        FROM horas
        WHERE os_codigo = %s
        GROUP BY atividade
    """, (os["codigo"],))

    horas_map = {r["atividade"]: r["minutos"] or 0 for r in cur.fetchall()}
    
    horas_plan = horas_map.get("1. Planejamento", 0)
    horas_exec = horas_map.get("2. Execução", 0)
    horas_rp   = horas_map.get("3. Relatório", 0)
    horas_rf   = horas_map.get("4. Relatório Final", 0)
    
    total_horas = horas_plan + horas_exec + horas_rp + horas_rf

    h_plan = fmt_horas(horas_plan)
    h_exec = fmt_horas(horas_exec)
    h_rp   = fmt_horas(horas_rp)
    h_rf   = fmt_horas(horas_rf)
    h_total = fmt_horas(total_horas)
    
    media_percentual = int((
        (os.get("plan0100") or 0) +
        (os.get("exec0100") or 0) +
        (os.get("rp0100") or 0) +
        (os.get("rf0100") or 0)
    ) / 4)

    if request.method == 'POST':
        codigo_novo = request.form.get('codigo')
        item = request.form.get('item_paint')
        resumo = request.form.get('resumo') or ""
        unidade = ", ".join(request.form.getlist("unidade"))
        supervisao = ", ".join(request.form.getlist('supervisao'))
        coordenacao = ", ".join(request.form.getlist('coordenacao'))
        equipe = ", ".join(request.form.getlist('equipe'))
        observacao = request.form.get('observacao')
        status = request.form.get('status')
        monit = request.form.get('monit') or None
        plan = 1 if request.form.get('plan') else 0
        exec_ = 1 if request.form.get('exec') else 0
        rp = 1 if request.form.get('rp') else 0
        rf = 1 if request.form.get('rf') else 0
        dt_inicio = request.form.get("dt_inicio") or None
        dt_previsao_fim = request.form.get("dt_previsao_fim") or None
        dt_conc = request.form.get('dt_conclusao') or None
        keys = request.form.get("keys")
        uo = ", ".join(request.form.getlist("uo"))
        
        plan0100 = to_int(request.form.get("plan0100"))
        exec0100 = to_int(request.form.get("exec0100"))
        rp0100   = to_int(request.form.get("rp0100"))
        rf0100   = to_int(request.form.get("rf0100"))
        
        rp_dt_envio_ua  = request.form.get("rp_dt_envio_ua") or None
        rf_dt_envio_sup = request.form.get("rf_dt_envio_sup") or None
        rf_dt_envio_ua  = request.form.get("rf_dt_envio_ua") or None

        try:
            # ---- atualiza OS ----
            cur.execute("""
                UPDATE os SET 
                    codigo=%s, item_paint=%s, resumo=%s, unidade=%s, supervisao=%s, 
                    coordenacao=%s, equipe=%s, observacao=%s, status=%s, 
                    plan=%s, exec=%s, rp=%s, rf=%s,
                    dt_inicio=%s, dt_previsao_fim=%s, dt_conclusao=%s,
            
                    keys=%s, uo=%s,
                    plan0100=%s, exec0100=%s, rp0100=%s, rf0100=%s,
                    rp_dt_envio_ua=%s,
                    rf_dt_envio_sup=%s, rf_dt_envio_ua=%s, monit=%s
            
                WHERE id=%s
            """, (
                codigo_novo, item, resumo, unidade, supervisao,
                coordenacao, equipe, observacao, status,
                plan, exec_, rp, rf,
                dt_inicio, dt_previsao_fim, dt_conc,
            
                keys, uo,
                plan0100, exec0100, rp0100, rf0100,
                rp_dt_envio_ua,
                rf_dt_envio_sup, rf_dt_envio_ua,
                monit,
                id
            ))

            # ---- se OS foi concluída, concluir status de todos usuários ----
            if status == "Concluido":
                cur.execute("""
                    UPDATE os_status_user
                    SET 
                        status = 'Concluído',
                        updated_at = now()
                    WHERE os_codigo = %s
                """, (codigo_novo,))

            # ---- CASCADE MANUAL ----
            if codigo_antigo != codigo_novo:
                cur.execute(
                    "UPDATE horas SET os_codigo=%s WHERE os_codigo=%s",
                    (codigo_novo, codigo_antigo)
                )
                cur.execute(
                    "UPDATE delegacoes SET os_codigo=%s WHERE os_codigo=%s",
                    (codigo_novo, codigo_antigo)
                )

            con.commit()

        except Exception as e:
            con.rollback()
            con.close()
            return f"Erro ao atualizar O.S: {e}"

        con.close()
        return redirect('/os/gestao')

    con.close()

    # ---------------- CARREGAR DADOS ATUAIS ----------------
    unidade_atual = (os['unidade'] or "").split(", ")
    supervisao_atual = (os['supervisao'] or "").split(", ")
    coordenacao_atual = (os['coordenacao'] or "").split(", ")
    equipe_atual = (os['equipe'] or "").split(", ")

    resumo_atual = os['resumo'] if 'resumo' in os.keys() else ""
    
    # variaveis data input
    dt_inicio_val = fmt_date_input(os.get('dt_inicio'))
    dt_prev_val   = fmt_date_input(os.get('dt_previsao_fim'))
    dt_conc_val   = fmt_date_input(os.get('dt_conclusao'))
    
    rp_ua  = fmt_date_input(os.get('rp_dt_envio_ua'))
    rf_sup = fmt_date_input(os.get('rf_dt_envio_sup'))
    rf_ua  = fmt_date_input(os.get('rf_dt_envio_ua'))

    # ---------------- FORM HTML ----------------
    html = f"""
    <style>
    .card {{
        border:1px solid #cbd5e1;
        border-radius:10px;
        padding:15px;
        margin-bottom:15px;
        background:#f8fafc;
    }}
    .titulo {{
        font-weight:bold;
        font-size:16px;
        margin-bottom:10px;
        display:flex;
        align-items:center;
        gap:8px;
    }}
    .grid {{
        display:grid;
        grid-template-columns: repeat(auto-fit, minmax(220px,1fr));
        gap:10px;
    }}
    .badge {{
        background:#e2e8f0;
        padding:5px 8px;
        border-radius:6px;
        font-weight:bold;
    }}
    .box_horas {{
        background:#1e293b;
        color:white;
        padding:6px 10px;
        border-radius:6px;
        font-weight:bold;
        display:inline-block;
    }}
    input, select {{
        padding:6px;
        border-radius:6px;
        border:1px solid #cbd5e1;
        width:100%;
    }}
    </style>
    
    <h2 style="display:flex;align-items:center;gap:10px;">
        📄 <span>Ordem de Serviço nº {os['codigo']}</span>
    </h2>
    
    <form method='post'>
    
    <div class="card">
    <div class="titulo">📌 Dados Gerais</div>
    
    <div class="grid">
        <div>Código:<br><input name='codigo' value='{os['codigo']}'></div>
    
        <div>Item PAINT:<br>
            <select name='item_paint'>
    """
    
    for it in items:
        sel = "selected" if it == os['item_paint'] else ""
        html += f"<option value='{it}' {sel}>{it}</option>"
    
    html += f"""
            </select>
        </div>
    
        <div>Resumo:<br>
            <input name='resumo' value='{resumo_atual}'>
        </div>
    
        <div>Status:<br>
            <select name='status'>
                <option {'selected' if os['status']=='Andamento' else ''}>Andamento</option>
                <option {'selected' if os['status']=='Concluido' else ''}>Concluido</option>
            </select>
        </div>
    
        <div>Monitoramento:<br>
            <select name='monit'>
                <option value='' {'selected' if not os.get('monit') else ''}>
                    Selecione
                </option>
        
                <option value='SIM' {'selected' if os.get('monit') == 'SIM' else ''}>
                    SIM
                </option>
        
                <option value='NÃO' {'selected' if os.get('monit') == 'NÃO' else ''}>
                    NÃO
                </option>
            </select>
        </div>
    </div>
    
    <br>
    
    <div class="grid">
        <div>Palavras-chave:<br>
            <input name='keys' value="{os.get('keys','') or ''}">
        </div>
    
        <div>Unidade:<br>
            <select name='unidade' multiple size='5'>
    """
    
    unidades_opcoes = ["DAC","DIRAE","DMAD","DOSE","DACGR"]
    for u in unidades_opcoes:
        sel = "selected" if u in unidade_atual else ""
        html += f"<option value='{u}' {sel}>{u}</option>"
    
    html += f"""
            </select>
        </div>
    
        <div>UO:<br>
            <select name='uo' multiple size='5'>
    """
    
    uos = ["CM","SEGOV","SMGAS","PGM","SMA","SMF","SME","SMCT","SMS","SEDES",
           "SMAGRO","SEINFRA","SETTRAN","DMAE","IPREMU","FUTEL","FERUB",
           "EMAM","CGM","SESURB","SMH","SEJUV","SECOM","SEDEI","SMGE",
           "SEPLAN","SSEG","ARESAN","EXTERNO","OUTROS"]
    
    uo_atual = (os.get("uo") or "").split(", ")
    
    for u in uos:
        sel = "selected" if u in uo_atual else ""
        html += f"<option value='{u}' {sel}>{u}</option>"
    
    html += f"""
            </select>
        </div>
    </div>
    </div>
    
    <div class="card">
    <div class="titulo">⚙️ Gestão do Projeto</div>
    
    <div class="grid">
        <div>Data Início:<br>
            <input type='date' name='dt_inicio' value='{dt_inicio_val or ""}'>
        </div>
    
        <div>Previsão Inicial:<br>
            <input type='date' name='rf_dt_envio_sup' value='{rf_sup or ""}'>
        </div>

        <div>Previsão Atualizada:<br>
            <input type='date' name='dt_previsao_fim' value='{dt_prev_val or ""}'>
        </div>
    
        <div>Conclusão:<br>
            <input type='date' name='dt_conclusao' value='{dt_conc_val or ""}'>
        </div>
    </div>
    
    <br>
    <div class="grid">

    <div>
        <b>Planejamento</b><br>
        <div style="display:flex;align-items:center;gap:8px;">
            <input name='plan0100' type='number' min='0' max='100'
                   value='{os.get('plan0100',0)}'
                   style='width:70px;'>
            <span>%</span>

            <label style="display:flex;align-items:center;gap:4px;">
                <input type='checkbox' name='plan' {checked(os.get('plan'))}>
                PLAN
            </label>
        </div>
        <div class="box_horas">{h_plan}</div>
    </div>

    <div>
        <b>Execução</b><br>
        <div style="display:flex;align-items:center;gap:8px;">
            <input name='exec0100' type='number' min='0' max='100'
                   value='{os.get('exec0100',0)}'
                   style='width:70px;'>
            <span>%</span>

            <label style="display:flex;align-items:center;gap:4px;">
                <input type='checkbox' name='exec' {checked(os.get('exec'))}>
                EXEC
            </label>
        </div>
        <div class="box_horas">{h_exec}</div>
    </div>

    <div>
        <b>Relatório (RP)</b><br>
        <div style="display:flex;align-items:center;gap:8px;">
            <input name='rp0100' type='number' min='0' max='100'
                   value='{os.get('rp0100',0)}'
                   style='width:70px;'>
            <span>%</span>

            <label style="display:flex;align-items:center;gap:4px;">
                <input type='checkbox' name='rp' {checked(os.get('rp'))}>
                RP
            </label>
        </div>
        <div class="box_horas">{h_rp}</div>
        Enviado para Unid. Audit:
        <input type='date' name='rp_dt_envio_ua' value='{rp_ua or ""}'>
    </div>

    <div>
        <b>Relatório Final (RF)</b><br>
        <div style="display:flex;align-items:center;gap:8px;">
            <input name='rf0100' type='number' min='0' max='100'
                   value='{os.get('rf0100',0)}'
                   style='width:70px;'>
            <span>%</span>

            <label style="display:flex;align-items:center;gap:4px;">
                <input type='checkbox' name='rf' {checked(os.get('rf'))}>
                RF
            </label>
        </div>
        <div class="box_horas">{h_rf}</div>
    </div>

</div>
    
    <br>
    
    <div class="grid">
        <div>
            <b>Total Geral</b><br>
            <span class="badge">{media_percentual}%</span>
        </div>
    
        <div>
            <b>Total Horas</b><br>
            <span class="badge">{h_total}</span>
        </div>
    </div>
    
    </div>
    
    <div class="card">
    <div class="titulo">👥 Equipe</div>
    
    <div class="grid">
    """
    
    # supervisão
    html += "<div>Supervisão:<br><select name='supervisao' multiple size='5'>"
    for c in colabs:
        sel = "selected" if c in supervisao_atual else ""
        html += f"<option {sel}>{c}</option>"
    html += "</select></div>"
    
    # coordenação
    html += "<div>Coordenação:<br><select name='coordenacao' multiple size='5'>"
    for c in colabs:
        sel = "selected" if c in coordenacao_atual else ""
        html += f"<option {sel}>{c}</option>"
    html += "</select></div>"
    
    # equipe
    html += "<div>Equipe:<br><select name='equipe' multiple size='6'>"
    for c in colabs:
        sel = "selected" if c in equipe_atual else ""
        html += f"<option {sel}>{c}</option>"
    html += "</select></div>"
    
    html += f"""
    </div>
    </div>
    
    <div class="card">
    <div class="titulo">📝 Observações</div>
    <textarea name="observacao"
              style="width:100%; height:150px; resize:vertical;">{os['observacao'] or ''}</textarea>
    </div>
    
    <div style="margin-top:15px;">
        <button class='btn btn-primary'>Salvar</button>
        <a class='btn' href='/os'>Voltar</a>
    </div>
    
    </form>
    """

    return render_template_string(BASE.replace('{% block content %}{% endblock %}', html),
                                  user=session['user'], perfil=session['perfil'])

# -------------------------
# Importar OS por colar texto
# -------------------------
@app.route('/os/import', methods=['GET', 'POST'])
def os_import():
    if 'user' not in session:
        return redirect('/')
    if session['perfil'] != 'admin':
        return "Acesso negado"

    msg = ""

    def conv_bool(v):
        return 1 if v.strip().upper() == "TRUE" else 0

    def conv_data(v):
        v = v.strip()
        if not v:
            return None
        try:
            return datetime.strptime(v, "%d/%m/%Y").date()
        except:
            return None

    if request.method == 'POST':
        texto = request.form.get("texto", "").strip()

        if texto:
            linhas = texto.splitlines()
            con = get_db()
            cur = con.cursor()
        
            inseridos = 0
            ignorados = 0
        
            for i, linha in enumerate(linhas):
                linha = linha.strip()
        
                if not linha:
                    continue
        
                # ignora cabeçalho
                if i == 0 and linha.lower().startswith("os"):
                    continue
        
                partes = linha.split("\t")
        
                if len(partes) < 10:
                    ignorados += 1
                    continue
        
                codigo       = partes[0].strip()
                item_paint   = partes[1].strip()
                resumo       = partes[2].strip()
                unidade      = partes[3].strip()
                dt_inicio    = conv_data(partes[4])
                dt_fim_prev  = conv_data(partes[5])
                supervisao   = partes[6].strip()
                coordenacao  = partes[7].strip()
                equipe       = partes[8].strip()
        
                plan  = conv_bool(partes[9])  if len(partes) > 9  else 0
                exec_ = conv_bool(partes[10]) if len(partes) > 10 else 0
                rp    = conv_bool(partes[11]) if len(partes) > 11 else 0
                rf    = conv_bool(partes[12]) if len(partes) > 12 else 0
        
                status        = partes[13].strip() if len(partes) > 13 else None
                dt_conclusao  = conv_data(partes[14]) if len(partes) > 14 else None
                observacao    = partes[15].strip() if len(partes) > 15 else None
        
                if not codigo or not item_paint:
                    ignorados += 1
                    continue
        
                try:
                    cur.execute("""
                        INSERT INTO os (
                            codigo,
                            item_paint,
                            resumo,
                            unidade,
                            dt_inicio,
                            dt_previsao_fim,
                            supervisao,
                            coordenacao,
                            equipe,
                            observacao,
                            plan,
                            exec,
                            rp,
                            rf,
                            status,
                            dt_conclusao
                        )
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """, (
                        codigo,
                        item_paint,
                        resumo,
                        unidade,
                        dt_inicio,
                        dt_fim_prev,
                        supervisao,
                        coordenacao,
                        equipe,
                        observacao,
                        plan,
                        exec_,
                        rp,
                        rf,
                        status,
                        dt_conclusao
                    ))
                    inseridos += 1
        
                except IntegrityError:
                    con.rollback()
                    ignorados += 1
        
            # 🔹 AGORA FORA DO FOR
            con.commit()
            con.close()
        
            msg = f"✅ {inseridos} O.S inseridas | ⚠️ {ignorados} ignoradas"

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            f"""
            <h3>Importar O.S (Copiar e colar do Google Sheets)</h3>

            <form method="post">
                <textarea name="texto" rows="18" style="width:100%;"></textarea><br><br>
                <button class="btn btn-primary">Importar</button>
            </form>

            <p><b>{msg}</b></p>

            <p>Formato esperado (TAB):</p>
            <pre style="background:#eef; padding:10px;">
OS | ITEM PAINT | ID | UNIDADE | COORDENAÇÃO | EQUIPE | OBS | PLAN | EXEC | RP | RF | STATUS | DT_CONCLUSÃO
            </pre>

            <a class="btn" href="/os">Voltar</a>
            """
        ),
        user=session['user'],
        perfil=session['perfil']
    )

# -------------------------
# Lançar horas (colaborador)
# -------------------------
@app.route('/lancar', methods=['GET', 'POST'])
def lancar():
    if 'user' not in session:
        return redirect('/')

    from datetime import datetime, date

    con = get_db()
    cur = con.cursor()

    # -------------------------
    # CARREGAR OS
    # -------------------------
    cur.execute("""
        SELECT
            codigo,
            item_paint,
            resumo
        FROM os
        WHERE codigo <> '0.0/2026'
        ORDER BY codigo
    """)
    oss = cur.fetchall()
    os_pre = request.args.get("os")

    # -------------------------
    # CARREGAR REQUISIÇÕES DO COLABORADOR
    # -------------------------
    cur.execute("""
        SELECT id, chave, tipo, criterio
        FROM requisicoes
        WHERE servidor_id = %s
          AND status_analise in ('ANDAMENTO', 'ANALISANDO', 'ANALISADO')
        ORDER BY chave
    """, (session["user_id"],))
    requisicoes = [dict(r) for r in cur.fetchall()]

    # -------------------------
    # COLABORADORES
    # -------------------------
    cur.execute("SELECT id, nome FROM colaboradores ORDER BY nome")
    colaboradores = cur.fetchall()

    # -------------------------
    # PROCESSAR POST
    # -------------------------
    if request.method == 'POST':
    
        item = request.form.get('item')
        os_codigo = request.form.get('os')
        atividade = request.form.get('atividade')
        observacoes = request.form.get('observacoes')
        coparticipantes = request.form.getlist("coparticipantes[]")
    
        requisicoes_ids = request.form.getlist("requisicoes[]")
    
        datas = request.form.getlist("data[]")
        duracoes = request.form.getlist("duracao[]")
    
        if not datas:
            con.close()
            return "Nenhum lançamento informado"
    
        # lista de colaboradores que receberão o lançamento
        if os_codigo in ("1.14/2026", "1.16/2026"):
            responsaveis_ids = request.form.getlist("responsaveis2[]")
            destinatarios = [session["user_id"]] + [int(c) for c in responsaveis_ids]
        elif os_codigo == "1.15/2026":
            responsaveis_ids = request.form.getlist("responsaveis[]")
            destinatarios = [session["user_id"]] + [int(c) for c in responsaveis_ids]
        else:
            destinatarios = [session["user_id"]] + [int(c) for c in coparticipantes]
        for data, duracao in zip(datas, duracoes):
            if not duracao:
                continue
            try:
                h, m = map(int, duracao.split(":"))
                if m >= 60:
                    raise ValueError
            except:
                continue
                
            minutos = h * 60 + m
        
            dt = datetime.strptime(data, "%Y-%m-%d")
            if dt.year != 2026:
                con.close()
                return "Só é permitido lançar horas em 2026"
        
            duracao_fmt = f"{minutos//60:02d}:{minutos%60:02d}"
        
            for colab_id in destinatarios:
            
                if colab_id == session["user_id"]:
                    obs_final = observacoes
                else:
                    obs_final = f"Lançamento automático da O.S {os_codigo} por {session['user']}"
            
                    if observacoes:
                        obs_final += f" | {observacoes}"
            
                cur.execute("""
                    INSERT INTO horas
                    (colaborador_id, data, item_paint, os_codigo,
                     atividade, hora_inicio, hora_fim,
                     duracao, duracao_minutos, observacoes)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    RETURNING id
                """, (
                    colab_id,
                    data,
                    item,
                    os_codigo,
                    atividade,
                    None,
                    None,
                    duracao_fmt,
                    minutos,
                    obs_final
                ))
                hora_id = cur.fetchone()["id"]
                # vincular requisições (para TODOS)
                for req_id in requisicoes_ids:
                    cur.execute("""
                        INSERT INTO horas_requisicoes (hora_id, requisicao_id)
                        VALUES (%s, %s)
                    """, (hora_id, req_id))
    
            # -------------------------
            # OS 1.15 – Atendimento
            # -------------------------
            if os_codigo == "1.15/2026":
    
                responsaveis_ids = request.form.getlist("responsaveis[]")
                os_resumo = next((o["resumo"] for o in oss if o["codigo"] == os_codigo), None)
    
                cur.execute("""
                    INSERT INTO atendimentos (
                        hora_id, colaborador_id, os_codigo, os_resumo,
                        responsaveis_consultoria, macro, diretoria, atividade,
                        data_consultoria, assunto, participantes_externos,
                        entidades, meio_contato, observacao,
                        duracao_minutos, data_lancamento
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """, (
                    hora_id,
                    session["user_id"],
                    os_codigo,
                    os_resumo,
                    ", ".join(
                        c["nome"] for c in colaboradores
                        if str(c["id"]) in responsaveis_ids
                    ),
                    request.form.get("macro"),
                    request.form.get("diretoria"),
                    request.form.get("atividade_atendimento"),
                    request.form.get("data_consultoria"),
                    request.form.get("assunto"),
                    request.form.get("participantes_externos"),
                    ", ".join(request.form.getlist("entidades[]")),
                    request.form.get("meio_contato"),
                    request.form.get("observacao_atendimento"),
                    minutos,
                    data
                ))
    
            # -------------------------
            # OS 1.14 / 1.16 – Consultoria
            # -------------------------
            elif os_codigo in ("1.14/2026", "1.16/2026"):
    
                tipo = "consultoria" if os_codigo == "1.14/2026" else "treinamento"
                responsaveis = request.form.getlist("responsaveis2[]")
                os_resumo = next((o["resumo"] for o in oss if o["codigo"] == os_codigo), None)
    
                cur.execute("""
                    INSERT INTO consultorias (
                        hora_id, colaborador_id, os_codigo, os_resumo,
                        responsaveis, tipo, data_consul, assunto,
                        secretarias, meio, palavras_chave,
                        num_oficio, observacao,
                        duracao_minutos, data_lancamento
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """, (
                    hora_id,
                    session["user_id"],
                    os_codigo,
                    os_resumo,
                    ", ".join(responsaveis),
                    tipo,
                    request.form.get("data_consul"),
                    request.form.get("assunto_consultoria"),
                    ", ".join(request.form.getlist("secretarias[]")),
                    request.form.get("meio"),
                    request.form.get("palavras_chave"),
                    request.form.get("num_oficio"),
                    request.form.get("observacao"),
                    minutos,
                    data
                ))
        con.commit()
        con.close()
        return redirect('/menu')

    # -------------------------
    # HTML
    # -------------------------
    data_padrao = date.today().isoformat()
    con.close()

    form_html = """
<h3>Lançar Horas</h3>

<form method="post">

    <div>O.S:
        <select name="os" id="os_select" required>
            <option value=""></option>
            {% for o in oss %}
                <option value="{{ o.codigo }}"
                        data-item="{{ o.item_paint }}"
                        {% if os_pre == o.codigo %}selected{% endif %}>
                    {{ o.codigo }}{% if o.resumo %} - {{ o.resumo }}{% endif %}
                </option>
            {% endfor %}
        </select>
    </div>

    <div>Item PAINT:
        <input type="text" id="item_paint" name="item" readonly>
    </div>

    <!-- REQUISIÇÕES -->
    <div id="box_requisicoes" style="display:none; border:1px solid #ccc; padding:10px; margin-top:10px;">
        <h4>Requisições Delegadas</h4>

        <input type="text" id="busca_req" placeholder="Pesquisar..."
               style="width:100%; margin-bottom:6px;">

        <div id="lista_reqs" style="
            max-height:200px;
            overflow:auto;
        ">
            <style>
                .req_item:hover {
                    background:#f0f0f0;
                }
                .req_item input:checked + span {
                    font-weight:bold;
                }
            </style>
            {% for r in requisicoes %}
                <label class="req_item" style="
                    display:flex;
                    align-items:center;
                    gap:8px;
                    padding:6px 8px;
                    cursor:pointer;
                    border-radius:4px;
                ">
                    <input type="checkbox" name="requisicoes[]" value="{{ r.id }}"
                           style="margin:0;">
                    <span>
                        <strong>{{ r.chave }}</strong>
                        &nbsp;| {{ r.tipo }} | {{ r.criterio }}
                    </span>
                </label>
            {% endfor %}
        </div>
    </div>

    <div>Atividade:
        <select name="atividade" required>
            <option>1. Planejamento</option>
            <option>2. Execução</option>
            <option>3. Relatório</option>
        </select>
    </div>

    <h4>Registros de Horas</h4>

    <div id="registros">
        <div class="registro">
            <input type="date" name="data[]" value="{{ data_padrao }}"
                   min="2026-01-01" max="2026-12-31" required>

            <input type="text" name="duracao[]" placeholder="HH:MM" required pattern="^\d{1,4}:\d{2}$">

            <button type="button" onclick="remover(this)">❌</button>
        </div>
    </div>

    <!-- ATENDIMENTO OS 1.15 -->
    <div id="box_atendimento" style="display:none; border:1px solid #ccc; padding:10px; margin-top:10px;">
        <h4>Dados do Atendimento (O.S 1.15)</h4>

        <label>Responsáveis</label><br>
        <select name="responsaveis[]" multiple size="5">
            {% for c in colaboradores %}
                <option value="{{ c.id }}">{{ c.nome }}</option>
            {% endfor %}
        </select>

        <div>Macro: <input name="macro"></div>
        <div>Diretoria: <input name="diretoria"></div>

        <div>Atividade:
            <select name="atividade_atendimento">
                <option></option>
                <option>Consulta</option>
                <option>Esclarecimento</option>
                <option>Orientação</option>
                <option>Preventiva</option>
            </select>
        </div>

        <div>Data: <input type="date" name="data_consultoria"></div>
        <div>Assunto: <input name="assunto"></div>

        <div>Participantes Externos:
            <textarea name="participantes_externos"></textarea>
        </div>

        <div>Entidades:
            <select name="entidades[]" multiple size="6">
                <option>CM</option><option>SEGOV</option><option>SMGAS</option>
                <option>PGM</option><option>SMA</option><option>SMF</option>
                <option>SME</option><option>SMCT</option><option>SMS</option>
                <option>SEDES</option><option>SMAGRO</option><option>SEINFRA</option>
                <option>SETTRAN</option><option>DMAE</option><option>FUTEL</option>
                <option>EMAM</option><option>FERUB</option><option>IPREMU</option>
                <option>SESURB</option><option>SMH</option><option>SEJUV</option>
                <option>SECOM</option><option>SEDEI</option><option>SMGE</option>
                <option>SSEG</option><option>ARESAN</option>
            </select>
        </div>

        <div>Meio:
            <select name="meio_contato">
                <option></option>
                <option>Presencial</option>
                <option>Email</option>
                <option>Telefone</option>
            </select>
        </div>

        <div>Observação:
            <textarea name="observacao_atendimento"></textarea>
        </div>
    </div>

    <!-- CONSULTORIA -->
    <div id="box_consultoria" style="display:none; border:1px solid #ccc; padding:10px; margin-top:10px;">
        <h4>Consultoria / Treinamento</h4>

        <label>Responsáveis</label><br>
        <select name="responsaveis2[]" multiple size="5">
            {% for c in colaboradores %}
                <option value="{{ c.id }}">{{ c.nome }}</option>
            {% endfor %}
        </select>

        <div>Assunto: <textarea name="assunto_consultoria"></textarea></div>
        <div>Meio: <input name="meio"></div>
        <div>Ofício: <input name="num_oficio"></div>
        <div>Data: <input type="date" name="data_consul"></div>
        <div>Palavras-chave: <textarea name="palavras_chave"></textarea></div>

        <div>Secretarias:
            <select name="secretarias[]" multiple size="6">
                <option>CM</option><option>SEGOV</option><option>SMGAS</option>
                <option>PGM</option><option>SMA</option><option>SMF</option>
                <option>SME</option><option>SMCT</option><option>SMS</option>
                <option>SEDES</option><option>SMAGRO</option><option>SEINFRA</option>
                <option>SETTRAN</option><option>DMAE</option><option>FUTEL</option>
                <option>EMAM</option><option>FERUB</option><option>IPREMU</option>
                <option>SESURB</option><option>SMH</option><option>SEJUV</option>
                <option>SECOM</option><option>SEDEI</option><option>SMGE</option>
                <option>SSEG</option><option>ARESAN</option>
            </select>
        </div>

        <div>Observação:
            <textarea name="observacao"></textarea>
        </div>
    </div>

    <button type="button" onclick="adicionar()">➕ Adicionar registro</button>

    <div style="margin-top:10px;">
        <label>Observação geral:</label>
        <textarea name="observacoes" rows="4" style="width:100%;"></textarea>
    </div>

    <div id="box_coparticipantes" style="margin-top:10px;">
    <label>Co-participantes</label><br>
    <select name="coparticipantes[]" multiple size="6" style="width:100%;">
        {% for c in colaboradores %}
            {% if c.id != session["user_id"] %}
                <option value="{{ c.id }}">{{ c.nome }}</option>
            {% endif %}
        {% endfor %}
    </select>
</div>

    <button class="btn" style="margin-top:15px;">
        Registrar Lançamento(s)
    </button>

</form>

<script>
document.addEventListener("DOMContentLoaded", function () {

    const osSelect = document.getElementById("os_select");
    const itemInput = document.getElementById("item_paint");

    const boxReq = document.getElementById("box_requisicoes");
    const boxAtendimento = document.getElementById("box_atendimento");
    const boxConsultoria = document.getElementById("box_consultoria");

    osSelect.addEventListener("change", function () {

        const selected = this.selectedOptions[0];
        const codigoOS = this.value;

        itemInput.value = selected ? selected.dataset.item : "";

        // requisições
        if (codigoOS === "1.4/2026" ||
            codigoOS === "1.6/2026") {
            boxReq.style.display = "block";
        } else {
            boxReq.style.display = "none";
        }

        // OS específicas
        boxAtendimento.style.display = (codigoOS === "1.15/2026") ? "block" : "none";
        boxConsultoria.style.display =
            (codigoOS === "1.14/2026" || codigoOS === "1.16/2026") ? "block" : "none";
            
        // ✅ NOVO: esconder coparticipantes
        const boxCop = document.getElementById("box_coparticipantes");
    
        if (["1.14/2026", "1.15/2026", "1.16/2026"].includes(codigoOS)) {
            boxCop.style.display = "none";
        } else {
            boxCop.style.display = "block";
        }
    });

    // busca rápida
    document.getElementById("busca_req").addEventListener("keyup", function () {
        const f = this.value.toLowerCase();
        document.querySelectorAll(".req_item").forEach(e => {
            e.style.display = e.innerText.toLowerCase().includes(f) ? "" : "none";
        });
    });

});

// múltiplos registros
function adicionar() {
    const base = document.querySelector(".registro");
    const clone = base.cloneNode(true);
    clone.querySelector("input[name='duracao[]']").value = "";
    document.getElementById("registros").appendChild(clone);
}

function remover(btn) {
    const registros = document.querySelectorAll(".registro");
    if (registros.length > 1) btn.parentElement.remove();
}
</script>

<script>
document.addEventListener("input", function(e){
    if(e.target.name === "duracao[]"){
        let v = e.target.value.replace(/\D/g, "")

        if(v.length >= 3){
            e.target.value = v.slice(0, v.length-2) + ":" + v.slice(-2)
        } else {
            e.target.value = v
        }
    }
})

document.addEventListener("DOMContentLoaded", function () {

    const osSelect = document.getElementById("os_select");

    if (osSelect && osSelect.value) {
        osSelect.dispatchEvent(new Event('change'));
    }

});
</script>

"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", form_html),
        oss=oss,
        requisicoes=requisicoes,   # ✅ É o que o HTML usa
        os_pre=os_pre,   # <-- aqui
        colaboradores=colaboradores,
        data_padrao=data_padrao,
        user=session['user'],
        perfil=session['perfil']
    )

# -------------------------
# Relatórios
# -------------------------
@app.route('/relatorios')
def relatorios():
    if 'user' not in session:
        return redirect('/')

    con = get_db()
    cur = con.cursor()

    perfil = session['perfil']
    user_id = session['user_id']

    # ------------------------------------------------------------------
    # 1) Total de horas por colaborador → SOMENTE ADMIN VÊ
    # ------------------------------------------------------------------
    por_colab = []
    if perfil == "admin":
        cur.execute("""
            SELECT c.nome,
                   SUM(
                        (SPLIT_PART(h.duracao, ':', 1)::int * 60) +
                         SPLIT_PART(h.duracao, ':', 2)::int
                   ) AS minutos
            FROM horas h
            JOIN colaboradores c ON h.colaborador_id = c.id
            GROUP BY c.nome
        """)
        por_colab = cur.fetchall()

    # ------------------------------------------------------------------
    # 2) Total por item_paint → TODOS VEEM
    # ------------------------------------------------------------------
    cur.execute("""
        SELECT item_paint,
               SUM(
                   (SPLIT_PART(duracao, ':', 1)::int * 60) +
                    SPLIT_PART(duracao, ':', 2)::int
               ) AS minutos
        FROM horas
        GROUP BY item_paint
    """)
    por_paint = cur.fetchall()

    # ------------------------------------------------------------------
    # 3) Minhas marcações com paginação
    # ------------------------------------------------------------------

    # ---- Tratamento de limite ----
    limit_param = request.args.get("limit", "100")

    if limit_param == "all":
        limite = None
    else:
        try:
            limite = int(limit_param)
        except:
            limite = 100

    mes_filtro = request.args.get("mes", "")

    sql = """
        SELECT
            h.*,
            p.item_paint as item,
            o.resumo AS os_resumo
        FROM horas h
        LEFT JOIN projeto_paint p ON p.item_paint = h.item_paint
        LEFT JOIN os o ON o.codigo = h.os_codigo
        WHERE h.colaborador_id = %s
    """

    params = [user_id]

    # filtro por mês escolhido
    if mes_filtro:
        sql += " AND EXTRACT(MONTH FROM h.data) = %s "
        params.append(mes_filtro)

    sql += " ORDER BY h.data DESC "

    # aplica LIMIT só se limite não for None
    if limite:
        sql += " LIMIT %s "
        params.append(limite)

    cur.execute(sql, tuple(params))
    minhas = cur.fetchall()

    con.close()

    # ------------------------- HTML -------------------------
    html = "<h3>Relatórios</h3>"

    # ==================================================================
    # TOTAL POR COLABORADOR
    # ==================================================================
    if perfil == "admin":
        html += "<h4>Total de horas por colaborador</h4>"
        html += "<table><tr><th>Colaborador</th><th>Total (HH:MM)</th></tr>"
        for r in por_colab:
            minutos = r['minutos'] or 0
            hh = minutos // 60
            mm = minutos % 60
            html += f"<tr><td>{r['nome']}</td><td>{hh:02d}:{mm:02d}</td></tr>"
        html += "</table><br>"

    # ==================================================================
    # TOTAL POR ITEM PAINT
    # ==================================================================
    html += "<h4>Total de horas por Item PAINT</h4>"
    html += "<table><tr><th>Item</th><th>Total (HH:MM)</th></tr>"
    for r in por_paint:
        minutos = r['minutos'] or 0
        hh = minutos // 60
        mm = minutos % 60
        html += f"<tr><td>{r['item_paint']}</td><td>{hh:02d}:{mm:02d}</td></tr>"
    html += "</table><br>"

    # ==================================================================
    # MINHAS MARCAÇÕES
    # ==================================================================
    html += "<h4>Minhas marcações</h4>"

    # ---------------- PAGINAÇÃO ----------------
    html += f"""
        <div style='margin:10px 0;'>
            Mostrar:
            <a href='/relatorios?limit=50'>50</a> |
            <a href='/relatorios?limit=100'>100</a> |
            <a href='/relatorios?limit=200'>200</a> |
            <a href='/relatorios?limit=500'>500</a> |
            <a href='/relatorios?limit=1000'>1000</a> |
            <a href='/relatorios?limit=all'>Todos</a>
        </div>
    """

    # ---------------- BOTÕES POR MÊS ----------------
    html += """
        <div style='margin-bottom:10px;'>
            <strong>Filtrar por mês:</strong><br>
    """

    meses = {
        "01": "Janeiro", "02": "Fevereiro", "03": "Março", "04": "Abril",
        "05": "Maio", "06": "Junho", "07": "Julho", "08": "Agosto",
        "09": "Setembro", "10": "Outubro", "11": "Novembro", "12": "Dezembro"
    }

    for num, nome in meses.items():
        html += f"<a class='btn' style='margin:3px;' href='/relatorios?mes={num}&limit={limit_param}'>{nome}</a>"

    html += """
        <a class='btn' style='margin:3px; background:#444;' href='/relatorios'>Limpar</a>
        </div>
    """

    # ---------------- FILTRO GERAL ----------------
    html += """
        <input type='text' id='filtroGeral' placeholder='Pesquisar em qualquer campo...'
               style='width:100%; padding:6px; margin-bottom:10px;'>
    """

    # ---------------- TABELA ----------------
    html += """
    <table id='tabelaMarcacoes'>
        <tr>
            <th>Data</th>
            <th>Item</th>
            <th>OS</th>
            <th>Atividade</th>
            <th>Observação</th>
            <th>Duração</th>
            <th>Ações</th>
        </tr>
    """
    
    for r in minhas:
        os_visual = r['os_codigo'] or ''
        if r['os_resumo']:
            os_visual += f" - {r['os_resumo']}"
        obs = (r["observacoes"] or "").strip()
        if len(obs) > 90:
            obs = obs[:90] + "..."

        html += f"""
            <tr>
                <td>{fmt(r['data'])}</td>
                <td>{r['item_paint']}</td>
                <td>{os_visual}</td>
                <td>{r['atividade']}</td>
                <td title="{r['observacoes'] or ''}">{obs}</td>
                <td>{r['duracao']}</td>
                <td style="white-space: nowrap;">
                <a class='btn' href='/editar/{r["id"]}'>Editar</a>
                <a class='btn' style='background:#c0392b; margin-left:5px;'
                   href='/excluir_hora/{r["id"]}'
                   onclick="return confirm('Confirma a exclusão deste lançamento?')">
                   Excluir
                </a>
                </td>

            </tr>
        """

    html += "</table>"

    if perfil == "admin":
        html += f"""
            <div style="margin-top:15px;">
            
            <select id="mes_export" style="padding:6px;">
                <option value="">Selecione o mês...</option>
        """
    
        for num, nome in meses.items():
            selected = "selected" if num == mes_filtro else ""
            html += f"<option value='{num}' {selected}>{nome}</option>"
    
        html += """
            </select>
    
            <button class="btn" onclick="exportarMes()" style="margin-left:10px;">
                Exportar mês
            </button>
    
            <a class="btn" style="margin-left:10px" href="/export_preventivas">
                Exportar Preventivas
            </a>
        </div>
        """

    # ---------------- SCRIPTS ----------------
    html += """
    <script>
    // FILTRO GERAL
    document.getElementById("filtroGeral").addEventListener("keyup", function() {
        let filtro = this.value.toLowerCase();
        let linhas = document.querySelectorAll("#tabelaMarcacoes tr");

        linhas.forEach((tr, i) => {
            if (i === 0) return; // pula cabeçalho
            tr.style.display = tr.innerText.toLowerCase().includes(filtro) ? "" : "none";
        });
    });

function exportarMes() {
    const mes = document.getElementById("mes_export").value;

    if (!mes) {
        alert("Selecione um mês para exportar.");
        return;
    }

    window.location.href = "/export?mes=" + mes;
}
    </script>
    """

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        user=session['user'],
        perfil=session['perfil']
    )

# -------------------------
# Editar Registro de Hora
# -------------------------
@app.route("/editar/<int:hid>", methods=["GET", "POST"])
def editar(hid):
    if "user" not in session:
        return redirect("/")

    from datetime import datetime, date

    con = get_db()
    cur = con.cursor()

    cur.execute("SELECT * FROM horas WHERE id=%s", (hid,))
    base = cur.fetchone()
    if not base:
        con.close()
        return "Registro não encontrado."

    # -------------------------
    # Segurança
    # -------------------------
    if session["perfil"] != "admin" and base["colaborador_id"] != session["user_id"]:
        con.close()
        return "Acesso negado."

    # -------------------------
    # Registros a editar
    # 👉 SOMENTE o que aparece como agrupado no relatório
    # -------------------------
    cur.execute("""
        SELECT requisicao_id
        FROM horas_requisicoes
        WHERE hora_id = %s
    """, (hid,))

    reqs_base = sorted([r["requisicao_id"] for r in cur.fetchall()])
    sem_reqs = len(reqs_base) == 0
    
    cur.execute("""
        SELECT h.*
        FROM horas h
        LEFT JOIN horas_requisicoes hr ON hr.hora_id = h.id
        WHERE h.colaborador_id = %s
          AND h.data = %s
          AND h.os_codigo = %s
          AND h.atividade = %s
          AND COALESCE(h.observacoes,'') = COALESCE(%s,'')
        GROUP BY h.id
        HAVING
            CASE
                WHEN %s THEN COUNT(hr.requisicao_id) = 0
                ELSE array_agg(hr.requisicao_id ORDER BY hr.requisicao_id) = %s
            END
        ORDER BY h.data, h.id
    """, (
        base["colaborador_id"],
        base["data"],
        base["os_codigo"],
        base["atividade"],
        base["observacoes"],
        sem_reqs,
        reqs_base
    ))

    registros = cur.fetchall()

    if not registros:
        con.close()
        return "Registro não encontrado."

    ids_horas = [r["id"] for r in registros]
    
    cur.execute("""
        SELECT DISTINCT requisicao_id
        FROM horas_requisicoes
        WHERE hora_id = ANY(%s::int[])
    """, (ids_horas,))

    reqs_vinculadas = {r["requisicao_id"] for r in cur.fetchall()}
    
    primeiro = registros[0]

    # -------------------------
    # OS
    # -------------------------
    cur.execute("""
        SELECT
            codigo,
            item_paint,
            resumo
        FROM os
        WHERE codigo <> '0.0/2026'
        ORDER BY codigo
    """)
    oss = cur.fetchall()

    # -------------------------
    # Requisições
    # -------------------------
    cur.execute("""
        SELECT DISTINCT r.id, r.chave, r.tipo, r.criterio, r.status_analise
        FROM requisicoes r
        JOIN horas_requisicoes hr ON hr.requisicao_id = r.id
        WHERE hr.hora_id = ANY(%s)
        ORDER BY r.chave
    """, (ids_horas,))

    requisicoes = [dict(r) for r in cur.fetchall()]
    # 🔀 Ordena: marcadas primeiro, depois as demais
    requisicoes.sort(
        key=lambda r: (r["id"] not in reqs_vinculadas, r["chave"])
    )

    # -------------------------
    # POST
    # -------------------------
    if request.method == "POST":

        os_codigo = request.form.get("os")
        item = request.form.get("item")
        atividade = request.form.get("atividade")
        observacoes = request.form.get("observacoes")
    
        requisicoes_ids = request.form.getlist("requisicoes[]")  # ✅ AQUI
    
        ids_form = request.form.getlist("hora_id[]")
        datas = request.form.getlist("data[]")
        duracoes = request.form.getlist("duracao[]")
    
        if not datas:
            con.close()
            return "Nenhum registro enviado."
    
        # 🔐 trava ano
        for d in datas:
            if datetime.strptime(d, "%Y-%m-%d").year != 2026:
                con.close()
                return "Só é permitido editar registros de 2026."
    
        ids_existentes = {r["id"] for r in registros}
        ids_enviados = set()
    
        if not (len(datas) == len(duracoes) == len(ids_form)):
            con.close()
            return "Erro nos dados enviados"
        
        for hid_atual, data, dur in zip(ids_form, datas, duracoes):
        
            if not dur:
                continue
        
            try:
                h, m = map(int, dur.split(":"))
                if m >= 60:
                    continue
            except:
                continue
        
            minutos = h * 60 + m
            duracao = f"{minutos//60:02d}:{minutos%60:02d}"
        
            if hid_atual:
                hid_atual = int(hid_atual)
        
                cur.execute("""
                    UPDATE horas SET
                        data=%s,
                        duracao=%s,
                        duracao_minutos=%s,
                        os_codigo=%s,
                        item_paint=%s,
                        atividade=%s,
                        observacoes=%s
                    WHERE id=%s
                """, (
                    data,
                    duracao,
                    minutos,
                    os_codigo,
                    item,
                    atividade,
                    observacoes,
                    hid_atual
                ))
        
                hora_id = hid_atual
        
            else:
                cur.execute("""
                    INSERT INTO horas
                    (colaborador_id, data, item_paint, os_codigo, atividade,
                     duracao, duracao_minutos, observacoes)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                    RETURNING id
                """, (
                    base["colaborador_id"],
                    data,
                    item,
                    os_codigo,
                    atividade,
                    duracao,
                    minutos,
                    observacoes
                ))
        
                hora_id = cur.fetchone()["id"]
        
            # ✅ FUNDAMENTAL (resolve seu bug)
            ids_enviados.add(hora_id)
        
            # requisicoes
            cur.execute("DELETE FROM horas_requisicoes WHERE hora_id = %s", (hora_id,))
        
            for req_id in requisicoes_ids:
                cur.execute("""
                    INSERT INTO horas_requisicoes (hora_id, requisicao_id)
                    VALUES (%s, %s)
                """, (hora_id, req_id))
    
        # 🗑️ remove os apagados
        for hid_del in ids_existentes - ids_enviados:
            cur.execute("DELETE FROM horas WHERE id=%s", (hid_del,))
    
        con.commit()
        con.close()
        return redirect("/relatorios")

    con.close()

    # -------------------------
    # HTML
    # -------------------------
    html = """
<style>
.req-box {
    max-height: 220px;
    overflow-y: auto;
    border: 1px solid #ccc;
    border-radius: 4px;
}

.req-item {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px 8px;
    cursor: pointer;
    border-bottom: 1px solid #eee;
}

.req-item:last-child {
    border-bottom: none;
}

.req-item:hover {
    background: #f5f7fa;
}

.req-item input {
    cursor: pointer;
}

.req-item.selecionada {
    background: #e8f0ff;
    font-weight: 600;
}

.req-text small {
    color: #666;
    font-weight: normal;
}
</style>

<h3>Editar Registro #{{ hid }}</h3>

<form method="post" style="max-width:650px">

<div id="registros">
{% for r in registros %}
<div class="registro">
    <input type="hidden" name="hora_id[]" value="{{ r.id }}">
    <input type="date" name="data[]" value="{{ r.data }}">
    <input type="text" name="duracao[]" value="{{ r.duracao }}" placeholder="HH:MM" required>
    <button type="button" onclick="remover(this)">🗑</button>
</div>
{% endfor %}
</div>

<button type="button" onclick="adicionar()">➕ Adicionar registro</button>

<br><br>

<label>OS:</label>
<select name="os" id="os_select">
<option></option>
{% for o in oss %}
<option value="{{ o.codigo }}" data-item="{{ o.item_paint }}"
{% if o.codigo == primeiro.os_codigo %}selected{% endif %}>
{{ o.codigo }}{% if o.resumo %} - {{ o.resumo }}{% endif %}
</option>
{% endfor %}
</select>

<br>
Item:
<input name="item" id="item_paint" value="{{ primeiro.item_paint }}" readonly>

<div id="box_requisicoes">
  <label>Requisições:</label>

  <input type="text" id="filtroReq"
         placeholder="🔍 Pesquisar chave, tipo ou critério..."
         style="width:100%; margin-bottom:6px; padding:6px;">

  <div class="req-box">
    {% for r in requisicoes %}
      <label class="req-item {% if r.id in reqs_vinculadas %}selecionada{% endif %}"
             data-text="{{ (r.chave ~ ' ' ~ r.tipo ~ ' ' ~ r.criterio)|lower }}">
        
        <input type="checkbox"
               name="requisicoes[]"
               value="{{ r.id }}"
               {% if r.id in reqs_vinculadas %}checked{% endif %}>
        
        <span class="req-text">
          {{ r.chave }} — {{ r.tipo }} — {{ r.criterio }}
          <small>({{ r.status_analise }})</small>
        </span>
      </label>
    {% endfor %}
  </div>
</div>

<br>
<br>
Atividade:
<select name="atividade">
<option {% if primeiro.atividade.startswith("1") %}selected{% endif %}>1. Planejamento</option>
<option {% if primeiro.atividade.startswith("2") %}selected{% endif %}>2. Execução</option>
<option {% if primeiro.atividade.startswith("3") %}selected{% endif %}>3. Relatório</option>
</select>

<br>
Observações:
<textarea name="observacoes">{{ primeiro.observacoes or '' }}</textarea>

<br><br>
<button class="btn">Salvar Alterações</button>
<a class="btn" href="/relatorios">Cancelar</a>

<script>
const osSelect = document.getElementById("os_select");
const itemInput = document.getElementById("item_paint");

osSelect.addEventListener("change", function () {

    const selected = this.selectedOptions[0];

    if (selected) {
        itemInput.value = selected.dataset.item || "";
    } else {
        itemInput.value = "";
    }

});

document.addEventListener("DOMContentLoaded", function () {

    if (osSelect.value) {
        osSelect.dispatchEvent(new Event("change"));
    }

});

function adicionar() {
    const base = document.querySelector(".registro");
    const clone = base.cloneNode(true);

    clone.querySelector("input[name='hora_id[]']").value = "";
    clone.querySelectorAll("input[type='date'], input[name='duracao[]']").forEach(i => i.value = "");

    document.getElementById("registros").appendChild(clone);
}

function remover(btn) {
    const registros = document.querySelectorAll(".registro");
    if (registros.length > 1) {
        btn.parentElement.remove();
    } else {
        alert("É necessário manter pelo menos um registro.");
    }
}

document.getElementById("filtroReq").addEventListener("keyup", function () {
    const termo = this.value.toLowerCase();
    document.querySelectorAll(".req-item").forEach(el => {
        el.style.display = el.dataset.text.includes(termo) ? "flex" : "none";
    });
});

// destaca ao clicar
document.querySelectorAll(".req-item input").forEach(chk => {
    chk.addEventListener("change", function () {
        this.closest(".req-item")
            .classList.toggle("selecionada", this.checked);
    });
});

document.addEventListener("input", function(e){
    if(e.target.name === "duracao[]"){
        let v = e.target.value.replace(/\D/g, "")

        if(v.length >= 3){
            e.target.value = v.slice(0, v.length-2) + ":" + v.slice(-2)
        } else {
            e.target.value = v
        }
    }
})

</script>
"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        registros=registros,
        primeiro=primeiro,
        hid=hid,
        oss=oss,
        user=session["user"],
        perfil=session["perfil"],
        reqs_vinculadas=reqs_vinculadas,
        requisicoes=requisicoes,
    )

# -------------------------
# Excluir lançamento de horas
# -------------------------
@app.route('/excluir_hora/<int:id>')
def excluir_hora(id):
    if 'user' not in session:
        return redirect('/')

    con = get_db()
    cur = con.cursor()

    # -------------------------------------------------
    # Buscar registro (para validar dono e ajustar HH)
    # -------------------------------------------------
    cur.execute("""
        SELECT colaborador_id, item_paint, duracao_minutos
        FROM horas
        WHERE id = %s
    """, (id,))
    h = cur.fetchone()

    if not h:
        con.close()
        return "Registro não encontrado"

    # -------------------------------------------------
    # Segurança: colaborador só exclui o próprio registro
    # admin pode excluir qualquer um
    # -------------------------------------------------
    if session['perfil'] != 'admin' and h['colaborador_id'] != session['user_id']:
        con.close()
        return "Acesso negado"

    # -------------------------------------------------
    # Excluir registro
    # -------------------------------------------------
    cur.execute("DELETE FROM horas WHERE id = %s", (id,))
    con.commit()
    con.close()

    return redirect('/relatorios')

# -------- ADMIN - GERENCIAR PROJETOS --------
@app.route("/admin_projetos")
def admin_projetos():
    if session.get("perfil") not in ["admin", "comum"]:
        return redirect("/")

    def pct(v):
        try:
            v = int(v or 0)
        except:
            v = 0
    
        if v == 100:
            return """
            <span style="
                color:#15803d;
                background:#dcfce7;
                padding:3px 8px;
                border-radius:8px;
                font-weight:bold;
            ">
                🏁 100%
            </span>
            """
    
        elif v >= 50:
            return f"""
            <span style="
                color:#a16207;
                background:#fef3c7;
                padding:3px 8px;
                border-radius:8px;
                font-weight:bold;
            ">
                {v}%
            </span>
            """
    
        else:
            return f"""
            <span style="
                color:#b91c1c;
                background:#fee2e2;
                padding:3px 8px;
                border-radius:8px;
                font-weight:bold;
            ">
                {v}%
            </span>
            """
            
    conn = get_db()
    cur = conn.cursor()

    # =============================
    # 1) TOTAL DE REGISTROS
    # =============================
    cur.execute("SELECT COUNT(*) AS total FROM projeto_paint")
    total_paint = cur.fetchone()["total"]

    cur.execute("SELECT COUNT(*) AS total FROM os")
    total_os = cur.fetchone()["total"]

    # =============================
    # 2) TOTAL HH (soma hh_atual dos projetos)
    # =============================
    cur.execute("SELECT SUM(COALESCE(hh_atual,0)) AS total_hh FROM projeto_paint")
    total_hh = cur.fetchone()["total_hh"] or 0

    # =============================
    # 3) HH executadas
    # =============================
    cur.execute("""
        SELECT SUM(duracao_minutos) AS minutos
        FROM horas
    """)
    total_exec_min = cur.fetchone()["minutos"] or 0

    exec_hh = total_exec_min // 60
    exec_mm = total_exec_min % 60
    total_exec_hhmm = f"{int(exec_hh):02d}:{int(exec_mm):02d}"

    total_hh_min = int(total_hh) * 60
    percentual_global = (total_exec_min / total_hh_min * 100.0) if total_hh_min > 0 else 0
    percentual_global_fmt = f"{percentual_global:.2f}%"

    # =============================
    # 4) LISTAR PROJETOS PAINT
    # =============================
    cur.execute("SELECT * FROM projeto_paint ORDER BY item_paint")
    paint_rows = cur.fetchall()

    # ---- horas executadas por item_paint (1 query só) ----
    cur.execute("""
        SELECT 
            item_paint,
            SUM(duracao_minutos) AS minutos
        FROM horas
        GROUP BY item_paint
    """)

    horas_por_paint = {
        row["item_paint"]: row["minutos"] or 0
        for row in cur.fetchall()
    }

    # =============================
    # 5) LISTAR OS
    # =============================
    cur.execute("SELECT * FROM os ORDER BY codigo")
    os_rows = cur.fetchall()

    # =============================
    # HORAS EXECUTADAS POR OS
    # =============================
    cur.execute("""
        SELECT
            os_codigo,
            SUM(COALESCE(duracao_minutos,0)) AS minutos
        FROM horas
        WHERE os_codigo IS NOT NULL
          AND os_codigo <> ''
        GROUP BY os_codigo
    """)
    
    horas_por_os = {
        row["os_codigo"]: row["minutos"] or 0
        for row in cur.fetchall()
    }

    # =============================
    # MAPA DE OS POR ITEM_PAINT
    # =============================
    os_por_item = {}
    
    for osr in os_rows:
        item = osr["item_paint"]
    
        if item not in os_por_item:
            os_por_item[item] = []
    
        codigo = osr["codigo"] or ""
        unidade = osr["unidade"] or ""
    
        texto = codigo
    
        if unidade:
            texto += f" | {unidade}"
    
        os_por_item[item].append(texto)

    paint_data = []

    for r in paint_rows:
        minutos = horas_por_paint.get(r["item_paint"], 0)

        hh = minutos // 60
        mm = minutos % 60
        soma = f"{hh:02d}:{mm:02d}"

        percentual_fmt = (
        f"{((minutos / 60) / r['hh_atual'] * 100):.2f}%"
        if r["hh_atual"] else "0%"
        )

        lista_os = os_por_item.get(r["item_paint"], [])
        paint_data.append({
        "classificacao": r["classificacao"],
        "item_paint": r["item_paint"],
        "os_list": ", ".join(lista_os),
        "tipo_atividade": r["tipo_atividade"],
        "objeto": r["objeto"],
        "objetivo_geral": r["objetivo_geral"],
        "dt_ini": fmt(r["dt_ini"]),
        "dt_fim": fmt(r["dt_fim"]),
        "hh_atual": r["hh_atual"],
        "hh_exec": soma,
        "percentual": percentual_fmt,
        "obs": r["obs"] or ""
        })
    
    os_data = []

    for r in os_rows:
    
        data_fim_prazo = (
            r["dt_previsao_fim"]
            if r["dt_previsao_fim"]
            else r["rf_dt_envio_sup"]
        )
        
        prazo, restante = calcular_prazo(
            r["dt_inicio"],
            data_fim_prazo,
            r["dt_conclusao"]
        )
    
        minutos = horas_por_os.get(r["codigo"], 0)
    
        hh = minutos // 60
        mm = minutos % 60
    
        hh_exec = f"{hh:02d}:{mm:02d}"
    
        dt_fim = r["dt_previsao_fim"]
        if not dt_fim:
            dt_fim = r["rf_dt_envio_sup"]
    
        os_data.append({
            "codigo": r["codigo"],
            "item_paint": r["item_paint"],
            "resumo": r["resumo"],
            "unidade": r["unidade"],
            "coordenacao": r["coordenacao"],
            "equipe": r["equipe"],
            "observacao": r["observacao"],
            "status": r["status"],
    
            "plan0100": r["plan0100"],
            "exec0100": r["exec0100"],
            "rp0100": r["rp0100"],
            "rf0100": r["rf0100"],
    
            "hh_exec": hh_exec,
    
            "dt_inicio": fmt(r["dt_inicio"]) if r["dt_inicio"] else "",
            "dt_fim": fmt(dt_fim) if dt_fim else "",
    
            "prazo": prazo,
            "restante": restante,
    
            "dt_conclusao": fmt(r["dt_conclusao"])
        })

    # =============================
    # 6) HTML
    # =============================
    def hh_from_hours_integer(h):
        try:
            h = int(h or 0)
        except:
            h = 0
        return f"{h:02d}:00"

    total_hh_display = hh_from_hours_integer(total_hh)

    html = """
    <style>
        body, html { margin:0; padding:0; width:100vw; }
        .container, #content { width:100% !important; max-width:100% !important; margin:0 !important; padding:10px 20px !important; }
        table {
            width:100%;
            border-collapse:separate;
            border-spacing:0;
            overflow:hidden;
            border-radius:14px;
            background:white;
            box-shadow:0 4px 16px rgba(0,0,0,.08);
        }
        
        table th {
            background:linear-gradient(
                90deg,
                #2563eb,
                #3b82f6
            );
            color:white;
            font-weight:600;
            padding:12px;
        }
        
        table td {
            padding:10px;
            border-bottom:1px solid #e5e7eb;
        }
        
        table tr:hover {
            background:#eff6ff;
        }
        
        .busca {
            margin:12px 0 20px 0;
        }
        
        .busca input {
            width:350px;
            max-width:100%;
            padding:10px 14px;
            border:1px solid #d1d5db;
            border-radius:10px;
        }

        .dashboard-card{
            position:relative;
            padding:14px 18px;
            border-radius:16px;
            text-align:center;
            flex:1;
            min-width:180px;
        
            box-shadow:
                0 6px 16px rgba(0,0,0,.08);
        
            transition:all .25s ease;
        }
        
        .dashboard-card:hover{
            transform:translateY(-4px);
            box-shadow:
                0 12px 28px rgba(0,0,0,.15);
        }
        
        .dashboard-card::before{
            content:'';
            position:absolute;
            top:0;
            left:0;
            right:0;
            height:5px;
            border-radius:16px 16px 0 0;
        }
        
        .card-icon{
            font-size:28px;
            margin-bottom:4px;
        }
        
        .card-title{
            font-size:14px;
            font-weight:600;
            text-transform:uppercase;
            letter-spacing:.5px;
            margin-bottom:4px;
        }
        
        .card-value{
            font-size:28px;
            font-weight:700;
        }
        
        .card-sub{
            margin-top:6px;
            color:#475569;
            font-size:12px;
        }
        
        .paint-card{
            background:linear-gradient(135deg,#dbeafe,#bfdbfe);
        }
        
        .paint-card::before{
            background:#2563eb;
        }
        
        .os-card{
            background:linear-gradient(135deg,#dcfce7,#bbf7d0);
        }
        
        .os-card::before{
            background:#16a34a;
        }
        
        .hh-card{
            background:linear-gradient(135deg,#e0f2fe,#bae6fd);
        }
        
        .hh-card::before{
            background:#0284c7;
        }
        
        .exec-card{
            background:linear-gradient(135deg,#ffedd5,#fed7aa);
        }
        
        .exec-card::before{
            background:#ea580c;
        }
        
        .gauge-card{
            background:linear-gradient(135deg,#eef2ff,#dbeafe);
        }
        
        .gauge-card::before{
            background:#4f46e5;
        }
       
    </style>
    <h2>Gerenciar Projetos</h2>
    <div style='display:flex; gap:20px; margin-bottom:18px; flex-wrap:wrap;'>
    """

    # === cards + gauge ===
    # garantir percent 0..100
    percent = max(0.0, min(100.0, percentual_global))
    # parâmetros do SVG
    import math
    circumference = 2 * math.pi * 30
    dash = (percent / 100.0) * circumference

    html += f"""
    <div style="display:flex; gap:20px; margin-bottom:25px; align-items:stretch; flex-wrap:wrap;">
    
        <div class="dashboard-card paint-card">
            <div class="card-icon">📋</div>
            <div class="card-title">Total PAINT</div>
            <div class="card-value">{total_paint}</div>
        </div>
    
        <div class="dashboard-card os-card">
            <div class="card-icon">🛠️</div>
            <div class="card-title">Total OS</div>
            <div class="card-value">{total_os}</div>
        </div>
    
        <div class="dashboard-card hh-card">
            <div class="card-icon">⏳</div>
            <div class="card-title">HH Planejado</div>
            <div class="card-value" style="font-size:26px;">
                {total_hh_display}
            </div>
            <div class="card-sub">
                soma de hh_atual dos projetos
            </div>
        </div>
    
        <div class="dashboard-card exec-card">
            <div class="card-icon">⚡</div>
            <div class="card-title">HH Executadas</div>
            <div class="card-value" style="font-size:26px;">
                {total_exec_hhmm}
            </div>
            <div class="card-sub">
                total registrado
            </div>
        </div>
    
        <div class="dashboard-card gauge-card"
             style="width:250px; min-width:250px;">
    
            <div class="card-icon">📈</div>
    
            <div class="card-title">
                % Executado
            </div>
    
            <svg width='140'
                 height='140'
                 viewBox='0 0 140 140'
                 style='display:block;margin:auto'>
    
                <defs>
                    <linearGradient id='gaugeGrad'
                                    x1='0%'
                                    y1='0%'
                                    x2='100%'
                                    y2='0%'>
    
                        <stop offset='0%'
                              stop-color='#2563eb'/>
    
                        <stop offset='100%'
                              stop-color='#06b6d4'/>
                    </linearGradient>
                </defs>
    
                <g transform='translate(70,70)'>
    
                    <circle
                        r='50'
                        fill='transparent'
                        stroke='#c7d2fe'
                        stroke-width='16'/>
    
                    <circle
                        r='50'
                        fill='transparent'
                        stroke='url(#gaugeGrad)'
                        stroke-width='16'
                        stroke-dasharray='{(percent/100)*(2*3.1416*50):.2f} {(2*3.1416*50)-((percent/100)*(2*3.1416*50)):.2f}'
                        stroke-linecap='round'
                        transform='rotate(-90)' />
    
                    <text x='0'
                          y='8'
                          text-anchor='middle'
                          font-size='22'
                          font-weight='700'
                          fill='#1e40af'>
    
                        {percent:.2f}%
    
                    </text>
    
                </g>
    
            </svg>
    
            <div class="card-sub">
                {percentual_global_fmt} do total planejado
            </div>
    
        </div>
    
    </div>
    """

    # PAINT Table
    html += """
    <h3>Projetos PAINT</h3>
    <div class="busca">
    <input type='text'
           id='searchPaint'
           onkeyup="filterTable('searchPaint','paintTable')"
           placeholder='Pesquisar projeto...'>
    </div>
    <table id='paintTable'>
        <tr>
            <th>Classificação</th>
            <th>Item</th>
            <th>O.S</th>
            <th>Tipo</th><th>Objeto</th><th>Objetivo Geral</th>
            <th>Início</th><th>Fim</th><th>HH Atual</th><th>HH Executada</th><th>% Executado</th><th>Obs.</th>
        </tr>
    """
    for r in paint_data:
        html += f"""
        <tr>
            <td>{r['classificacao']}</td>
            <td>{r['item_paint']}</td>
            <td>{r['os_list']}</td>
            <td>{r['tipo_atividade']}</td>
            <td>{r['objeto']}</td><td>{r['objetivo_geral']}</td><td>{r['dt_ini']}</td><td>{r['dt_fim']}</td>
            <td>{r['hh_atual']}</td><td>{r['hh_exec']}</td><td>{r['percentual']}</td><td>{r['obs']}</td>
        </tr>
        """
    html += "</table>"

    # OS Table
    html += """
    <h3>Ordens de Serviço (OS)</h3>
    <div class="busca"><input type='text' id='searchOS' onkeyup="filterTable('searchOS','osTable')" placeholder='Pesquisar O.S...'></div>
    <table id='osTable'>
        <tr>
            <th>Código</th><th>Item PAINT</th><th>Resumo</th><th>Unidade</th><th>Coordenação</th>
            <th>Equipe</th><th>Observação</th><th>Status</th><th>PLAN</th><th>EXEC</th>
            <th>RP</th><th>RF</th><th>HR.EXEC</th><th>Início</th><th>Fim</th><th>Prazo</th><th>Restante</th><th style="min-width:90px;">Conclusão</th>
        </tr>
    """
    for r in os_data:
        html += f"""
        <tr>
            <td>{r['codigo']}</td><td>{r['item_paint']}</td><td>{r['resumo']}</td><td>{r['unidade']}</td>
            <td>{r['coordenacao']}</td><td>{r['equipe']}</td><td>{r['observacao']}</td><td>{r['status']}</td>
            <td>{pct(r['plan0100'])}</td><td>{pct(r['exec0100'])}</td><td>{pct(r['rp0100'])}</td><td>{pct(r['rf0100'])}</td>
            <td style="font-weight:bold;">{r['hh_exec']}</td>
            <td>{r['dt_inicio']}</td><td>{r['dt_fim']}</td><td>{r['prazo']}</td><td>{r['restante']}</td><td style="min-width:90px;">{r['dt_conclusao']}</td>
        </tr>
        """
    html += "</table>"

    # JS filter
    html += """
    <script>
    function filterTable(inputId, tableId) {
        var input = document.getElementById(inputId);
        var filter = input.value.toLowerCase();
        var table = document.getElementById(tableId);
        var tr = table.getElementsByTagName("tr");
        for (var i = 1; i < tr.length; i++) {
            var tds = tr[i].getElementsByTagName("td");
            var found = false;
            for (var j = 0; j < tds.length; j++) {
                if (tds[j] && tds[j].innerText.toLowerCase().indexOf(filter) > -1) {
                    found = true; break;
                }
            }
            tr[i].style.display = found ? "" : "none";
        }
    }
    </script>
    """

    return render_template_string(
    BASE.replace("{% block content %}{% endblock %}", html),
    user=session["user"],
    perfil=session["perfil"]
)

@app.route('/visao')
def visao_consolidada():
    if 'user' not in session:
        return redirect('/')

    import json
    con = get_db()
    cur = con.cursor()

    MESES = [
        ("01", "janeiro"), ("02", "fevereiro"), ("03", "marco"),
        ("04", "abril"), ("05", "maio"), ("06", "junho"),
        ("07", "julho"), ("08", "agosto"), ("09", "setembro"),
        ("10", "outubro"), ("11", "novembro"), ("12", "dezembro"),
    ]

    # ============================================================
    # TABELA 1 – HORAS POR COLABORADOR
    # ============================================================
    selects_mes = []
    for num, nome in MESES:
        selects_mes.append(
            f"""
            SUM(CASE WHEN EXTRACT(MONTH FROM h.data) = {int(num)}
                THEN h.duracao_minutos ELSE 0 END) AS {nome}
            """
        )

    sql_colab = f"""
        SELECT c.nome,
               {",".join(selects_mes)},
               SUM(h.duracao_minutos) AS total
        FROM horas h
        JOIN colaboradores c ON c.id = h.colaborador_id
        GROUP BY c.nome
        ORDER BY c.nome
    """

    cur.execute(sql_colab)
    tabela_colab = cur.fetchall()

    total_colab = {nome: 0 for _, nome in MESES}
    total_colab["total"] = 0

    for row in tabela_colab:
        for _, nome in MESES:
            total_colab[nome] += row[nome] or 0
        total_colab["total"] += row["total"] or 0

    # ============================================================
    # TABELA 2 – HORAS POR OS
    # ============================================================
    selects_mes_os = []
    for num, nome in MESES:
        selects_mes_os.append(
            f"""
            SUM(CASE WHEN EXTRACT(MONTH FROM h.data) = {int(num)}
                THEN h.duracao_minutos ELSE 0 END) AS {nome}
            """
        )

    sql_os = f"""
        SELECT o.codigo, o.item_paint, o.resumo,
               p.tipo_atividade, p.objeto, p.objetivo_geral,
               {",".join(selects_mes_os)},
               SUM(h.duracao_minutos) AS total
        FROM horas h
        JOIN os o ON o.codigo = h.os_codigo
        LEFT JOIN projeto_paint p ON p.item_paint = o.item_paint
        GROUP BY o.codigo, o.item_paint, o.resumo,
                 p.tipo_atividade, p.objeto, p.objetivo_geral
        ORDER BY o.item_paint, o.codigo
    """

    cur.execute(sql_os)
    tabela_os = cur.fetchall()

    total_os = {nome: 0 for _, nome in MESES}
    total_os["total"] = 0

    for row in tabela_os:
        for _, nome in MESES:
            total_os[nome] += row[nome] or 0
        total_os["total"] += row["total"] or 0

    # ============================================================
    # GRÁFICO – UMA QUERY SÓ (🔥 ganho grande)
    # ============================================================
    cur.execute("""
        SELECT EXTRACT(MONTH FROM data) AS mes,
               SUM(duracao_minutos) AS minutos
        FROM horas
        GROUP BY mes
        ORDER BY mes
    """)

    mapa = {int(r["mes"]): round((r["minutos"] or 0) / 60, 2) for r in cur.fetchall()}
    totais_mensais = [mapa.get(i, 0) for i in range(1, 13)]
    labels_meses = [nome.capitalize() for _, nome in MESES]

    con.close()

    # ---------------------------------------------------------------------- #
    #                    HTML – RENDERIZAÇÃO                                #
    # ---------------------------------------------------------------------- #

    html = """
    <h2>Visão Consolidada</h2>

    <div class='card'>
        <h3>Horas por Colaborador</h3>
        <input id='filtroColab' onkeyup='filtrar("tabelaColab","filtroColab")' placeholder='Pesquisar colaborador...'>
        <table id='tabelaColab'>
            <thead>
                <tr>
                    <th>Nome</th>
    """

    for _, nome in MESES:
        html += f"<th>{nome.capitalize()}</th>"

    html += "<th>Total Geral</th></tr></thead><tbody>"

    # ---- Corpo ----
    for row in tabela_colab:
        html += "<tr>"
        html += f"<td>{row['nome']}</td>"
        for _, nome in MESES:
            minutos = row[nome] or 0
            html += f"<td>{minutos//60:02d}:{minutos%60:02d}</td>"
        tg = row["total"] or 0
        html += f"<td><b>{tg//60:02d}:{tg%60:02d}</b></td>"
        html += "</tr>"

    # ---- Linha TOTALIZADORA ----
    html += "<tr style='font-weight:bold;background:#eef;'>"
    html += "<td>TOTAL</td>"
    for _, nome in MESES:
        m = total_colab[nome]
        html += f"<td>{m//60:02d}:{m%60:02d}</td>"
    t = total_colab["total"]
    html += f"<td>{t//60:02d}:{t%60:02d}</td>"
    html += "</tr>"

    html += "</tbody></table></div>"
    
    # ------------------------- TABELA 2 (OS) -------------------------
    html += """
    <div class='card'>
        <h3>Horas por O.S</h3>
        <input id='filtroOS' onkeyup='filtrar("tabelaOS","filtroOS")' placeholder='Pesquisar OS / PAINT / Atividade...'>
        <table id='tabelaOS'>
            <thead>
                <tr>
                    <th>Código OS</th>
                    <th>Item PAINT</th>
                    <th>Resumo</th>
    """

    for _, nome in MESES:
        html += f"<th>{nome.capitalize()}</th>"

    html += "<th>Total Geral</th></tr></thead><tbody>"

    # ---- Corpo ----
    for row in tabela_os:
        html += "<tr>"
        html += f"<td>{row['codigo']}</td>"
        html += f"<td>{row['item_paint']}</td>"
        html += f"<td>{row['resumo'] or ''}</td>"

        for _, nome in MESES:
            minutos = row[nome] or 0
            html += f"<td>{minutos//60:02d}:{minutos%60:02d}</td>"

        tg = row["total"] or 0
        html += f"<td><b>{tg//60:02d}:{tg%60:02d}</b></td>"
        html += "</tr>"

    # ---- TOTALIZADOR ----
    html += "<tr style='font-weight:bold;background:#eef;'>"
    html += "<td colspan='3'>TOTAL</td>"
    for _, nome in MESES:
        m = total_os[nome]
        html += f"<td>{m//60:02d}:{m%60:02d}</td>"
    t = total_os["total"]
    html += f"<td>{t//60:02d}:{t%60:02d}</td>"
    html += "</tr>"

    html += "</tbody></table></div>"

    # Filtro JS
    html += """
    <script>
    function filtrar(idTabela, idFiltro) {
        let filtro = document.getElementById(idFiltro).value.toLowerCase();
        let linhas = document.getElementById(idTabela).getElementsByTagName("tr");

        for (let i = 1; i < linhas.length; i++) {
            let texto = linhas[i].innerText.toLowerCase();
            linhas[i].style.display = texto.includes(filtro) ? "" : "none";
        }
    }
    </script>
    """

    # -------------------- FILTROS (LISTAS) --------------------
    cur = get_db().cursor()

    cur.execute("SELECT DISTINCT nome FROM colaboradores ORDER BY nome")
    lista_colab = [r["nome"] for r in cur.fetchall()]
    
    cur.execute("SELECT DISTINCT item_paint FROM os WHERE item_paint IS NOT NULL ORDER BY item_paint")
    lista_paint = [r["item_paint"] for r in cur.fetchall()]
    
    cur.execute("SELECT DISTINCT codigo FROM os ORDER BY codigo")
    lista_os = [r["codigo"] for r in cur.fetchall()]

    f_colab = request.args.get("colaborador")
    f_paint = request.args.get("item_paint")
    f_os = request.args.get("os")

    filtros = []
    params = {}

    if f_colab:
        filtros.append("c.nome = %(colab)s")
        params["colab"] = f_colab
    
    if f_paint:
        filtros.append("o.item_paint = %(paint)s")
        params["paint"] = f_paint
    
    if f_os:
        filtros.append("o.codigo = %(os)s")
        params["os"] = f_os
    
    where_sql = ""
    if filtros:
        where_sql = "WHERE " + " AND ".join(filtros)


    # ---------------------- GRÁFICO (TOTAL MENSAL) ----------------------
    # Prepara lista de totais mensais (em horas float)
    totais_mensais = []

    for num, _ in MESES:
        where_mes = "AND" if where_sql else "WHERE"

        cur.execute(f"""
            SELECT
                SUM(h.duracao_minutos) AS minutos
            FROM horas h
            LEFT JOIN colaboradores c ON c.id = h.colaborador_id
            LEFT JOIN os o ON o.codigo = h.os_codigo
            {where_sql}
            {where_mes} EXTRACT(MONTH FROM h.data) = {int(num)}
        """, params)

        minutos = cur.fetchone()["minutos"] or 0
        totais_mensais.append(round(minutos / 60, 2))

        labels_meses = [nome.capitalize() for _, nome in MESES]
    html += f"""
<div class='card'>
    <h3>Total de Horas por Mês</h3>

    <form method="get" style="margin-bottom:15px;">
        <label>Colaborador:</label>
        <select name="colaborador">
            <option value="">Todos</option>
            {''.join(f"<option {'selected' if f_colab==c else ''}>{c}</option>" for c in lista_colab)}
        </select>

        <label>Item PAINT:</label>
        <select name="item_paint">
            <option value="">Todos</option>
            {''.join(f"<option {'selected' if f_paint==p else ''}>{p}</option>" for p in lista_paint)}
        </select>

        <label>OS:</label>
        <select name="os">
            <option value="">Todas</option>
            {''.join(f"<option {'selected' if f_os==o else ''}>{o}</option>" for o in lista_os)}
        </select>

        <button class="btn">Filtrar</button>
    </form>

    <canvas id="graficoHoras"></canvas>
</div>

<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-datalabels"></script>

<script>
new Chart(document.getElementById('graficoHoras'), {{
    type: 'bar',
    data: {{
        labels: {json.dumps(labels_meses)},
        datasets: [{{
            label: 'Total de horas',
            data: {json.dumps(totais_mensais)},
            borderWidth: 2
        }}]
    }},
    plugins: [ChartDataLabels],
    options: {{
        responsive: true,
        plugins: {{
            datalabels: {{
                anchor: 'end',
                align: 'top'
            }},
            tooltip: {{
                enabled: false
            }}
        }},
        scales: {{
            y: {{
                beginAtZero: true,
                title: {{
                    display: true,
                    text: 'Horas'
                }}
            }}
        }}
    }}
}});
</script>
"""

    return render_template_string(BASE.replace("{% block content %}{% endblock %}", html),
                                  user=session["user"], perfil=session["perfil"])

@app.route('/export')
def export_csv():
    if 'user' not in session or session["perfil"] != "admin":
        return redirect('/')

    import csv, io

    mes = request.args.get("mes")

    if not mes:
        return "Selecione um mês para exportar."

    con = get_db()
    cur = con.cursor()

    cur.execute("""
        SELECT
            h.id AS hora_id,
            c.nome AS colaborador,
            h.data,
            h.item_paint,
            h.os_codigo,
            h.atividade,
            h.duracao,
            h.duracao_minutos,
            h.observacoes,

            string_agg(r.chave, ', ') AS requisicoes,
            COUNT(r.id) AS qtd_requisicoes,
            COALESCE(SUM(r.valor_requisicao), 0) AS valor_total_requisicoes,

            MIN(r.data_inicio) AS data_inicio_requisicao,
            MAX(r.data_fim) AS data_fim_requisicao,
            string_agg(DISTINCT r.status_analise, ', ') AS status_requisicao,
            string_agg(DISTINCT r.tipo, ', ') AS tipo_requisicao,
            string_agg(DISTINCT r.criterio, ', ') AS criterio_requisicao

        FROM horas h
        JOIN colaboradores c ON c.id = h.colaborador_id
        LEFT JOIN horas_requisicoes hr ON hr.hora_id = h.id
        LEFT JOIN requisicoes r ON r.id = hr.requisicao_id

        WHERE EXTRACT(MONTH FROM h.data) = %s

        GROUP BY
            h.id, c.nome, h.data,
            h.item_paint, h.os_codigo, h.atividade,
            h.duracao, h.duracao_minutos, h.observacoes

        ORDER BY h.data
    """, (mes,))

    rows = cur.fetchall()
    con.close()

    si = io.StringIO()
    cw = csv.writer(si, delimiter=";")

    cw.writerow([
        "Hora ID", "Colaborador", "Data",
        "Item PAINT", "OS", "Atividade",
        "Duração", "Minutos", "Obs",
        "Requisições", "Qtd", "Valor Total",
        "Data Início", "Data Fim",
        "Status", "Tipo", "Critério"
    ])

    for r in rows:
        data_fmt = r["data"].strftime("%d/%m/%Y") if r["data"] else ""

        cw.writerow([
            r["hora_id"],
            r["colaborador"],
            data_fmt,
            r["item_paint"],
            r["os_codigo"],
            r["atividade"],
            r["duracao"],
            r["duracao_minutos"],
            r["observacoes"],
            r["requisicoes"] or "",
            r["qtd_requisicoes"] or 0,
            fmt_br(r["valor_total_requisicoes"] or 0),
            r["data_inicio_requisicao"],
            r["data_fim_requisicao"],
            r["status_requisicao"],
            r["tipo_requisicao"],
            r["criterio_requisicao"],
        ])

    output = io.BytesIO()
    output.write("\ufeff".encode("utf-8"))
    output.write(si.getvalue().encode("utf-8"))
    output.seek(0)

    return send_file(
        output,
        mimetype="text/csv",
        as_attachment=True,
        download_name=f"horas_mes_{mes}.csv"
    )

@app.route('/export_minhas')
def export_minhas():
    if 'user' not in session:
        return redirect('/')

    import csv, io
    from datetime import datetime

    user_id = session["user_id"]

    con = get_db()
    cur = con.cursor()

    cur.execute("""
        SELECT
            h.id AS hora_id,
            c.nome AS colaborador,
            h.data,
            h.item_paint,
            h.os_codigo,
            h.atividade,
            h.duracao,
            h.duracao_minutos,
            h.observacoes,

            string_agg(r.chave, ', ') AS requisicoes,
            COUNT(r.id)               AS qtd_requisicoes,
            COALESCE(SUM(r.valor_requisicao), 0) AS valor_total_requisicoes,

            MIN(r.data_inicio)        AS data_inicio_requisicao,
            MAX(r.data_fim)           AS data_fim_requisicao,
            string_agg(DISTINCT r.status_analise, ', ') AS status_requisicao,
            string_agg(DISTINCT r.tipo, ', ')            AS tipo_requisicao,
            string_agg(DISTINCT r.criterio, ', ')        AS criterio_requisicao

        FROM horas h
        JOIN colaboradores c ON c.id = h.colaborador_id
        LEFT JOIN horas_requisicoes hr ON hr.hora_id = h.id
        LEFT JOIN requisicoes r ON r.id = hr.requisicao_id

        WHERE h.colaborador_id = %s

        GROUP BY
            h.id, c.nome, h.data,
            h.item_paint, h.os_codigo, h.atividade,
            h.duracao, h.duracao_minutos, h.observacoes

        ORDER BY h.data;
    """, (user_id,))

    rows = cur.fetchall()
    con.close()

    si = io.StringIO()
    cw = csv.writer(si, delimiter=";")

    cw.writerow([
        "Hora ID", "Colaborador", "Data",
        "Item PAINT", "OS", "Atividade",
        "Duração", "Minutos", "Obs",
        "Requisições", "Qtd Requisições", "Valor Total",
        "Data Início Req", "Data Fim Req",
        "Status Req", "Tipo Req", "Critério Req"
    ])

    for r in rows:
        try:
            data_fmt = r["data"].strftime("%d/%m/%Y")
        except:
            data_fmt = r["data"]

        cw.writerow([
            r["hora_id"],
            r["colaborador"],
            data_fmt,
            r["item_paint"],
            r["os_codigo"],
            r["atividade"],
            r["duracao"],
            r["duracao_minutos"],
            r["observacoes"],
            r["requisicoes"] or "",
            r["qtd_requisicoes"] or 0,
            fmt_br(r["valor_total_requisicoes"] or 0),
            r["data_inicio_requisicao"],
            r["data_fim_requisicao"],
            r["status_requisicao"],
            r["tipo_requisicao"],
            r["criterio_requisicao"],
        ])

    output = io.BytesIO()
    output.write("\ufeff".encode("utf-8"))
    output.write(si.getvalue().encode("utf-8"))
    output.seek(0)

    return send_file(
        output,
        mimetype="text/csv",
        as_attachment=True,
        download_name="minhas_horas.csv"
    )

def minutos_para_hhmm(minutos):
    horas = minutos // 60
    mins = minutos % 60
    return f"{int(horas):02d}:{int(mins):02d}"

@app.route('/export_preventivas')
def export_preventivas():
    if 'user' not in session or session['perfil'] != 'admin':
        return redirect('/')

    import csv, io
    from datetime import datetime, date
    from collections import defaultdict
    from flask import Response

    con = get_db()
    cur = con.cursor()

    cur.execute("""
    SELECT
        r.id AS requisicao_id,
        r.chave,
        r.valor_requisicao,
        r.status_analise,
        r.tipo,
        r.criterio,
        r.os_codigo,
        r.data_inicio,
        r.data_fim,

        c.nome AS colaborador,

        h.data,
        h.duracao_minutos

        FROM requisicoes r
    
        JOIN colaboradores c ON c.id = r.servidor_id      -- 👈 garante que está atribuída
        LEFT JOIN horas_requisicoes hr ON hr.requisicao_id = r.id
        LEFT JOIN horas h ON h.id = hr.hora_id
    
        WHERE r.servidor_id IS NOT NULL                    -- 👈 filtro explícito
    
        ORDER BY r.id, h.data
    """)


    rows = cur.fetchall()
    con.close()

    # ---------------- AGRUPAR POR REQUISIÇÃO ----------------
    grupos = defaultdict(lambda: {
        "chave": "",
        "valor": 0,
        "status": "",
        "tipo": "",
        "criterio": "",
        "os": "",
        "colaborador": "",
        "data_inicio": "",
        "data_fim": "",
        "datas": [],
        "duracao_total_min": 0
    })

    for r in rows:
        g = grupos[r["requisicao_id"]]

        g["chave"] = r["chave"]
        g["valor"] = r["valor_requisicao"] or 0
        g["status"] = r["status_analise"]
        g["tipo"] = r["tipo"]
        g["criterio"] = r["criterio"]
        g["os"] = r["os_codigo"]
        g["colaborador"] = r["colaborador"]
        g["data_inicio"] = r["data_inicio"]
        g["data_fim"] = r["data_fim"]

        # horas (opcional)
        if r["data"]:
            if isinstance(r["data"], (datetime, date)):
                data_fmt = r["data"].strftime("%d/%m/%Y")
            else:
                data_fmt = str(r["data"])

            g["datas"].append(data_fmt)
            g["duracao_total_min"] += r["duracao_minutos"] or 0

    # ---------------- GERAR CSV ----------------
    output = io.StringIO()
    output.write("\ufeff")  # BOM Excel
    writer = csv.writer(output, delimiter=";")

    writer.writerow([
        "Chave Requisição",
        "Valor Requisição",
        "Colaborador",
        "Data Início",
        "Data Fim",
        "Datas Trabalhadas",
        "Horas Totais",
        "Status",
        "Tipo",
        "Critério",
        "OS"
    ])

    for g in grupos.values():
        duracao_total = minutos_para_hhmm(g["duracao_total_min"])

        writer.writerow([
            g["chave"],
            fmt_br(g["valor"]),                 # <<< formato BR
            g["colaborador"],
            g["data_inicio"],
            g["data_fim"],
            "\n".join(g["datas"]),
            duracao_total,
            g["status"],
            g["tipo"],
            g["criterio"],
            g["os"]
        ])

    return Response(
        output.getvalue(),
        mimetype="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": "attachment; filename=requisicoes.csv"
        }
    )

@app.route("/minhas_delegacoes")
def minhas_delegacoes():
    if "user" not in session:
        return redirect("/")

    if session["perfil"] == "admin":
        return redirect("/requisicoes")

    con = get_db()
    cur = con.cursor()

    limit_param = request.args.get("limit", "100")
    status_param = request.args.get("status")

    if limit_param == "all":
        limite = None
    else:
        try:
            limite = int(limit_param)
        except:
            limite = 100

    sql = """
        SELECT r.*
        FROM requisicoes r
        WHERE r.servidor_id = %s
    """
    params = [session["user_id"]]

    if status_param:
        sql += " AND r.status_analise = %s "
        params.append(status_param)

    sql += " ORDER BY r.data_inicio DESC NULLS LAST "

    if limite:
        sql += " LIMIT %s "
        params.append(limite)

    cur.execute(sql, tuple(params))
    requisicoes = cur.fetchall()
    con.close()

    # ======================================================
    # CHECKLIST E PDFs - REUTILIZA CACHE DA ROTA PRINCIPAL
    # ======================================================

    if requisicoes:

        # Consulta às planilhas (cache compartilhado)
        checklist_chaves, checklist_fontes = carregar_checklists_google()

        # Consulta aos PDFs do Drive (cache compartilhado)
        indice_pdfs, consulta_pdfs_ok = carregar_pdfs_checklist_drive()

        for r in requisicoes:

            # Status do checklist: sim, nao ou indisponivel
            r["checklist_status"] = verificar_checklist_requisicao(
                r,
                checklist_chaves,
                checklist_fontes
            )

            # PDFs correspondentes à requisição
            r["pdf_checklist"] = localizar_pdf_requisicao(
                r,
                indice_pdfs
            )
            r["pdf_checklist_consulta_ok"] = consulta_pdfs_ok

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", """
<h2>Minhas Requisições Delegadas</h2>

<style>
/* ================= CORES DOS STATUS ================= */

tr.andamento td {
    background-color: #ffe5e5;
}

tr.analisando td {
    background-color: #fff7cc;
}

tr.analisado td {
    background-color: #e5ffe5;
}

/* Indicadores na chave */
tr.andamento td:first-child::before {
    content: "🔴 ";
}

tr.analisando td:first-child::before {
    content: "🟡 ";
}

tr.analisado td:first-child::before {
    content: "🟢 ";
}

/* ================= BOTÕES DE FILTRO ================= */

.btn.andamento {
    background: #d9534f;
    color: #fff;
}

.btn.analisando {
    background: #f0ad4e;
    color: #000;
}

.btn.analisado {
    background: #5cb85c;
    color: #fff;
}

.btn.all {
    background: #0275d8;
    color: #fff;
}

.delegacoes-filtros .btn.ativo {
    outline: 2px solid #000;
    font-weight: bold;
}

/* ================= FILTROS ================= */

.delegacoes-filtros {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    margin-bottom: 15px;
}

.delegacoes-filtros input {
    flex: 1 1 260px;
    min-width: 220px;
    max-width: 100%;
    width: auto;
    box-sizing: border-box;
    padding: 9px 11px;
    height: 38px;
}

/* ================= TABELA ================= */

.table-container {
    width: 100%;
    max-width: 100%;
    overflow-x: auto;
    overflow-y: auto;
    margin-top: 10px;
    border: 1px solid #e2e5e9;
    border-radius: 8px;
}

.tabela-delegacoes {
    width: 1580px;
    min-width: 1580px;
    table-layout: fixed;
    border-collapse: separate;
    border-spacing: 0;
}

/* Células */
.tabela-delegacoes th,
.tabela-delegacoes td {
    box-sizing: border-box;
    padding: 8px 7px;
    border-bottom: 1px solid #e5e7eb;
    vertical-align: middle;
    text-align: left;
}

/* Cabeçalho fixo */
.tabela-delegacoes th {
    position: sticky;
    top: 0;
    background: #dce8fb;
    z-index: 4;
    white-space: nowrap;
    height: 42px;
}

/* Primeira coluna congelada */
.tabela-delegacoes th:first-child,
.tabela-delegacoes td:first-child {
    position: sticky;
    left: 0;
    z-index: 3;
    font-weight: bold;
}

/* Cabeçalho da primeira coluna acima das demais */
.tabela-delegacoes th:first-child {
    z-index: 6;
    background: #dce8fb;
}

/* Preserva as cores dos status na coluna congelada */
.tabela-delegacoes tr.andamento td:first-child {
    background: #ffe5e5;
}

.tabela-delegacoes tr.analisando td:first-child {
    background: #fff7cc;
}

.tabela-delegacoes tr.analisado td:first-child {
    background: #e5ffe5;
}

/* Evita conteúdo invadindo outras colunas */
.tabela-delegacoes td {
    overflow: hidden;
}

.tabela-delegacoes td:nth-child(1),
.tabela-delegacoes td:nth-child(4),
.tabela-delegacoes td:nth-child(5) {
    white-space: nowrap;
    text-overflow: ellipsis;
}

/* ================= CAMPOS INLINE ================= */

.tabela-delegacoes input,
.tabela-delegacoes select {
    display: block;
    width: 100%;
    min-width: 0;
    max-width: 100%;
    height: 34px;
    box-sizing: border-box;
    padding: 5px 7px;
    font-size: 13px;
    margin: 0;
}

/* ================= AÇÕES ================= */

.acoes-delegacao {
    display: flex;
    justify-content: center;
    align-items: center;
    gap: 6px;
    white-space: nowrap;
}

.acao-icone {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 32px;
    height: 32px;
    border: none;
    border-radius: 7px;
    background: #f1f3f5;
    text-decoration: none;
    font-size: 17px;
    cursor: pointer;
    box-sizing: border-box;
}

.acao-icone:hover {
    background: #e2e6ea;
}

.acao-pdf {
    background: #fde8e7;
}

.acao-pdf:hover {
    background: #f8cfcc;
}

/* ================= RESPONSIVIDADE ================= */

@media (max-width: 700px) {
    .delegacoes-filtros {
        align-items: stretch;
    }

    .delegacoes-filtros input {
        flex-basis: 100%;
    }
}
/* INDICADOR DE CHECKLIST */

.checklist-cell {
    text-align: center;
    font-size: 21px;
    font-weight: bold;
    white-space: nowrap;
}

.checklist-ok {
    color: #198754;
}

.checklist-nao {
    color: #dc3545;
}

.checklist-erro {
    color: #e0a000;
}

/* PDF CHECKLIST */

.pdf-checklist-cell {
    text-align: center;
    white-space: nowrap;
    overflow: visible !important;
}

.pdf-lista {
    position: absolute;
    right: 0;
    top: 35px;
    z-index: 100;
    background: white;
    border: 1px solid #ccc;
    border-radius: 8px;
    padding: 10px;
    min-width: 260px;
    max-width: 400px;
    max-height: 250px;
    overflow-y: auto;
    box-shadow: 0 3px 10px rgba(0,0,0,.15);
}

.pdf-lista a {
    display: block;
    padding: 7px;
    color: #333;
    text-decoration: none;
    border-bottom: 1px solid #eee;
    white-space: normal;
    overflow-wrap: anywhere;
}
.pdf-lista a:hover {
    background: #f1f3f5;
}
.pdf-checklist-cell summary {
    list-style: none;
    cursor: pointer;
}
.pdf-checklist-cell summary::-webkit-details-marker {
    display: none;
}
/* INDICADOR DE REVISÃO */

.revisao-badge {
    display: inline-block;
    min-width: 48px;
    padding: 5px 9px;
    border-radius: 6px;
    font-size: 12px;
    font-weight: bold;
    text-align: center;
}

.revisao-sim {
    background: #d1fae5;
    color: #065f46;
    border: 1px solid #198754;
}

.revisao-nao {
    background: #fee2e2;
    color: #991b1b;
    border: 1px solid #dc3545;
}
</style>

<div class="delegacoes-filtros">
    <input type="text"
       id="filtro"
       placeholder="Pesquisar requisições..."
       >

    <button onclick="filtrarStatus('')" class="btn all" id="btn-all">TODOS</button>
    <button onclick="filtrarStatus('ANDAMENTO')" class="btn andamento" id = "btn-andamento" >ANDAMENTO</button>
    <button onclick="filtrarStatus('ANALISANDO')" class="btn analisando" id = "btn-analisando">ANALISANDO</button>
    <button onclick="filtrarStatus('ANALISADO')" class="btn analisado" id = "btn-analisado">ANALISADO</button>
</div>

{% if requisicoes %}
<div class="table-container">
<table class="tabela-delegacoes">
    <colgroup>
        <col style="width:155px">
        <col style="width:105px">
        <col style="width:135px">
        <col style="width:120px">
        <col style="width:120px">
        <col style="width:85px">
        <col style="width:100px">
        <col style="width:110px">
        <col style="width:95px">
        <col style="width:250px">
        <col style="width:105px">
        <col style="width:85px">
        <col style="width:110px">
    </colgroup>
    <tr>
        <th>Chave</th>
        <th>Atribuído</th>
        <th>Status</th>
        <th>Tipo</th>
        <th>Critério</th>
        <th>Nº Nota</th>
        <th>Ofício</th>
        <th>Monit?</th>
        <th>Obs</th>
        <th style="text-align:center;">Ações</th>
        <th style="text-align:center;">Checklist</th>
        <th style="text-align:center;">PDF Checklist</th>
        <th>Revisão</th>
    </tr>
    {% for r in requisicoes %}
    <tr class="{{ r.status_analise|lower }}">
        <td>{{ r.chave }}</td>
        <td>{{ fmt(r.data_inicio) }}</td>
    
        <!-- STATUS -->
        <td>
            <select class="status-select" data-id="{{ r.id }}">
                <option value="ANDAMENTO" {{ "selected" if r.status_analise=="ANDAMENTO" else "" }}>ANDAMENTO</option>
                <option value="ANALISANDO" {{ "selected" if r.status_analise=="ANALISANDO" else "" }}>ANALISANDO</option>
                <option value="ANALISADO" {{ "selected" if r.status_analise=="ANALISADO" else "" }}>ANALISADO</option>
            </select>
        </td>
    
        <td>{{ r.tipo or '' }}</td>
        <td>{{ r.criterio or '' }}</td>
    
        <!-- Nº NOTA -->
        <td>
            <input type="text"
                   value="{{ r.num_nota or '' }}"
                   class="campo-inline"
                   data-id="{{ r.id }}"
                   data-campo="num_nota"
                   style="width:90px;">
        </td>
    
        <!-- OFÍCIO -->
        <td>
            <input type="text"
                   value="{{ r.oficio or '' }}"
                   class="campo-inline"
                   data-id="{{ r.id }}"
                   data-campo="oficio"
                   style="width:100px;">
        </td>
    
        <!-- MONITORAMENTO -->
        <td>
            <select class="campo-inline" data-id="{{ r.id }}" data-campo="monitoramento">
                <option value=""></option>
                <option value="SIM" {{ "selected" if r.monitoramento=="SIM" else "" }}>SIM</option>
                <option value="NÃO" {{ "selected" if r.monitoramento=="NÃO" else "" }}>NÃO</option>
            </select>
        </td>

        <!-- OBSERVAÇÕES -->
        <td>
            <input
                type="text"
                class="campo-inline"
                data-id="{{ r.id }}"
                data-campo="observacoes"
                value="{{ r.observacoes or '' }}"
                style="width:260px;">
        </td>
        
        <td>
            {% set url_pdf = gerar_url_pdf_requisicao(r.chave) %}
        
            <div class="acoes-delegacao">
        
                <a href="/requisicao/{{ r.id }}"
                   class="acao-icone"
                   title="Ver requisição">
                    🔍
                </a>
        
                {% if url_pdf %}
                    <a href="{{ url_pdf }}"
                       target="_blank"
                       rel="noopener noreferrer"
                       class="acao-icone acao-pdf"
                       title="Abrir PDF / folha de rosto">
                        📄
                    </a>
                {% endif %}
            
        </td>

        <!-- CHECKLIST -->
        <td class="checklist-cell" style="text-align:center;">

            {% if r.checklist_status == 'sim' %}

                <span class="checklist-ok"
                      title="Checklist localizado nas planilhas">
                    ✓
                </span>

            {% elif r.checklist_status == 'nao' %}

                <span class="checklist-nao"
                      title="Checklist não localizado">
                    ✕
                </span>

            {% else %}

                <span class="checklist-erro"
                      title="Não foi possível consultar as planilhas">
                    ?
                </span>

            {% endif %}

        </td>

        <!-- PDF CHECKLIST -->
        <td class="pdf-checklist-cell" style="text-align:center;">

            {% if r.pdf_checklist %}

                {% if r.pdf_checklist|length == 1 %}

                    <a href="{{ r.pdf_checklist[0].link }}"
                       target="_blank"
                       rel="noopener noreferrer"
                       class="acao-icone acao-pdf"
                       title="{{ r.pdf_checklist[0].nome }}">
                        📄
                    </a>

                {% else %}

                    <details style="position:relative;">

                        <summary class="acao-icone acao-pdf"
                                 title="Vários PDFs encontrados">
                            📄 {{ r.pdf_checklist|length }}
                        </summary>

                        <div class="pdf-lista">

                            {% for pdf in r.pdf_checklist %}

                                <a href="{{ pdf.link }}"
                                   target="_blank"
                                   rel="noopener noreferrer">
                                    📄 {{ pdf.nome }}
                                </a>

                            {% endfor %}

                        </div>

                    </details>

                {% endif %}

            {% elif not r.pdf_checklist_consulta_ok %}

                <span style="color:#e0a000;"
                      title="Falha na consulta ao Google Drive">
                    ?
                </span>

            {% else %}

                <span style="color:#999;"
                      title="PDF não localizado">
                    —
                </span>

            {% endif %}
        </td>
        
        <!-- REVISÃO -->
        <td style="text-align:center;">
            {% set revisao = (r.nota or 'NÃO')|upper %}
            {% if revisao == 'SIM' %}
                <span class="revisao-badge revisao-sim">
                    SIM
                </span>
            {% else %}
        
                <span class="revisao-badge revisao-nao">
                    NÃO
                </span>
            {% endif %}
        </td>
    </tr>
    {% endfor %}
</table>
</div>

<script>

let statusAtual = "ANDAMENTO";

/* ================= FILTROS ================= */

function ativarBotao(status) {

    document.querySelectorAll(
        ".delegacoes-filtros .btn"
    ).forEach(b => b.classList.remove("ativo"));

    if (status === "") {
        document.getElementById("btn-all").classList.add("ativo");
    } else {
        document.getElementById(
            "btn-" + status.toLowerCase()
        ).classList.add("ativo");
    }
}

function filtrarStatus(status) {

    statusAtual = status;

    ativarBotao(status);

    aplicarFiltros();
}

function aplicarFiltros() {

    const texto = document
        .getElementById("filtro")
        .value
        .toLowerCase();

    document.querySelectorAll(
        ".tabela-delegacoes tr"
    ).forEach((tr, i) => {

        if (i === 0) return;

        const matchTexto = tr.innerText
            .toLowerCase()
            .includes(texto);

        const matchStatus =
            !statusAtual ||
            tr.classList.contains(statusAtual.toLowerCase());

        tr.style.display =
            (matchTexto && matchStatus) ? "" : "none";

    });
}

document.getElementById("filtro")
    .addEventListener("input", aplicarFiltros);


/* ================= SALVAMENTO INLINE ================= */

document.querySelectorAll(
    ".campo-inline, .status-select"
).forEach(el => {

    const evento =
        el.tagName === "SELECT" ? "change" : "blur";

    el.addEventListener(evento, function() {

        const tr = this.closest("tr");

        const id = this.dataset.id;

        const fd = new FormData();

        fd.append("acao", "atualizar");
        fd.append("id", id);

        fd.append(
            "status_analise",
            tr.querySelector(".status-select").value
        );

        fd.append(
            "num_nota",
            tr.querySelector("[data-campo='num_nota']").value
        );

        fd.append(
            "oficio",
            tr.querySelector("[data-campo='oficio']").value
        );

        fd.append(
            "monitoramento",
            tr.querySelector("[data-campo='monitoramento']").value
        );

        fd.append(
            "observacoes",
            tr.querySelector("[data-campo='observacoes']").value
        );

        fetch("/requisicoes", {
            method: "POST",
            body: fd
        })
        .then(r => r.text())
        .then(resp => {

            if (resp !== "OK") {
                alert("Erro ao salvar");
                console.error(resp);
                return;
            }

            /* Atualiza a cor da linha ao mudar o status */
            if (this.classList.contains("status-select")) {
                tr.className = this.value.toLowerCase();
            }
            aplicarFiltros();
        })
        .catch(err => {
            alert("Erro de rede");
            console.error(err);
        });
    });
});

/* ================= INICIALIZAÇÃO ================= */
ativarBotao("ANDAMENTO");
aplicarFiltros();
</script>


{% else %}
<p>Nenhuma requisição delegada para você.</p>
{% endif %}
        """),
        requisicoes=requisicoes,
        fmt=fmt,
        user=session["user"],
        perfil=session["perfil"],
        gerar_url_pdf_requisicao=gerar_url_pdf_requisicao
    )

# ---------------------------------------------------------
# Visualizar uma requisição + histórico de horas associadas
# ---------------------------------------------------------
@app.route("/requisicao/<int:id>")
def ver_requisicao(id):
    if "user" not in session:
        return redirect("/")

    con = get_db()
    cur = con.cursor()

    # -------------------------------
    # Buscar dados da requisição
    # -------------------------------
    cur.execute("""
        SELECT r.*, c.nome AS colaborador
        FROM requisicoes r
        LEFT JOIN colaboradores c ON c.id = r.servidor_id
        WHERE r.id = %s
    """, (id,))
    req = cur.fetchone()

    if not req:
        con.close()
        return "Requisição não encontrada"

    # -------------------------------
    # REGRA DE ACESSO
    # -------------------------------
    if session["perfil"] != "admin":
        if req["servidor_id"] != session["user_id"]:
            con.close()
            return "Acesso negado", 403

    # -------------------------------
    # Buscar horas vinculadas
    # -------------------------------
    cur.execute("""
        SELECT
            h.data,
            h.hora_inicio,
            h.hora_fim,
            h.duracao,
            h.atividade,
            col.nome AS colaborador
        FROM horas h
        JOIN horas_requisicoes hr ON hr.hora_id = h.id
        LEFT JOIN colaboradores col ON col.id = h.colaborador_id
        WHERE hr.requisicao_id = %s
        ORDER BY h.data, h.hora_inicio
    """, (id,))

    horas = cur.fetchall()
    con.close()

    # -------------------------------
    # HTML
    # -------------------------------
    html = f"""
    <h2>Requisição {req['chave']}</h2>

    <fieldset>
        <legend><b>Dados da Requisição</b></legend>

        <b>Sigla:</b> {req['sigla']}<br>
        <b>Tipo:</b> {req['tipo'] or '-'}<br>
        <b>Critério:</b> {req['criterio'] or '-'}<br>
        <b>Status:</b> {req['status_analise'] or '-'}<br>
        <b>Responsável:</b> {req['colaborador'] or '-'}<br>
        <b>O.S:</b> {req['os_codigo'] or '-'}<br>
        <b>Data Início:</b> {fmt(req['data_inicio'])}<br>
        <b>Data Fim:</b> {fmt(req['data_fim'])}<br>
        <br>
        <b>Nota:</b> {req['nota'] or '-'}<br>
        <b>Nº Nota:</b> {req['num_nota'] or '-'}<br>
        <b>Ofício:</b> {req['oficio'] or '-'}<br>
        <b>Monitoramento:</b> {req['monitoramento'] or '-'}<br>
        <b>Resposta Monitoramento:</b><br>
        <div style="background:#f5f5f5;padding:8px;border-radius:4px;margin-bottom:6px;">
            {req['monitoramento_resposta'] or '-'}
        </div>
        <b>Observações:</b><br>
        <div style="background:#f5f5f5;padding:8px;border-radius:4px;">
            {req['observacoes'] or '-'}
        </div>
    </fieldset>

    <br>

    <h3>Horas Lançadas nesta Requisição</h3>
    """

    if not horas:
        html += "<p>Nenhum lançamento encontrado.</p>"
    else:
        html += """
        <table border="1" cellpadding="6" cellspacing="0">
            <tr>
                <th>Data</th>
                <th>Hora Início</th>
                <th>Hora Fim</th>
                <th>Duração</th>
                <th>Atividade</th>
                <th>Colaborador</th>
            </tr>
        """
        for h in horas:
            html += f"""
            <tr>
                <td>{fmt(h['data'])}</td>
                <td>{h['hora_inicio']}</td>
                <td>{h['hora_fim']}</td>
                <td>{h['duracao']}</td>
                <td>{h['atividade']}</td>
                <td>{h['colaborador']}</td>
            </tr>
            """
        html += "</table>"

    html += """
    <br>
    <a class="btn" href="javascript:history.back()">⬅ Voltar</a>
    """

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        user=session["user"],
        perfil=session["perfil"]
    )

def minutos_para_hhmm(minutos):
    if minutos is None:
        return "00:00"
    horas = minutos // 60
    mins = minutos % 60
    return f"{horas:02d}:{mins:02d}"

# -------------------------
# Atendimentos (tela)
# -------------------------
@app.route('/atendimentos')
def atendimentos():
    if 'user' not in session:
        return redirect('/')

    mes = request.args.get('mes')  # YYYY-MM
    perfil = session.get("perfil")
    colaborador_id = session.get("user_id")
    nome_user = session.get("user")

    con = get_db()
    cur = con.cursor()

    where = []
    params = []

    # -------------------------
    # REGRA DE VISUALIZAÇÃO
    # -------------------------
    if perfil != "admin":
        where.append("""
            (
                h.colaborador_id = %s
                OR a.responsaveis_consultoria ILIKE %s
            )
        """)
        params.extend([colaborador_id, f"%{nome_user}%"])

    if mes:
        where.append("to_char(a.data_consultoria, 'YYYY-MM') = %s")
        params.append(mes)

    where_sql = "WHERE " + " AND ".join(where) if where else ""

    # -------------------------
    # CONSULTA
    # -------------------------
    sql = f"""
        SELECT
            a.id,
            a.data_consultoria,
            a.assunto,
            a.macro,
            a.diretoria,
            a.atividade,
            a.meio_contato,
            a.duracao_minutos,
            c.nome AS colaborador,
            h.os_codigo,
            h.item_paint
        FROM atendimentos a
        JOIN horas h ON h.id = a.hora_id
        JOIN colaboradores c ON c.id = h.colaborador_id
        {where_sql}
        ORDER BY a.data_consultoria DESC
        {"LIMIT 100" if not mes else ""}
    """

    cur.execute(sql, tuple(params))
    rows = cur.fetchall()
    con.close()

    # -------------------------
    # CONVERTER MINUTOS → HH:MM
    # -------------------------
    atendimentos = []
    for a in rows:
        a = dict(a)
        a["duracao_hhmm"] = minutos_para_hhmm(a["duracao_minutos"])
        a["data_consultoria"] = fmt(a["data_consultoria"])
        atendimentos.append(a)

    # -------------------------
    # HTML
    # -------------------------
    html = """
<h3>Atendimentos</h3>

<form method="get" style="margin-bottom:15px;">
    <label>Mês:</label>
    <input type="month" name="mes" value="{{ mes or '' }}">
    <button class="btn">Filtrar</button>
    <a href="/atendimentos">Limpar</a>
</form>

<a href="/atendimentos/exportar" class="btn" style="margin-bottom:10px; display:inline-block;">
    Exportar atendimentos
</a>

<table border="1" cellpadding="6" cellspacing="0" width="100%">
<tr>
    <th>Data</th>
    {% if perfil == 'admin' %}<th>Colaborador</th>{% endif %}
    <th>OS</th>
    <th>Item</th>
    <th>Assunto</th>
    <th>Macro</th>
    <th>Diretoria</th>
    <th>Meio</th>
    <th>Duração</th>
    <th>Ações</th>
</tr>

{% for a in atendimentos %}
<tr>
    <td>{{ a.data_consultoria }}</td>

    {% if perfil == 'admin' %}
        <td>{{ a.colaborador }}</td>
    {% endif %}

    <td>{{ a.os_codigo }}</td>
    <td>{{ a.item_paint }}</td>
    <td>{{ a.assunto }}</td>
    <td>{{ a.macro }}</td>
    <td>{{ a.diretoria }}</td>
    <td>{{ a.meio_contato }}</td>
    <td style="text-align:right;">{{ a.duracao_hhmm }}</td>
    <td>
        <a href="/atendimentos/ver/{{ a.id }}">Ver</a> |
        <a href="/atendimentos/editar/{{ a.id }}">Editar</a>
    </td>
</tr>
{% endfor %}
</table>
"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        atendimentos=atendimentos,
        mes=mes,
        perfil=perfil,
        user=session['user']
    )

@app.route('/atendimentos/ver/<int:id>')
def ver_atendimento(id):
    if 'user' not in session:
        return redirect('/')

    con = get_db()
    cur = con.cursor()

    cur.execute("""
        SELECT *
        FROM atendimentos
        WHERE id = %s
    """, (id,))

    a = cur.fetchone()
    a = dict(a)
    a["duracao_hhmm"] = minutos_para_hhmm(a["duracao_minutos"])
    a["data_consultoria"] = fmt(a["data_consultoria"])
    con.close()

    html = """
<h3>Detalhes do Atendimento</h3>

<p><b>Data:</b> {{ a.data_consultoria }}</p>
<p><b>Assunto:</b> {{ a.assunto }}</p>
<p><b>Macro:</b> {{ a.macro }}</p>
<p><b>Diretoria:</b> {{ a.diretoria }}</p>
<p><b>Atividade:</b> {{ a.atividade }}</p>
<p><b>Meio:</b> {{ a.meio_contato }}</p>
<p><b>Responsáveis:</b> {{ a.responsaveis_consultoria }}</p>
<p><b>Duração:</b> {{ a.duracao_hhmm }}</p>
<p><b>Observação:</b> {{ a.observacao }}</p>

<a href="/atendimentos">Voltar</a>
"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        a=a,
        user=session['user'],
        perfil=session['perfil']
    )

@app.route('/atendimentos/editar/<int:id>', methods=['GET', 'POST'])
def editar_atendimento(id):
    if 'user' not in session:
        return redirect('/')

    con = get_db()
    cur = con.cursor()

    if request.method == 'POST':
        cur.execute("""
            UPDATE atendimentos SET
                assunto = %s,
                macro = %s,
                diretoria = %s,
                atividade = %s,
                meio_contato = %s,
                observacao = %s,
                responsaveis_consultoria = %s
            WHERE id = %s
        """, (
            request.form['assunto'],
            request.form['macro'],
            request.form['diretoria'],
            request.form['atividade_atendimento'],
            request.form['meio_contato'],
            request.form['observacao'],
            request.form['responsaveis'],
            id
        ))
        con.commit()
        con.close()
        return redirect('/atendimentos')

    cur.execute("SELECT * FROM atendimentos WHERE id = %s", (id,))
    a = cur.fetchone()
    con.close()

    html = """
<h3>Editar Atendimento</h3>

<form method="post">
    <label>Assunto</label><br>
    <input name="assunto" value="{{ a.assunto }}"><br><br>

    <label>Macro</label><br>
    <input name="macro" value="{{ a.macro }}"><br><br>

    <label>Diretoria</label><br>
    <input name="diretoria" value="{{ a.diretoria }}"><br><br>

    <label>Atividade</label><br>
    <input name="atividade_atendimento" value="{{ a.atividade }}"><br><br>

    <label>Meio</label><br>
    <input name="meio_contato" value="{{ a.meio_contato }}"><br><br>

    <label>Responsáveis</label><br>
    <input name="responsaveis" value="{{ a.responsaveis_consultoria }}"><br><br>

    <label>Observação</label><br>
    <textarea name="observacao">{{ a.observacao }}</textarea><br><br>

    <button class="btn">Salvar</button>
    <a href="/atendimentos">Cancelar</a>
</form>
"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        a=a,
        user=session['user'],
        perfil=session["perfil"]
    )

# -------------------------
# Exportar Atendimentos (CSV)
# -------------------------
@app.route('/atendimentos/exportar')
def exportar_atendimentos():
    if 'user' not in session:
        return redirect('/')

    perfil = session.get("perfil")
    colaborador_id = session.get("user_id")

    con = get_db()
    cur = con.cursor()

    where = []
    params = []

    if perfil != "admin":
        where.append("h.colaborador_id = %s")
        params.append(colaborador_id)

    where_sql = "WHERE " + " AND ".join(where) if where else ""

    cur.execute(f"""
        SELECT
            a.data_consultoria,
            c.nome AS colaborador,
            h.os_codigo,
            h.item_paint,
            a.macro,
            a.diretoria,
            a.responsaveis_consultoria,
            a.atividade,
            a.data_consultoria,
            a.assunto,
            a.participantes_externos,
            a.entidades,
            a.meio_contato,
            a.observacao,
            a.duracao_minutos
        FROM atendimentos a
        JOIN horas h ON h.id = a.hora_id
        JOIN colaboradores c ON c.id = h.colaborador_id
        {where_sql}
        ORDER BY a.data_consultoria
    """, tuple(params))

    rows = cur.fetchall()
    con.close()

    import csv, io
    from flask import send_file

    output = io.StringIO()
    writer = csv.writer(output, delimiter=';')

    # ---- cabeçalho amigável
    writer.writerow([
        "Data",
        "Colaborador",
        "OS",
        "Item Paint",
        "Macro",
        "Diretoria",
        "Responsaveis",
        "Atividade",
        "Data",
        "Assunto",
        "Participantes",
        "Entidades",
        "Meio Contato",
        "Obs",
        "Duração (min)"
    ])

    # ---- dados CORRETOS (valores, não as chaves)
    for r in rows:
        writer.writerow([
            r["data_consultoria"],
            r["colaborador"],
            r["os_codigo"],
            r["item_paint"],
            r["macro"],
            r["diretoria"],
            r["responsaveis_consultoria"],
            r["atividade"],
            r["data_consultoria"],
            r["assunto"],
            r["participantes_externos"],
            r["entidades"],
            r["meio_contato"],
            r["observacao"],
            r["duracao_minutos"]
        ])

    output.seek(0)

    return send_file(
        io.BytesIO(output.getvalue().encode("utf-8-sig")),
        mimetype="text/csv",
        as_attachment=True,
        download_name="atendimentos.csv"
    )

@app.route('/consultorias')
def consultorias():
    if 'user' not in session:
        return redirect('/')

    mes = request.args.get('mes')  # YYYY-MM
    perfil = session.get("perfil")
    colaborador_id = session.get("user_id")
    nome_user = session.get("user")

    con = get_db()
    cur = con.cursor()

    where = []
    params = []

    # -------------------------
    # REGRA DE VISUALIZAÇÃO
    # -------------------------
    if perfil != "admin":
        where.append("""
            (
                h.colaborador_id = %s
                OR c.responsaveis ILIKE %s
            )
        """)
        params.extend([colaborador_id, f"%{nome_user}%"])

    if mes:
        where.append("to_char(c.data_consul, 'YYYY-MM') = %s")
        params.append(mes)

    where_sql = "WHERE " + " AND ".join(where) if where else ""

    sql = f"""
        SELECT
            c.id,
            c.data_consul,
            c.assunto,
            c.secretarias,
            c.meio,
            c.tipo,
            c.duracao_minutos,
            col.nome AS colaborador,
            h.os_codigo,
            h.item_paint
        FROM consultorias c
        JOIN horas h ON h.id = c.hora_id
        JOIN colaboradores col ON col.id = h.colaborador_id
        {where_sql}
        ORDER BY c.data_consul DESC
        {"LIMIT 100" if not mes else ""}
    """

    cur.execute(sql, tuple(params))
    rows = cur.fetchall()
    con.close()

    consultorias = []
    for c in rows:
        c = dict(c)
        c["duracao_hhmm"] = minutos_para_hhmm(c["duracao_minutos"])
        c["data_consul"] = fmt(c["data_consul"])
        consultorias.append(c)

    html = """
<h3>Consultorias</h3>

<form method="get" style="margin-bottom:15px;">
    <label>Mês:</label>
    <input type="month" name="mes" value="{{ mes or '' }}">
    <button class="btn">Filtrar</button>
    <a href="/consultorias">Limpar</a>
</form>

<a href="/consultorias/exportar" class="btn" style="margin-bottom:10px; display:inline-block;">
    Exportar consultorias
</a>

<table border="1" cellpadding="6" cellspacing="0" width="100%">
<tr>
    <th>Data</th>
    {% if perfil == 'admin' %}<th>Colaborador</th>{% endif %}
    <th>OS</th>
    <th>Item</th>
    <th>Assunto</th>
    <th>Secretarias</th>
    <th>Meio</th>
    <th>Tipo</th>
    <th>Duração</th>
    <th>Ações</th>
</tr>

{% for c in consultorias %}
<tr>
    <td>{{ c.data_consul }}</td>

    {% if perfil == 'admin' %}
        <td>{{ c.colaborador }}</td>
    {% endif %}

    <td>{{ c.os_codigo }}</td>
    <td>{{ c.item_paint }}</td>
    <td>{{ c.assunto }}</td>
    <td>{{ c.secretarias }}</td>
    <td>{{ c.meio }}</td>
    <td>{{ c.tipo }}</td>
    <td style="text-align:right;">{{ c.duracao_hhmm }}</td>
    <td>
        <a href="/consultorias/ver/{{ c.id }}">Ver</a> |
        <a href="/consultorias/editar/{{ c.id }}">Editar</a>
    </td>
</tr>
{% endfor %}
</table>
"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        consultorias=consultorias,
        mes=mes,
        perfil=perfil,
        user=session['user']
    )

@app.route('/consultorias/ver/<int:id>')
def ver_consultoria(id):
    if 'user' not in session:
        return redirect('/')

    con = get_db()
    cur = con.cursor()

    cur.execute("SELECT * FROM consultorias WHERE id=%s", (id,))
    c = dict(cur.fetchone())
    con.close()

    c["duracao_hhmm"] = minutos_para_hhmm(c["duracao_minutos"])
    c["data_consul"] = fmt(c["data_consul"])

    html = """
<h3>Detalhes da Consultoria / Treinamento</h3>
<p><b>Tipo:</b> {{ c.tipo }}</p>
<p><b>Data:</b> {{ c.data_consul }}</p>
<p><b>Assunto:</b> {{ c.assunto }}</p>
<p><b>Secretarias:</b> {{ c.secretarias }}</p>
<p><b>Meio:</b> {{ c.meio }}</p>
<p><b>Responsáveis:</b> {{ c.responsaveis }}</p>
<p><b>Palavras-chave:</b> {{ c.palavras_chave }}</p>
<p><b>Nº Ofício:</b> {{ c.num_oficio }}</p>
<p><b>Duração:</b> {{ c.duracao_hhmm }}</p>
<p><b>Observação:</b> {{ c.observacao }}</p>

<a href="/consultorias">Voltar</a>
"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        c=c,
        user=session['user'],
        perfil=session['perfil']
    )

@app.route('/consultorias/editar/<int:id>', methods=['GET', 'POST'])
def editar_consultoria(id):
    if 'user' not in session:
        return redirect('/')

    con = get_db()
    cur = con.cursor()

    if request.method == 'POST':
        cur.execute("""
            UPDATE consultorias SET
                assunto = %s,
                secretarias = %s,
                meio = %s,
                tipo = %s,
                responsaveis = %s,
                palavras_chave = %s,
                num_oficio = %s,
                observacao = %s
            WHERE id = %s
        """, (
            request.form['assunto'],
            request.form['secretarias'],
            request.form['meio'],
            request.form['tipo'],
            request.form['responsaveis'],
            request.form['palavras_chave'],
            request.form['num_oficio'],
            request.form['observacao'],
            id
        ))
        con.commit()
        con.close()
        return redirect('/consultorias')

    cur.execute("SELECT * FROM consultorias WHERE id=%s", (id,))
    c = cur.fetchone()
    con.close()

    html = """
<h3>Editar Consultoria</h3>

<form method="post">
    <label>Assunto</label><br>
    <input name="assunto" value="{{ c.assunto }}"><br><br>

    <label>Secretarias</label><br>
    <input name="secretarias" value="{{ c.secretarias }}"><br><br>

    <label>Meio</label><br>
    <input name="meio" value="{{ c.meio }}"><br><br>

    <label>Tipo</label><br>
    <input name="tipo" value="{{ c.tipo }}"><br><br>

    <label>Responsáveis</label><br>
    <input name="responsaveis" value="{{ c.responsaveis }}"><br><br>

    <label>Palavras-chave</label><br>
    <input name="palavras_chave" value="{{ c.palavras_chave }}"><br><br>

    <label>Nº Ofício</label><br>
    <input name="num_oficio" value="{{ c.num_oficio }}"><br><br>

    <label>Observação</label><br>
    <textarea name="observacao">{{ c.observacao }}</textarea><br><br>

    <button class="btn">Salvar</button>
    <a href="/consultorias">Cancelar</a>
</form>
"""

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        c=c,
        user=session['user'],
        perfil=session["perfil"]
    )

@app.route('/consultorias/exportar')
def exportar_consultorias():
    if 'user' not in session:
        return redirect('/')

    perfil = session.get("perfil")
    colaborador_id = session.get("user_id")

    con = get_db()
    cur = con.cursor()

    where = []
    params = []

    if perfil != "admin":
        where.append("h.colaborador_id = %s")
        params.append(colaborador_id)

    where_sql = "WHERE " + " AND ".join(where) if where else ""

    cur.execute(f"""
        SELECT
            c.data_consul,
            col.nome AS colaborador,
            h.os_codigo,
            h.item_paint,
            c.secretarias,
            c.responsaveis,
            c.assunto,
            c.meio,
            c.tipo,
            c.palavras_chave,
            c.num_oficio,
            c.observacao,
            c.duracao_minutos
        FROM consultorias c
        JOIN horas h ON h.id = c.hora_id
        JOIN colaboradores col ON col.id = h.colaborador_id
        {where_sql}
        ORDER BY c.data_consul
    """, tuple(params))

    rows = cur.fetchall()
    con.close()

    import csv, io
    from flask import send_file

    output = io.StringIO()
    writer = csv.writer(output, delimiter=';')

    writer.writerow([
        "Data",
        "Colaborador",
        "OS",
        "Item Paint",
        "Secretarias",
        "Responsáveis",
        "Assunto",
        "Meio",
        "Tipo",
        "Palavras-chave",
        "Nº Ofício",
        "Observação",
        "Duração (min)"
    ])

    for r in rows:
        writer.writerow([
            r["data_consul"],
            r["colaborador"],
            r["os_codigo"],
            r["item_paint"],
            r["secretarias"],
            r["responsaveis"],
            r["assunto"],
            r["meio"],
            r["tipo"],
            r["palavras_chave"],
            r["num_oficio"],
            r["observacao"],
            r["duracao_minutos"]
        ])

    output.seek(0)

    return send_file(
        io.BytesIO(output.getvalue().encode("utf-8-sig")),
        mimetype="text/csv",
        as_attachment=True,
        download_name="consultorias.csv"
    )

from datetime import datetime
from flask import request, redirect, session, render_template_string, flash, jsonify
import threading
import io

importando_requisicoes = False

progresso_import = {
    "total": 0,
    "processados": 0,
    "inseridos": 0,
    "duplicados": 0,
    "erros": 0,
    "finalizado": False,
    "mensagem": ""
}

def importar_requisicoes_background(arquivo_bytes, data_corte):
    global importando_requisicoes, progresso_import

    SIGLAS = {
        "02": "SEGOV", "03": "SMGAS", "04": "PGM", "05": "SMA",
        "06": "SMF", "07": "SME", "08": "SMCT", "09": "SMS",
        "10": "SMDES", "12": "SMAGRO", "13": "SEINFRA",
        "15": "SETTRAN", "17": "DMAE", "18": "IPREMU",
        "19": "FUTEL", "20": "FERUB", "21": "EMAM",
        "23": "CGM", "24": "SESURB", "25": "SMH",
        "27": "SEJUV", "28": "SECOM", "29": "SEDEI",
        "33": "SMGE", "34": "SEPLAN", "35": "SSEG",
        "38": "ARESAN"
    }

    def parse_data_excel(valor):
        if not valor:
            return None
        if isinstance(valor, datetime):
            return valor
        for fmt in ("%d/%m/%Y %H:%M:%S", "%d/%m/%Y"):
            try:
                return datetime.strptime(str(valor).strip(), fmt)
            except:
                pass
        return None

    try:
        from openpyxl import load_workbook

        wb = load_workbook(io.BytesIO(arquivo_bytes), read_only=True, data_only=True)
        ws = wb.active

        conn = get_db()
        cur = conn.cursor()

        cur.execute("TRUNCATE requisicoes_staging")

        buffer = io.StringIO()
        BATCH = 2000

        rows = ws.iter_rows(min_row=2, values_only=True)
        progresso_import["total"] = ws.max_row - 1
        
        for idx, row in enumerate(rows, start=1):
            progresso_import["processados"] = idx
            
            try:
                secretaria = row[0]
                num = row[1]
                if not secretaria or not num:
                    continue

                codigo = str(secretaria)[:2]
                sigla = SIGLAS.get(codigo)
                if not sigla:
                    continue

                chave = f"{num}/{sigla}"

                linha = [
                    chave, num, sigla,
                    row[0], row[2], row[3], row[4],
                    parse_data_excel(row[5]),
                    row[6],
                    parse_data_excel(row[7]),
                    row[8], row[9], row[11],
                    row[12], row[13],
                    parse_data_excel(row[14]),
                    parse_data_excel(row[15]),
                    row[16], row[17],
                    data_corte
                ]

                buffer.write("\t".join("" if v is None else str(v) for v in linha) + "\n")

                if idx % BATCH == 0:
                    buffer.seek(0)
                    cur.copy_from(buffer, "requisicoes_staging", sep="\t", null="")
                    buffer.close()
                    buffer = io.StringIO()

            except Exception:
                progresso_import["erros"] += 1

        buffer.seek(0)
        cur.copy_from(buffer, "requisicoes_staging", sep="\t", null="")
        buffer.close()
        
        cur.execute("""
            UPDATE requisicoes r
            SET data_corte = s.data_corte
            FROM (
                SELECT chave, MAX(data_corte) AS data_corte
                FROM requisicoes_staging
                GROUP BY chave
            ) s
            WHERE r.chave = s.chave
              AND r.servidor_id IS NULL
              AND s.data_corte > r.data_corte;
        """)
        
        cur.execute("""
            INSERT INTO requisicoes (
                chave, requisicao_num, sigla,
                secretaria, tipo_documento, valor_requisicao,
                nome_solicitante, data_criacao, status_atual,
                data_tramitacao, natureza_despesa, item_despesa,
                nome_fornecedor, edital, contrato,
                data_medicao, data_liquidacao, empenho,
                ficha_despesa, data_corte
            )
            SELECT
                chave, requisicao_num, sigla,
                secretaria, tipo_documento, valor_requisicao,
                nome_solicitante, data_criacao, status_atual,
                data_tramitacao, natureza_despesa, item_despesa,
                nome_fornecedor, edital, contrato,
                data_medicao, data_liquidacao, empenho,
                ficha_despesa, data_corte
            FROM (
                SELECT DISTINCT ON (chave)
                    chave,
                    requisicao_num,
                    sigla,
                    secretaria,
                    tipo_documento,
                    valor_requisicao,
                    nome_solicitante,
                    data_criacao,
                    status_atual,
                    data_tramitacao,
                    natureza_despesa,
                    item_despesa,
                    nome_fornecedor,
                    edital,
                    contrato,
                    data_medicao,
                    data_liquidacao,
                    empenho,
                    ficha_despesa,
                    data_corte
                FROM requisicoes_staging
                WHERE chave IS NOT NULL
                ORDER BY
                    chave,
                    data_tramitacao DESC NULLS LAST
            ) s
            ON CONFLICT (chave) DO UPDATE
            SET
                requisicao_num   = EXCLUDED.requisicao_num,
                sigla            = EXCLUDED.sigla,
                secretaria       = EXCLUDED.secretaria,
                tipo_documento   = EXCLUDED.tipo_documento,
                valor_requisicao = EXCLUDED.valor_requisicao,
                nome_solicitante = EXCLUDED.nome_solicitante,
                data_criacao     = EXCLUDED.data_criacao,
                status_atual     = EXCLUDED.status_atual,
                data_tramitacao  = EXCLUDED.data_tramitacao,
                natureza_despesa = EXCLUDED.natureza_despesa,
                item_despesa     = EXCLUDED.item_despesa,
                nome_fornecedor  = EXCLUDED.nome_fornecedor,
                edital           = EXCLUDED.edital,
                contrato         = EXCLUDED.contrato,
                data_medicao     = EXCLUDED.data_medicao,
                data_liquidacao  = EXCLUDED.data_liquidacao,
                empenho          = EXCLUDED.empenho,
                ficha_despesa    = EXCLUDED.ficha_despesa,
                data_corte       = EXCLUDED.data_corte
            
            WHERE
                requisicoes.servidor_id IS NULL
            
                -- só aceita versão mais nova
                AND EXCLUDED.data_tramitacao > requisicoes.data_tramitacao
            
                -- e só atualiza se algo realmente mudou
                AND (
                    EXCLUDED.valor_requisicao IS DISTINCT FROM requisicoes.valor_requisicao
                    OR EXCLUDED.status_atual IS DISTINCT FROM requisicoes.status_atual
                    OR EXCLUDED.nome_fornecedor IS DISTINCT FROM requisicoes.nome_fornecedor
                    OR EXCLUDED.edital IS DISTINCT FROM requisicoes.edital
                    OR EXCLUDED.contrato IS DISTINCT FROM requisicoes.contrato
                    OR EXCLUDED.empenho IS DISTINCT FROM requisicoes.empenho
                    OR EXCLUDED.ficha_despesa IS DISTINCT FROM requisicoes.ficha_despesa
                    OR EXCLUDED.natureza_despesa IS DISTINCT FROM requisicoes.natureza_despesa
                    OR EXCLUDED.item_despesa IS DISTINCT FROM requisicoes.item_despesa
                );
        """)

        progresso_import["inseridos"] = cur.rowcount
        progresso_import["duplicados"] = progresso_import["total"] - cur.rowcount

        conn.commit()
        conn.close()

        progresso_import["finalizado"] = True
        progresso_import["mensagem"] = "Importação concluída com sucesso."

    finally:
        importando_requisicoes = False

@app.route("/requisicoes/importar", methods=["GET", "POST"])
def importar_requisicoes():
    global importando_requisicoes, progresso_import

    if "user" not in session or session["perfil"] != "admin":
        return "Acesso negado", 403

    if request.method == "POST":

        if importando_requisicoes:
            flash("⚠ Já existe uma importação em andamento.")
            return redirect(request.url)

        arquivo = request.files.get("arquivo")
        data_corte = request.form.get("data_corte")

        if not arquivo or not data_corte:
            flash("Arquivo e data de corte são obrigatórios.")
            return redirect(request.url)

        progresso_import = {
            "total": 0,
            "processados": 0,
            "inseridos": 0,
            "duplicados": 0,
            "erros": 0,
            "finalizado": False,
            "mensagem": ""
        }

        importando_requisicoes = True

        t = threading.Thread(
            target=importar_requisicoes_background,
            args=(arquivo.read(), data_corte)
        )
        t.start()

        flash("⏳ Importação iniciada em background.")
        return redirect(request.url)

    html = """
    <h3>📥 Importar Requisições</h3>
    <br>
    <a href="/requisicoes/importar-completo"
       class="btn"
       style="display:inline-block; margin-bottom:15px; background:#0d6efd;">
       Importar Completo - Modelo Drive
    </a>
    
    {% with msgs = get_flashed_messages() %}
      {% if msgs %}
        <div style="background:#fff3cd;padding:10px;border-left:4px solid #f59e0b;margin-bottom:15px">
          {% for m in msgs %}{{ m }}<br>{% endfor %}
        </div>
      {% endif %}
    {% endwith %}

    <form method="post" enctype="multipart/form-data">
    
        <label style="font-weight:600;">Arquivo:</label><br>
        <input type="file" name="arquivo" required><br><br>
    
        <label style="font-weight:600;">Data de Corte:</label><br>
        <input type="date" name="data_corte" required><br><br>
    
        <button class="btn">Importar</button>
    </form>

    <hr>

    <div id="progresso-box" style="display:none;background:#f9fafb;padding:15px;border-radius:8px;">
        <p><b>Processados:</b> <span id="proc">0</span> / <span id="total">0</span></p>
        <p><b>Inseridos:</b> <span id="ins">0</span></p>
        <p><b>Duplicados:</b> <span id="dup">0</span></p>
        <p><b>Erros:</b> <span id="err">0</span></p>

        <progress id="barra" value="0" max="100" style="width:100%;height:20px;"></progress>
    </div>

    <script>
    function atualizarStatus() {
        fetch("/requisicoes/importar/status")
            .then(r => r.json())
            .then(d => {
                if (d.total > 0) {
                    document.getElementById("progresso-box").style.display = "block";
                    document.getElementById("proc").innerText = d.processados;
                    document.getElementById("total").innerText = d.total;
                    document.getElementById("ins").innerText = d.inseridos;
                    document.getElementById("dup").innerText = d.duplicados;
                    document.getElementById("err").innerText = d.erros;

                    let perc = Math.round((d.processados / d.total) * 100);
                    document.getElementById("barra").value = perc;
                }

                if (!d.finalizado) {
                    setTimeout(atualizarStatus, 1000);
                }
            });
    }

    atualizarStatus();
    </script>
    """

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        user=session["user"],
        perfil=session["perfil"]
    )

@app.route("/requisicoes/importar/status")
def status_importacao():
    return jsonify(progresso_import)

import re
def limpar(v):
    if v is None:
        return ""

    v = str(v)

    # remove TAB e quebras
    v = v.replace("\t", " ")
    v = v.replace("\n", " ")
    v = v.replace("\r", " ")

    # remove caracteres invisíveis
    v = re.sub(r'[\x00-\x1f\x7f]', '', v)

    return v.strip()

def safe(r, i):
    if i >= len(r):
        return None
    return r[i]

def importar_requisicoes_completa_background(arquivo_bytes):
    global importando_requisicoes, progresso_import

    from openpyxl import load_workbook
    import io

    try:
        wb = load_workbook(io.BytesIO(arquivo_bytes), read_only=True, data_only=True)
        ws = wb.active

        conn = get_db()
        cur = conn.cursor()

        # Limpa staging
        cur.execute("TRUNCATE requisicoes_staging_completa")

        buffer = io.StringIO()
        BATCH = 2000

        progresso_import["total"] = 0

        for i, r in enumerate(ws.iter_rows(min_row=2, values_only=True), start=1):
            # se não existir número da requisição, parar leitura
            if not r or r[3] is None:
                break
            progresso_import["processados"] = i
            progresso_import["total"] += 1
        
            try:
                # =========================
                # TRATAMENTO DO VALOR
                # =========================
                valor = r[5]
        
                if isinstance(valor, str):
                    valor = valor.strip()
        
                    if valor.startswith("R$"):
                        valor = (
                            valor.replace("R$", "")
                                 .replace(".", "")
                                 .replace(",", ".")
                                 .strip()
                        )
        
                    if valor == "":
                        valor = None
        
                # =========================
                # MONTAGEM DA LINHA
                # =========================
                linha = [
                safe(r,0),   # 1 chave
                safe(r,1),   # 2 data_corte
                safe(r,2), # 3 secretaria
                safe(r,3), # 4 requisicao_num
                safe(r,4), # 5 tipo_documento
                valor, # 6 valor_requisicao (tratado)
                safe(r,6),    # 7 nome_solicitante
                safe(r,7),    # 8 data_criacao
                safe(r,8),    # 9 status_atual
                safe(r,9),    # 10 data_tramitacao
                safe(r,10),   # 11 natureza_despesa
                safe(r,11),   # 12 item_despesa
                safe(r,13),   # 14 nome_fornecedor
                safe(r,14),   # 15 edital
                safe(r,15),   # 16 contrato
                safe(r,16),   # 17 data_medicao
                safe(r,17),   # 18 data_liquidacao
                safe(r,18),   # 19 empenho
                safe(r,19),   # 20 ficha_despesa
                safe(r,20),   # 21 tipo
                safe(r,24),   # 25 criterio
                safe(r,25),   # 26 servidor_nome
                safe(r,26),   # 27 nota
                safe(r,27),   # 28 num_nota
                safe(r,28),   # 29 oficio
                safe(r,29),   # 30 monitoramento
                safe(r,31),   # 32 monitoramento_resposta
                safe(r,32),   # 33 observacoes
            ]
        
                buffer.write(
                    "\t".join(limpar(v) for v in linha) + "\n"
                )
        
                if i % BATCH == 0:
                    if buffer.tell() > 0:
                        buffer.seek(0)
                        cur.copy_from(
                            buffer,
                            "requisicoes_staging_completa",
                            sep="\t",
                            null=""
                        )
                        buffer = io.StringIO()
        
            except Exception as e:
                progresso_import["erros"] += 1
                progresso_import["linhas_com_erro"].append({
                    "linha_excel": i + 1,
                    "requisicao": r[3],
                    "erro": str(e)
                })
                print("ERRO NA LINHA:", i)
                print("DADOS:", linha)
                print("ERRO:", e)

        if buffer.tell() > 0:
            buffer.seek(0)
            cur.copy_from(buffer, "requisicoes_staging_completa", sep="\t", null="")
        buffer.close()

        # STAGING → FINAL
        cur.execute("""
            INSERT INTO requisicoes (
                chave, data_corte, secretaria, requisicao_num,
                tipo_documento, valor_requisicao, nome_solicitante,
                data_criacao, status_atual, data_tramitacao,
                natureza_despesa, item_despesa, nome_fornecedor,
                edital, contrato, data_medicao, data_liquidacao,
                empenho, ficha_despesa, tipo,
                criterio, servidor_id, nota, num_nota,
                oficio, monitoramento, monitoramento_resposta,
                observacoes, status_analise,
                sigla
            )
            SELECT
                s.chave,
                s.data_corte,
                s.secretaria,
                s.requisicao_num,
                s.tipo_documento,
                s.valor_requisicao,
                s.nome_solicitante,
                s.data_criacao,
                s.status_atual,
                s.data_tramitacao,
                s.natureza_despesa,
                s.item_despesa,
                s.nome_fornecedor,
                s.edital,
                s.contrato,
                s.data_medicao,
                s.data_liquidacao,
                s.empenho,
                s.ficha_despesa,
        
                -- ===============================
                -- REGRA DO TIPO (inalterada)
                -- ===============================
                CASE
                    WHEN TRIM(s.tipo) IN ('CONTRATAÇÃO', 'LIQUIDAÇÃO', 'ADITAMENTO')
                        THEN TRIM(s.tipo)
        
                    WHEN s.tipo IS NULL
                         OR TRIM(s.tipo) = ''
                         OR TRIM(s.tipo) = '∄'
                         OR TRIM(s.tipo) NOT IN ('CONTRATAÇÃO', 'LIQUIDAÇÃO', 'ADITAMENTO')
                    THEN
                        CASE
                            WHEN s.tipo_documento IN (
                                'REQUISIÇÕES DE COMPRAS',
                                'REQUERIMENTO PARA REGISTRO DE PREÇOS',
                                'REQUISIÇÃO DE TERMO DE COLABORAÇÃO',
                                'REQUISIÇÃO DE TERMO DE FOMENTO',
                                'REQUISIÇÕES CONSOME SALDO',
                                'REQUISIÇÃO DE PAGAMENTOS DIVERSOS',
                                'REQUISIÇÃO EXTRA ORÇAMENTARIA',
                                'CONTRATO DE GESTÃO',
                                'REQUISIÇÃO EXTRA ORÇAMENTARIA GERAL',
                                'REQUISIÇÃO DE REQUERIMENTO PERMISSÃO DE USO',
                                'REQUISIÇÃO DE COMPRAS - EMENDAS IMPOSITIVAS',
                                'REQUISIÇÃO PAGAMENTO DIVERSOS - EMENDAS IMPOSITIVAS',
                                'REQUISIÇAO TERMO DE FOMENTO-EMENDAS IMPOSITIVAS',
                                'REQUERIMENTO DE COMPRAS',
                                'REQUISIÇÃO COTAÇÃO',
                                'REQUISIÇÃO CONSOME RESERVA COMPRAS'
                            ) THEN 'CONTRATAÇÃO'
        
                            WHEN s.tipo_documento IN (
                                'REQUISIÇÕES P/ LIQUIDAR',
                                'REQUISIÇÕES P/ LIQUIDAR PAGAMENTOS DIVERSOS',
                                'REQUISIÇÕES P/ LIQUIDAR TFD',
                                'REQUISIÇÕES DE LIQUIDAÇÃO-EMENDAS IMPOSITIVAS',
                                'REQUISIÇOES P/ LIQUIDAR DIARIAS E ADIANTAMENTOS VIAGENS',
                                'REQUISIÇÕES P/ REAJUSTAR / REALINHAR - PAGAMENTO DIFERENÇA'
                            ) THEN 'LIQUIDAÇÃO'
        
                            WHEN s.tipo_documento IN (
                                'REQUISIÇÕES P/ ADITAR',
                                'REQUISIÇÕES P/ REAJUSTAR / REALINHAR - ACRÉSCIMO',
                                'REQUISIÇÕES P/ REAJUSTAR / REALINHAR - SUPRESSÃO',
                                'REQUERIMENTO DE SUPRESSÃO',
                                'REQUISIÇÕES DE SUBSTITUIÇÃO À DE PRÓXIMO ORÇAMENTO-ADITIVOS',
                                'REQUISIÇÕES P/ ADITAR - ACRÉSCIMO'
                            ) THEN 'ADITAMENTO'
        
                            ELSE NULL
                        END
                    ELSE NULL
                END,
        
                s.criterio,
        
                -- servidor_id
                CASE UPPER(TRIM(s.servidor_nome))
                    WHEN 'ANA PAULA' THEN 2
                    WHEN 'ALEXANDRA' THEN 1
                    WHEN 'MICHELLE' THEN 14
                    WHEN 'PAULA' THEN 15
                    WHEN 'PRISCILLA' THEN 17
                    WHEN 'SYRIA' THEN 18
                    WHEN 'THAMY' THEN 19
                    WHEN 'MARIANA CAVANHA' THEN 13
                    
                END,
        
                s.nota,
                s.num_nota,
                s.oficio,
                s.monitoramento,
                s.monitoramento_resposta,
                s.observacoes,
        
                -- status_analise
                CASE
                    WHEN s.criterio IS NOT NULL AND TRIM(s.criterio) <> ''
                    THEN 'ANALISADO'
                END,
        
                -- ===============================
                -- SIGLA (MELHOR PRÁTICA)
                -- ===============================
                COALESCE(
                    -- 1️⃣ tenta extrair da chave: 40800/2026/SMS
                    UPPER(NULLIF(split_part(s.chave, '/', 3), '')),
        
                    -- 2️⃣ fallback: mapeamento pela secretaria
                    CASE SUBSTRING(LPAD(s.secretaria::text, 2, '0'), 1, 2)
                        WHEN '02' THEN 'SEGOV'
                        WHEN '03' THEN 'SMGAS'
                        WHEN '04' THEN 'PGM'
                        WHEN '05' THEN 'SMA'
                        WHEN '06' THEN 'SMF'
                        WHEN '07' THEN 'SME'
                        WHEN '08' THEN 'SMCT'
                        WHEN '09' THEN 'SMS'
                        WHEN '10' THEN 'SMDES'
                        WHEN '12' THEN 'SMAGRO'
                        WHEN '13' THEN 'SEINFRA'
                        WHEN '15' THEN 'SETTRAN'
                        WHEN '17' THEN 'DMAE'
                        WHEN '18' THEN 'IPREMU'
                        WHEN '19' THEN 'FUTEL'
                        WHEN '20' THEN 'FERUB'
                        WHEN '21' THEN 'EMAM'
                        WHEN '23' THEN 'CGM'
                        WHEN '24' THEN 'SESURB'
                        WHEN '25' THEN 'SMH'
                        WHEN '27' THEN 'SEJUV'
                        WHEN '28' THEN 'SECOM'
                        WHEN '29' THEN 'SEDEI'
                        WHEN '33' THEN 'SMGE'
                        WHEN '34' THEN 'SEPLAN'
                        WHEN '35' THEN 'SSEG'
                        WHEN '38' THEN 'ARESAN'
                    END
                ) AS sigla
        
            FROM (
                SELECT DISTINCT ON (chave) *
                FROM requisicoes_staging_completa
                ORDER BY
                    chave,
            
                    -- 1️⃣ prioridade: quem tem servidor
                    CASE 
                        WHEN servidor_nome IS NOT NULL 
                             AND TRIM(servidor_nome) <> '' 
                        THEN 0 
                        ELSE 1 
                    END,
            
                    -- 2️⃣ MAIS RECENTE (AGORA CORRETO)
                    data_corte DESC
            ) s
            
            ON CONFLICT (chave) DO UPDATE
            SET
                data_corte = EXCLUDED.data_corte,
                secretaria = EXCLUDED.secretaria,
                requisicao_num = EXCLUDED.requisicao_num,
                tipo_documento = EXCLUDED.tipo_documento,
            
                -- 💰 VALOR (regra correta)
                valor_requisicao = CASE
                    WHEN
                        EXCLUDED.valor_requisicao IS NOT NULL
                        AND requisicoes.valor_requisicao IS DISTINCT FROM EXCLUDED.valor_requisicao
                        AND (
                            COALESCE(EXCLUDED.data_tramitacao, EXCLUDED.data_corte)
                            >
                            COALESCE(requisicoes.data_tramitacao, requisicoes.data_corte)
                        )
                    THEN EXCLUDED.valor_requisicao
                    ELSE requisicoes.valor_requisicao
                END,
            
                nome_solicitante = EXCLUDED.nome_solicitante,
                data_criacao = EXCLUDED.data_criacao,
                status_atual = EXCLUDED.status_atual,
            
                -- 📅 DATA (nunca retrocede)
                data_tramitacao = CASE
                    WHEN COALESCE(EXCLUDED.data_tramitacao, EXCLUDED.data_corte) >
                         COALESCE(requisicoes.data_tramitacao, requisicoes.data_corte)
                    THEN COALESCE(EXCLUDED.data_tramitacao, EXCLUDED.data_corte)
                    ELSE requisicoes.data_tramitacao
                END,
            
                natureza_despesa = EXCLUDED.natureza_despesa,
                item_despesa = EXCLUDED.item_despesa,
                nome_fornecedor = EXCLUDED.nome_fornecedor,
                edital = EXCLUDED.edital,
                contrato = EXCLUDED.contrato,
                data_medicao = EXCLUDED.data_medicao,
                data_liquidacao = EXCLUDED.data_liquidacao,
                empenho = EXCLUDED.empenho,
                ficha_despesa = EXCLUDED.ficha_despesa,
            
                -- 🔁 TIPO e CRITÉRIO
                tipo = COALESCE(EXCLUDED.tipo, requisicoes.tipo),
                criterio = COALESCE(EXCLUDED.criterio, requisicoes.criterio),
            
                -- 🧑‍💼 SERVIDOR (não sobrescreve com NULL)
                servidor_id = COALESCE(EXCLUDED.servidor_id, requisicoes.servidor_id),
            
                nota = COALESCE(EXCLUDED.nota, requisicoes.nota),
                num_nota = COALESCE(EXCLUDED.num_nota, requisicoes.num_nota),
                oficio = COALESCE(EXCLUDED.oficio, requisicoes.oficio),
                monitoramento = COALESCE(EXCLUDED.monitoramento, requisicoes.monitoramento),
                monitoramento_resposta = COALESCE(EXCLUDED.monitoramento_resposta, requisicoes.monitoramento_resposta),
                observacoes = COALESCE(EXCLUDED.observacoes, requisicoes.observacoes),
            
                status_analise = COALESCE(EXCLUDED.status_analise, requisicoes.status_analise),
                sigla = COALESCE(EXCLUDED.sigla, requisicoes.sigla)
            
            -- ⚠️ IMPORTANTE: não bloqueia update inteiro por causa do servidor
            WHERE
                (
                    EXCLUDED.servidor_id IS NOT NULL
                    OR requisicoes.servidor_id IS NULL
                );
        """)
        progresso_import["inseridos"] = cur.rowcount
        progresso_import["duplicados"] = progresso_import["total"] - cur.rowcount

        conn.commit()
        conn.close()

        progresso_import["finalizado"] = True
        progresso_import["mensagem"] = "Importação completa concluída com sucesso."

    finally:
        importando_requisicoes = False

@app.route("/requisicoes/importar-completo", methods=["GET", "POST"])
def importar_requisicoes_completo():
    global importando_requisicoes, progresso_import

    if "user" not in session or session["perfil"] != "admin":
        return "Acesso negado", 403

    if request.method == "POST":

        if importando_requisicoes:
            flash("⚠ Já existe uma importação em andamento.")
            return redirect(request.url)

        arquivo = request.files.get("arquivo")
        if not arquivo:
            flash("Arquivo obrigatório.")
            return redirect(request.url)

        progresso_import = {
            "total": 0,
            "processados": 0,
            "inseridos": 0,
            "duplicados": 0,
            "erros": 0,
            "linhas_com_erro": [],   # ← FALTAVA ISSO
            "finalizado": False,
            "mensagem": ""
        }

        importando_requisicoes = True

        threading.Thread(
            target=importar_requisicoes_completa_background,
            args=(arquivo.read(),)
        ).start()

        flash("⏳ Importação completa iniciada.")
        return redirect(request.url)

    return render_template_string("""
    <h2>📥 Importação Completa de Requisições</h2>

    <form method="POST" enctype="multipart/form-data">
        <input type="file" name="arquivo" required><br><br>

        <button class="btn btn-danger"
                onclick="return confirm('Confirma importação COMPLETA?')">
            Importar Arquivo
        </button>
    </form>

    <hr>
    <div id="status"></div>

    <script>
    setInterval(() => {
    fetch("/requisicoes/importar/status")
        .then(r => r.json())
        .then(d => {

            let erros = "";

            if (d.linhas_com_erro && d.linhas_com_erro.length > 0) {

                erros = "<br><b>Erros:</b><br>";

                d.linhas_com_erro.forEach(e => {
                    erros += `Linha ${e.linha_excel} - Req ${e.requisicao}<br>`;
                });
            }

            document.getElementById("status").innerHTML = `
                Processados: ${d.processados}/${d.total}<br>
                Inseridos: ${d.inseridos}<br>
                Duplicados: ${d.duplicados}<br>
                Erros: ${d.erros}<br>
                ${erros}
                ${d.finalizado ? "✅ Finalizado" : "⏳ Em andamento"}
            `;
        });
}, 1500);
    </script>
    """)

def gerar_url_pdf_requisicao(chave):
    partes = [
        parte.strip()
        for parte in str(chave or "").split("/")
    ]

    if len(partes) < 3:
        return None

    numero, ano, sigla = partes[:3]

    if not numero.isdigit() or not ano.isdigit():
        return None

    empresas = {
        "DMAE": 2,
        "ARESAN": 62,
        "FUTEL": 5,
        "FERUB": 6,
        "EMAM": 9,
        "IPREMU": 3
    }
    cd_empresa = empresas.get(sigla.upper(), 1)
    parametros = {
        "__report": "../webcompras/WEB-INF/classes/rel/birt/requisicaoExternaTramitacao.rptdesign",
        "jndiRelatorio": "java:comp/env/jdbc/webcompras",
        "gestao": 1,
        "cdEmpresa": cd_empresa,
        "cdFilialEmpresa": 1,
        "dtAnoRequisicao": ano,
        "nrRequisicao": numero,
        "nrEmpenho": 0,
        "nrContrato": 0,
        "nrSeq": 0,
        "nrAnoLicitacao": 0,
        "dtAnoEmpenho": 0,
        "aditamento": 0,
        "nrAditivoArg": 0,
        "nrRenovacaoArg": 0,
        "usuario": "****7533***",
        "nomeUsuario": "Renan Justino Rezende Silva",
        "__format": "pdf",
        "__pageoverflow": 0,
        "__overwrite": "true"
    }
    base_url = (
        "https://webcompras.uberlandia.mg.gov.br/"
        "plcVis372/frameset"
    )
    return base_url + "?" + urlencode(parametros)

def gerar_url_pdf_requisicao_eng(numero_ano, secretaria):
    partes = [
        parte.strip()
        for parte in str(numero_ano or "").split("/")
    ]
    if len(partes) < 2:
        return None
    numero = partes[0]
    ano = partes[1]
    if not numero.isdigit() or not ano.isdigit():
        return None
    # Identifica a sigla pela secretaria
    texto = str(secretaria or "").upper()
    siglas = [
        "DMAE",
        "ARESAN",
        "FUTEL",
        "FERUB",
        "EMAM",
        "IPREMU"
    ]
    sigla = next(
        (s for s in siglas if s in texto),
        "OUTRA"
    )
    # Caso o número já contenha a sigla, aproveita essa informação
    if len(partes) >= 3 and partes[2]:
        sigla = partes[2].upper()
    chave = f"{numero}/{ano}/{sigla}"
    
    return gerar_url_pdf_requisicao(chave)

# ==========================================================
# CHECKLIST - CONSULTA NAS DUAS PLANILHAS DO GOOGLE SHEETS
# ==========================================================

CHECKLIST_PLANILHAS = {
    "planilha_1": {
        "id": "1teFFy38hvUmAn1Cfr6m0EXSaAhOvCUohtAH5MjQ6zbo",
        "gid": 262102344
    },
    "planilha_2": {
        "id": "1RYbTV2AzzVBswO_5gzDKSSSR1BiNuUF-Di3pZkjHs_s",
        "gid": 1076101217
    },
    "planilha_3": {
        "id": "1r-tV6Pecy_TI74jebhA7wQMfaEBbzhaEO2PFOXp9J8I",
        "gid": 1818821254
    },
    "planilha_4": {
        "id": "1oLfGkaSge7Jx5RCeXv1Pv_OrMMG4Rhxcez1d7zAGY0w",
        "gid": 650689614
    },
    "planilha_5": {
        "id": "1NFr87VLSvs_dcQujmEeMXHixBfPiuMbyR3EBAurEh-M",
        "gid": 2086986679
    }
}

# Mapeamento do código da secretaria para a entidade
CHECKLIST_UO = {
    "17": "DMAE",
    "18": "IPREMU",
    "19": "FUTEL",
    "20": "FERUB",
    "21": "EMAM",
    "38": "ARESAN"
}

CHECKLIST_SIGLAS = tuple(CHECKLIST_UO.values())

# Cache
CHECKLIST_CACHE = {
    "atualizado": 0,
    "chaves": set(),
    "fontes_ok": {}
}


def normalizar_checklist_texto(valor):
    texto = str(valor or "").upper()

    texto = unicodedata.normalize("NFKD", texto)

    texto = "".join(
        c for c in texto
        if not unicodedata.combining(c)
    )

    texto = texto.replace("–", "-").replace("—", "-")

    return texto.strip()

# ==========================================================
# INTERPRETA UMA CÉLULA DA COLUNA D
# ==========================================================

def extrair_requisicoes_checklist(valor):

    texto = normalizar_checklist_texto(valor)

    if not texto:
        return set()

    # ==================================================
    # IDENTIFICA ENTIDADE
    # ==================================================

    entidade = "PMU"

    for sigla in CHECKLIST_SIGLAS:

        if re.search(
            rf"(?<![A-Z]){sigla}(?![A-Z0-9])",
            texto
        ):
            entidade = sigla
            break

    # ==================================================
    # REMOVE AS SIGLAS
    # ==================================================

    texto_numeros = texto

    for sigla in CHECKLIST_SIGLAS:

        texto_numeros = re.sub(
            rf"(?<![A-Z]){sigla}(?![A-Z0-9])",
            " ",
            texto_numeros
        )

    # ==================================================
    # IDENTIFICA SOMENTE O ÚLTIMO ANO
    # ==================================================

    padrao_ano = r"(?<!\d)((?:19|20)\d{2})(?!\d)"

    ocorrencias = list(
        re.finditer(padrao_ano, texto_numeros)
    )

    ano = None

    if ocorrencias:

        # O último número de quatro dígitos é o ano
        ultima_ocorrencia = ocorrencias[-1]

        ano = ultima_ocorrencia.group(1)

        # Remove somente o ano, preservando os demais números
        inicio = ultima_ocorrencia.start()
        fim = ultima_ocorrencia.end()

        texto_numeros = (
            texto_numeros[:inicio]
            + " "
            + texto_numeros[fim:]
        )

    # ==================================================
    # EXTRAI TODOS OS NÚMEROS DAS REQUISIÇÕES
    # ==================================================

    numeros = re.findall(
        r"\d+",
        texto_numeros
    )

    resultado = set()

    for numero in numeros:

        resultado.add((
            numero,
            ano,
            entidade
        ))

    return resultado

# ==========================================================
# IDENTIFICA ENTIDADE DA REQUISIÇÃO NO BANCO
# ==========================================================

def entidade_requisicao_banco(r):

    secretaria = str(
        r.get("secretaria") or ""
    ).strip()

    # Os dois primeiros dígitos identificam a UO
    m = re.match(
        r"^\s*(\d{2})\b",
        secretaria
    )

    if m:

        codigo = m.group(1)

        return CHECKLIST_UO.get(
            codigo,
            "PMU"
        )

    # Fallback: tenta identificar pela própria chave
    chave = str(r.get("chave") or "")

    for sigla in CHECKLIST_SIGLAS:

        if re.search(
            rf"(?<![A-Z0-9]){sigla}(?![A-Z0-9])",
            chave.upper()
        ):
            return sigla

    return "PMU"


# ==========================================================
# EXTRAI NÚMERO E ANO DA CHAVE DO SISTEMA
# ==========================================================

def dados_chave_requisicao(chave):

    chave = str(chave or "").strip()

    if not chave:
        return None, None

    # Primeiro componente: número da requisição
    m = re.match(
        r"^\s*(\d+)",
        chave
    )

    if not m:
        return None, None

    numero = m.group(1)

    # Identifica o ano na chave
    anos = re.findall(
        r"(?<!\d)(?:19|20)\d{2}(?!\d)",
        chave
    )

    ano = anos[-1] if anos else None

    return numero, ano


# ==========================================================
# DOWNLOAD DE UMA PLANILHA
# ==========================================================


def baixar_planilha_checklist(planilha_id, gid=None):

    url = (
        f"https://docs.google.com/spreadsheets/d/"
        f"{planilha_id}/export"
    )

    params = {
        "format": "csv"
    }

    if gid is not None:
        params["gid"] = str(gid)

    resposta = requests.get(
        url,
        params=params,
        timeout=(10, 30),
        headers={
            "User-Agent": "Mozilla/5.0"
        }
    )

    print(
        f"CHECKLIST HTTP: {resposta.status_code} "
        f"| URL: {resposta.url} "
        f"| CONTENT-TYPE: {resposta.headers.get('Content-Type')}"
    )

    resposta.raise_for_status()

    conteudo = resposta.content.decode(
        "utf-8-sig",
        errors="replace"
    )

    # Verifica se Google retornou uma página HTML
    # em vez dos dados CSV
    if (
        conteudo.lstrip().lower().startswith("<html")
        or conteudo.lstrip().lower().startswith("<!doctype html")
        or "text/html" in resposta.headers.get(
            "Content-Type", ""
        ).lower()
    ):
        raise ValueError(
            "Google Sheets retornou HTML em vez de CSV. "
            "Verifique o compartilhamento da planilha "
            "e o GID da aba."
        )

    return conteudo

# ==========================================================
# CARREGA AS DUAS PLANILHAS COM CACHE
# ==========================================================

def carregar_checklists_google():

    agora = time.time()

    fontes_anteriores = CHECKLIST_CACHE["fontes_ok"]

    ttl = (
        86400
        if fontes_anteriores
        and all(fontes_anteriores.values())
        else 300
    )

    if (
        CHECKLIST_CACHE["atualizado"]
        and agora - CHECKLIST_CACHE["atualizado"] < ttl
    ):
        return (
            CHECKLIST_CACHE["chaves"],
            CHECKLIST_CACHE["fontes_ok"]
        )

    todas_chaves = set()

    fontes_ok = {
        nome: False
        for nome in CHECKLIST_PLANILHAS
    }

    with ThreadPoolExecutor(max_workers=2) as executor:

        tarefas = {
            executor.submit(
                baixar_planilha_checklist,
                config["id"],
                config["gid"]
            ): nome

            for nome, config in CHECKLIST_PLANILHAS.items()
        }

        for futuro in as_completed(tarefas):

            nome = tarefas[futuro]

            try:

                conteudo = futuro.result()

                leitor = csv.reader(
                    io.StringIO(conteudo)
                )

                chaves_planilha = set()
                linhas_validas = 0

                for linha in leitor:

                    # Coluna D
                    if len(linha) <= 3:
                        continue

                    valor = linha[3]

                    if not valor.strip():
                        continue

                    linhas_validas += 1

                    encontradas = extrair_requisicoes_checklist(
                        valor
                    )

                    chaves_planilha.update(encontradas)

                if linhas_validas == 0:
                    raise ValueError(
                        "Nenhuma linha válida encontrada na coluna D."
                    )

                todas_chaves.update(chaves_planilha)

                fontes_ok[nome] = True

                print(
                    f"CHECKLIST {nome}: "
                    f"{linhas_validas} linhas lidas | "
                    f"{len(chaves_planilha)} combinações encontradas."
                )

            except Exception as e:

                print(
                    f"ERRO CHECKLIST [{nome}]: "
                    f"{type(e).__name__}: {e}"
                )

    CHECKLIST_CACHE["chaves"] = todas_chaves
    CHECKLIST_CACHE["fontes_ok"] = fontes_ok
    CHECKLIST_CACHE["atualizado"] = agora

    print(
        "CHECKLIST RESULTADO:",
        fontes_ok,
        "| TOTAL DE COMBINAÇÕES:",
        len(todas_chaves)
    )

    return todas_chaves, fontes_ok

# ==========================================================
# VERIFICA SE A REQUISIÇÃO POSSUI CHECKLIST
# ==========================================================

def verificar_checklist_requisicao(
    requisicao,
    chaves_planilhas,
    fontes_ok
):

    numero, ano = dados_chave_requisicao(
        requisicao.get("chave")
    )

    if not numero:
        return "indisponivel"

    entidade = entidade_requisicao_banco(
        requisicao
    )

    # Compara número, ano e entidade
    for numero_planilha, ano_planilha, entidade_planilha in chaves_planilhas:

        if numero != numero_planilha:
            continue

        if entidade != entidade_planilha:
            continue

        if ano_planilha and ano and ano_planilha != ano:
            continue

        # Encontrou em qualquer uma das planilhas
        return "sim"

    # Só apresenta X quando as duas consultas funcionaram
    if all(fontes_ok.values()):
        return "nao"

    # Se alguma planilha falhou, não afirma que não existe
    return "indisponivel"


# ==========================================================
# CHECKLIST PDF - GOOGLE DRIVE
# ==========================================================

DRIVE_CHECKLIST_FOLDER = "1X7Y-Y-quhNM9AmB2wugdYLGfjawsvx4A"

GOOGLE_DRIVE_API_KEY = "AIzaSyBLrC9LKmQqe_DbLcR-tLb3zbkM9tCwzU4"
DRIVE_API_URL = "https://www.googleapis.com/drive/v3/files"

# Cache dos PDFs
CHECKLIST_PDF_CACHE = {
    "atualizado": 0,
    "arquivos": {},
    "ok": False
}


# ==========================================================
# IDENTIFICA A REQUISIÇÃO PELO NOME DO PDF
# ==========================================================

def extrair_chave_pdf(nome_arquivo):

    nome = str(nome_arquivo or "")

    # Procura o trecho Req
    m = re.search(
        r"\bREQ(?:UISI[ÇC][AÃ]O)?\s*",
        nome,
        flags=re.IGNORECASE
    )

    if not m:
        return set()

    # Ignora tudo que vem antes de Req
    trecho = nome[m.end():]

    # Remove extensão
    trecho = re.sub(
        r"\.pdf$",
        "",
        trecho,
        flags=re.IGNORECASE
    )

    # Reutiliza o interpretador das planilhas
    return extrair_requisicoes_checklist(trecho)


# ==========================================================
# PERCORRE TODAS AS PASTAS E SUBPASTAS DO DRIVE
# ==========================================================

def listar_pdfs_drive_checklist():

    if not GOOGLE_DRIVE_API_KEY:
        raise ValueError(
            "GOOGLE_DRIVE_API_KEY não configurada no Render."
        )

    pastas_pendentes = [
        DRIVE_CHECKLIST_FOLDER
    ]

    pastas_visitadas = set()

    arquivos_por_chave = {}

    total_pdfs = 0

    while pastas_pendentes:

        pasta_id = pastas_pendentes.pop()

        if pasta_id in pastas_visitadas:
            continue

        pastas_visitadas.add(pasta_id)

        page_token = None

        while True:

            params = {
                "key": GOOGLE_DRIVE_API_KEY,

                "q": (
                    f"'{pasta_id}' in parents "
                    "and trashed = false"
                ),

                "pageSize": 1000,

                "fields": (
                    "nextPageToken,"
                    "files(id,name,mimeType,webViewLink,modifiedTime)"
                ),

                "supportsAllDrives": True,
                "includeItemsFromAllDrives": True
            }

            if page_token:
                params["pageToken"] = page_token

            resposta = requests.get(
                DRIVE_API_URL,
                params=params,
                timeout=(5, 25)
            )

            resposta.raise_for_status()

            dados = resposta.json()

            for arquivo in dados.get("files", []):

                nome = arquivo.get("name", "")

                mime = arquivo.get("mimeType", "")

                # Se for uma subpasta, entra nela também
                if mime == "application/vnd.google-apps.folder":

                    pastas_pendentes.append(
                        arquivo["id"]
                    )

                    continue

                # Considera somente PDFs
                if (
                    mime != "application/pdf"
                    and not nome.lower().endswith(".pdf")
                ):
                    continue

                total_pdfs += 1

                # Identifica número, ano e entidade
                chaves = extrair_chave_pdf(nome)

                if not chaves:
                    print(
                        "PDF sem padrão de requisição:",
                        nome
                    )
                    continue

                link = arquivo.get("webViewLink")

                if not link:
                    link = (
                        "https://drive.google.com/file/d/"
                        f"{arquivo['id']}/view"
                    )

                registro_pdf = {
                    "id": arquivo["id"],
                    "nome": nome,
                    "link": link,
                    "modificado": arquivo.get(
                        "modifiedTime", ""
                    )
                }

                # Um PDF pode identificar mais de uma requisição
                for chave in chaves:

                    arquivos_por_chave.setdefault(
                        chave, []
                    ).append(registro_pdf)

            page_token = dados.get("nextPageToken")

            if not page_token:
                break

    # Ordena os PDFs pela última modificação
    for chave in arquivos_por_chave:

        arquivos_por_chave[chave].sort(
            key=lambda x: x["modificado"],
            reverse=True
        )

    print(
        "CHECKLIST DRIVE:",
        len(pastas_visitadas),
        "pastas consultadas |",
        total_pdfs,
        "PDFs localizados |",
        len(arquivos_por_chave),
        "chaves identificadas"
    )

    return arquivos_por_chave

# ==========================================================
# CARREGAMENTO COM CACHE
# ==========================================================

def carregar_pdfs_checklist_drive():

    agora = time.time()

    # 24 horas se funcionar; 5 minutos se houver falha
    ttl = (
        86400
        if CHECKLIST_PDF_CACHE["ok"]
        else 300
    )

    # Verifica se o cache ainda é válido
    if (
        CHECKLIST_PDF_CACHE["atualizado"]
        and agora - CHECKLIST_PDF_CACHE["atualizado"] < ttl
    ):

        return (
            CHECKLIST_PDF_CACHE["arquivos"],
            CHECKLIST_PDF_CACHE["ok"]
        )

    try:

        arquivos = listar_pdfs_drive_checklist()

        CHECKLIST_PDF_CACHE["arquivos"] = arquivos
        CHECKLIST_PDF_CACHE["atualizado"] = agora
        CHECKLIST_PDF_CACHE["ok"] = True

        print("CHECKLIST DRIVE: cache atualizado com sucesso.")

        return arquivos, True

    except Exception as e:

        print(
            "ERRO NA BUSCA DOS PDFs:",
            type(e).__name__,
            str(e)
        )

        CHECKLIST_PDF_CACHE["atualizado"] = agora
        CHECKLIST_PDF_CACHE["ok"] = False

        return (
            CHECKLIST_PDF_CACHE["arquivos"],
            False
        )


# ==========================================================
# LOCALIZA PDF DA REQUISIÇÃO
# ==========================================================

def localizar_pdf_requisicao(r, indice_pdfs):

    numero, ano = dados_chave_requisicao(
        r.get("chave")
    )

    if not numero or not ano:
        return []

    entidade = entidade_requisicao_banco(r)

    chave = (
        numero,
        ano,
        entidade
    )

    return indice_pdfs.get(chave, [])

# ==========================================================
# ATUALIZAÇÃO MANUAL CHECKLIST PDF E PLANILHAS
# ==========================================================

@app.route("/atualizar-cache-checklists")
def atualizar_cache_checklists():

    if "user" not in session:
        return redirect("/")

    # Somente administrador pode forçar atualização
    if session.get("perfil") != "admin":
        return "Acesso negado", 403

    try:

        # Invalida cache das planilhas
        CHECKLIST_CACHE["atualizado"] = 0

        # Invalida cache dos PDFs
        CHECKLIST_PDF_CACHE["atualizado"] = 0

        # Executa imediatamente as duas atualizações
        checklist_chaves, checklist_fontes = (
            carregar_checklists_google()
        )

        indice_pdfs, consulta_pdfs_ok = (
            carregar_pdfs_checklist_drive()
        )

        print("====================================")
        print("ATUALIZAÇÃO MANUAL DOS CHECKLISTS")
        print("PLANILHAS:", checklist_fontes)
        print("COMBINAÇÕES:", len(checklist_chaves))
        print("PDFs encontrados:", len(indice_pdfs))
        print("DRIVE OK:", consulta_pdfs_ok)
        print("====================================")

        return redirect("/requisicoes")

    except Exception as e:

        print("ERRO NA ATUALIZAÇÃO MANUAL:", e)

        return f"Erro ao atualizar checklists: {e}", 500

@app.route("/requisicoes", methods=["GET", "POST"])
def requisicoes():
    if "user" not in session:
        return redirect("/")

    con = get_db()
    cur = con.cursor()

    # ======================================================
    # ATUALIZAÇÃO INLINE / EXCLUSÃO
    # ======================================================
    if request.method == "POST":
        try:
            acao = request.form.get("acao")
            req_id = request.form.get("id")

            if not acao or not req_id:
                return "Ação ou ID inválido", 400

            # ==========================================
            # EXCLUIR → SÓ ADMIN
            # ==========================================
            if acao == "excluir":
                if session["perfil"] != "admin":
                    return "Acesso negado", 403

                cur.execute(
                    "DELETE FROM requisicoes WHERE id = %s",
                    (req_id,)
                )
                con.commit()
                return "OK"

            # ==========================================
            # ATUALIZAR CAMPOS
            # ==========================================
            if acao == "atualizar":

                status = request.form.get("status_analise")
                tipo = request.form.get("tipo")
                criterio = request.form.get("criterio")
                servidor_id = request.form.get("servidor_id")
                nota = request.form.get("nota")
                num_nota = request.form.get("num_nota")
                oficio = request.form.get("oficio")
                monitoramento = request.form.get("monitoramento")
                monitoramento_resposta = request.form.get(
                    "monitoramento_resposta"
                )
                observacoes = request.form.get("observacoes")

                if monitoramento == "undefined":
                    monitoramento = None

                if nota == "undefined":
                    nota = None

                if session["perfil"] != "admin":

                    cur.execute(
                        """
                        SELECT servidor_id
                        FROM requisicoes
                        WHERE id = %s
                        """,
                        (req_id,)
                    )

                    dono = cur.fetchone()

                    if (
                        not dono
                        or dono["servidor_id"] != session["user_id"]
                    ):
                        return "Acesso negado", 403

                    # Pode alterar status + campos operacionais
                    cur.execute(
                        """
                        UPDATE requisicoes
                        SET
                            status_analise = %s,
                            num_nota = NULLIF(%s, ''),
                            oficio = NULLIF(%s, ''),
                            monitoramento = NULLIF(%s, ''),
                            monitoramento_resposta = NULLIF(%s, ''),
                            observacoes = NULLIF(%s, '')
                        WHERE id = %s
                        """,
                        (
                            status,
                            num_nota,
                            oficio,
                            monitoramento,
                            monitoramento_resposta,
                            observacoes,
                            req_id
                        )
                    )

                else:

                    cur.execute(
                        """
                        UPDATE requisicoes
                        SET
                            status_analise = NULLIF(%s, ''),
                            tipo = NULLIF(%s, ''),
                            criterio = NULLIF(%s, ''),

                            data_inicio = CASE
                                WHEN NULLIF(%s, '') IS NOT NULL
                                     AND requisicoes.data_inicio IS NULL
                                THEN (NOW() AT TIME ZONE
                                      'America/Sao_Paulo')::date
                                ELSE requisicoes.data_inicio
                            END,

                            servidor_id = NULLIF(%s, '')::INTEGER,
                            nota = NULLIF(%s, ''),
                            num_nota = NULLIF(%s, ''),
                            oficio = NULLIF(%s, ''),
                            monitoramento = NULLIF(%s, ''),
                            monitoramento_resposta = NULLIF(%s, ''),
                            observacoes = NULLIF(%s, '')

                        WHERE id = %s
                        """,
                        (
                            status,
                            tipo,
                            criterio,
                            servidor_id,
                            servidor_id,
                            nota,
                            num_nota,
                            oficio,
                            monitoramento,
                            monitoramento_resposta,
                            observacoes,
                            req_id
                        )
                    )

                if status == "ANALISADO":

                    cur.execute(
                        """
                        SELECT MAX(h.data) AS ultima_data
                        FROM horas h
                        JOIN horas_requisicoes hr
                            ON hr.hora_id = h.id
                        WHERE hr.requisicao_id = %s
                        """,
                        (req_id,)
                    )

                    row = cur.fetchone()

                    if row and row["ultima_data"]:
                        cur.execute(
                            """
                            UPDATE requisicoes
                            SET
                                data_fim = %s,
                                data_conclusao = NOW()
                            WHERE id = %s
                            """,
                            (row["ultima_data"], req_id)
                        )

                con.commit()
                return "OK"

            # ==========================================
            # ATUALIZAR DATA → ADMIN
            # ==========================================
            if acao == "atualizar_campo":

                if session["perfil"] != "admin":
                    return "Acesso negado", 403

                campo = request.form.get("campo")
                valor = request.form.get("valor")

                if campo not in ("data_inicio", "data_fim"):
                    return "Campo inválido", 400

                cur.execute(
                    f"UPDATE requisicoes SET {campo}=%s WHERE id=%s",
                    (valor or None, req_id)
                )

                con.commit()
                return "OK"

            return "Ação desconhecida", 400

        except Exception as e:
            con.rollback()
            print("ERRO POST /requisicoes:", e)
            return "Erro interno", 500

        finally:
            con.close()

    # ======================
    # LISTAGEM
    # ======================
    page = int(request.args.get("page", 1))
    per_page = int(request.args.get("per_page", 200))
    offset = (page - 1) * per_page

    status = request.args.get("status")
    q = request.args.get("q")

    base_sql = """
    FROM requisicoes r
    LEFT JOIN colaboradores c ON c.id = r.servidor_id
    WHERE 1=1
    """

    params = []

    if status:
        base_sql += " AND r.status_analise = %s"
        params.append(status)

    if q:
        base_sql += """
        AND (
            r.chave ILIKE %s OR
            r.sigla ILIKE %s OR
            r.valor_requisicao::text ILIKE %s OR
            c.nome ILIKE %s
        )
        """

        like = f"%{q}%"
        params.extend([like, like, like, like])

    # =================================================
    # BUSCA UMA A MAIS PARA SABER SE TEM PRÓXIMA PÁGINA
    # =================================================
    cur.execute(
        f"""
        SELECT r.*, c.nome AS servidor
        {base_sql}
        ORDER BY r.created_at DESC
        LIMIT %s OFFSET %s
        """,
        params + [per_page + 1, offset]
    )

    rows = cur.fetchall()

    tem_proxima = len(rows) > per_page
    rows = rows[:per_page]

    tem_anterior = page > 1

    # ======================================================
    # VERIFICA CHECKLIST DAS REQUISIÇÕES DA PÁGINA
    # ======================================================

    checklist_chaves, checklist_fontes = carregar_checklists_google()

    for r in rows:
        r["checklist_status"] = verificar_checklist_requisicao(
            r,
            checklist_chaves,
            checklist_fontes
        )

    # ======================================================
    # COLABORADORES
    # ======================================================

    cur.execute(
        "SELECT id, nome FROM colaboradores ORDER BY nome"
    )
    colaboradores = cur.fetchall()

    from datetime import date
    hoje = date.today().isoformat()

    # ======================================================
    # BUSCA OS PDFs DE NOTA E RESPOSTA
    # USANDO O NUM_NOTA DA REQUISIÇÃO
    # ======================================================

    numeros_notas = list({
        str(r["num_nota"]).strip()
        for r in rows
        if r.get("num_nota") is not None
        and str(r["num_nota"]).strip()
    })

    pdfs_notas_por_numero = {}
    pdfs_respostas_por_numero = {}

    if numeros_notas:

        # ------------------------------------------
        # PDFs DAS NOTAS
        # Tabela: notas_auditoria_notas
        # ------------------------------------------
        cur.execute(
            """
            SELECT
                num_nota::text AS num_nota,
                drive_file_id,
                web_view_link
            FROM notas_auditoria_notas
            WHERE num_nota::text = ANY(%s::text[])
            ORDER BY criado_em DESC, id DESC
            """,
            (numeros_notas,)
        )

        arquivos_notas = cur.fetchall()

        for arquivo in arquivos_notas:

            numero = str(
                arquivo["num_nota"] or ""
            ).strip()

            if not numero:
                continue

            link = arquivo["web_view_link"] or (
                "https://drive.google.com/file/d/"
                f"{arquivo['drive_file_id']}/view"
            )

            pdfs_notas_por_numero.setdefault(
                numero, []
            ).append({
                "link": link
            })

        # ------------------------------------------
        # PDFs DAS RESPOSTAS
        # Tabela: notas_auditoria_respostas
        # ------------------------------------------
        cur.execute(
            """
            SELECT
                num_nota::text AS num_nota,
                drive_file_id,
                web_view_link
            FROM notas_auditoria_respostas
            WHERE num_nota::text = ANY(%s::text[])
            ORDER BY criado_em DESC, id DESC
            """,
            (numeros_notas,)
        )

        arquivos_respostas = cur.fetchall()

        for arquivo in arquivos_respostas:

            numero = str(
                arquivo["num_nota"] or ""
            ).strip()

            if not numero:
                continue

            link = arquivo["web_view_link"] or (
                "https://drive.google.com/file/d/"
                f"{arquivo['drive_file_id']}/view"
            )

            pdfs_respostas_por_numero.setdefault(
                numero, []
            ).append({
                "link": link
            })

    # Vincula os PDFs a cada requisição da página
    for r in rows:

        numero = str(
            r.get("num_nota") or ""
        ).strip()

        r["pdf_nota"] = pdfs_notas_por_numero.get(
            numero, []
        )

        r["pdf_resposta"] = pdfs_respostas_por_numero.get(
            numero, []
        )

    con.close()

    # ======================================================
    # LOCALIZA OS PDFs DOS CHECKLISTS
    # ======================================================

    indice_pdfs, consulta_pdfs_ok = carregar_pdfs_checklist_drive()

    for r in rows:

        r["pdf_checklist"] = localizar_pdf_requisicao(
            r,
            indice_pdfs
        )

        r["pdf_checklist_consulta_ok"] = consulta_pdfs_ok

    # ======================================================
    # HTML
    # ======================================================

    html = """

    <style>
    tr.andamento {
        background: #ffe5e5;
    }

    tr.analisando {
        background: #fff7cc;
    }

    tr.analisado {
        background: #e5ffe5;
    }

    .btn.andamento {
        background: #d9534f;
        color: #fff;
    }

    .btn.analisando {
        background: #f0ad4e;
    }

    .btn.analisado {
        background: #5cb85c;
        color: #fff;
    }

    .btn.all {
        background: #0275d8;
        color: #fff;
    }

    .btn.ativo {
        outline: 2px solid #000;
    }

    #tbl {
        border-collapse: collapse;
        position: relative;
    }

    /* CABEÇALHO FIXO */
    #tbl th {
        position: sticky;
        top: 0;
        background: #dce8fb !important;
        color: #333;
        z-index: 10;
        text-align: center;
        padding: 8px;
        border: 1px solid #c5d3e5;
        white-space: nowrap;
    }

    /* COLUNA CHAVE */
    #tbl th:nth-child(1),
    #tbl td:nth-child(1) {
        position: sticky;
        left: 0;
        background: white;
        z-index: 9;
        min-width: 170px;
    }

    /* COLUNA CORTE */
    #tbl th:nth-child(2),
    #tbl td:nth-child(2) {
        position: sticky;
        left: 170px;
        background: white;
        z-index: 9;
        min-width: 110px;
    }

    /* CABEÇALHO ACIMA DAS COLUNAS FIXAS */
    #tbl th:nth-child(1),
    #tbl th:nth-child(2) {
        z-index: 11;
    }

    .acoes-cell {
        white-space: nowrap;
        min-width: 130px;
    }

    .acao-icone {
        display: inline-flex;
        align-items: center;
        justify-content: center;
        width: 30px;
        height: 30px;
        margin: 0 2px;
        border: none;
        border-radius: 6px;
        background: #f1f3f5;
        text-decoration: none;
        font-size: 16px;
        cursor: pointer;
        vertical-align: middle;
    }

    .acao-icone:hover {
        background: #e2e6ea;
        transform: translateY(-1px);
    }

    .acao-pdf {
        background: #fde8e7;
    }

    .acao-pdf:hover {
        background: #f8cfcc;
    }

    .checklist-cell {
        text-align: center;
        min-width: 85px;
        font-size: 22px;
        font-weight: bold;
    }

    .checklist-ok {
        color: #198754;
    }

    .checklist-nao {
        color: #dc3545;
    }

    .checklist-erro {
        color: #e0a000;
    }

    .pdf-checklist-cell {
        text-align: center;
        min-width: 110px;
    }

    /* COLUNAS DOS PDFs DA NOTA E DA RESPOSTA */
    .pdf-vinculado-cell {
        text-align: center;
        min-width: 65px;
        white-space: nowrap;
    }

    .pdf-lista {
        position: absolute;
        right: 0;
        top: 32px;
        z-index: 100;
        background: white;
        border: 1px solid #ccc;
        border-radius: 8px;
        padding: 10px;
        min-width: 260px;
        max-width: 400px;
        max-height: 250px;
        overflow-y: auto;
        box-shadow: 0 3px 10px rgba(0,0,0,.15);
    }

    .pdf-lista a {
        display: block;
        padding: 7px;
        color: #333;
        text-decoration: none;
        border-bottom: 1px solid #eee;
        white-space: normal;
        overflow-wrap: anywhere;
    }

    .pdf-lista a:hover {
        background: #f1f3f5;
    }

    .revisao-select {
        min-width: 85px;
        padding: 5px;
        border-radius: 6px;
        font-weight: bold;
        text-align: center;
        cursor: pointer;
    }

    .revisao-sim {
        background: #d1fae5;
        color: #065f46;
        border: 1px solid #198754;
    }

    .revisao-nao {
        background: #fee2e2;
        color: #991b1b;
        border: 1px solid #dc3545;
    }

    .revisao-select:disabled {
        opacity: 1;
        cursor: not-allowed;
    }
    </style>

    <h3>Requisições</h3>

    <div style="margin-bottom:10px;display:flex;gap:8px;flex-wrap:wrap">

        <a class="btn all {% if not status %}ativo{% endif %}"
           href="/requisicoes">
            TODOS
        </a>

        <a class="btn andamento {% if status=='ANDAMENTO' %}ativo{% endif %}"
           href="/requisicoes?status=ANDAMENTO{% if q %}&q={{ q }}{% endif %}">
            ANDAMENTO
        </a>

        <a class="btn analisando {% if status=='ANALISANDO' %}ativo{% endif %}"
           href="/requisicoes?status=ANALISANDO{% if q %}&q={{ q }}{% endif %}">
            ANALISANDO
        </a>

        <a class="btn analisado {% if status=='ANALISADO' %}ativo{% endif %}"
           href="/requisicoes?status=ANALISADO{% if q %}&q={{ q }}{% endif %}">
            ANALISADO
        </a>

    </div>

    <form method="get" style="margin-bottom:10px;">

        {% if status %}
            <input type="hidden" name="status" value="{{ status }}">
        {% endif %}

        <input
            type="text"
            name="q"
            value="{{ q or '' }}"
            placeholder="Pesquisar em todas as requisições..."
            style="width:100%;padding:8px;"
        >

    </form>

    <div style="margin:10px 0; display:flex; gap:10px; align-items:center; flex-wrap:wrap;">

        {% if page > 1 %}

            <a href="?page=1{% if status %}&status={{status}}{% endif %}{% if q %}&q={{q}}{% endif %}">
                ⏮ Primeira
            </a>

            <a href="?page={{ page-1 }}{% if status %}&status={{status}}{% endif %}{% if q %}&q={{q}}{% endif %}">
                ◀ Anterior
            </a>

        {% endif %}

        <span>Página {{ page }}</span>

        {% if tem_proxima %}

            <a href="?page={{ page+1 }}{% if status %}&status={{status}}{% endif %}{% if q %}&q={{q}}{% endif %}">
                Próxima ▶
            </a>

        {% endif %}

    </div>

    <div style="overflow:auto; margin-top:10px; max-height:70vh;">

        <table id="tbl" style="min-width:1550px;">

            <tr>
                <th>Chave</th>
                <th>Corte</th>
                <th>Valor</th>
                <th>Status</th>
                <th>Tipo</th>
                <th>Critério</th>
                <th>Responsável</th>
                <th>Início</th>
                <th>Fim</th>
                <th>Nº Nota</th>
                <th>Ofício</th>
                <th>Monitoramento</th>
                <th>Ações</th>
                <th>Checklist</th>
                <th>PDF Checklist</th>
                <th>Nota</th>
                <th>Resp.</th>
                <th>Revisão</th>
            </tr>

            {% for r in rows %}

            <tr class="{{ r.status_analise|lower }}">

                <td>{{ r.chave }}</td>

                <td>
                    {{ fmt(r.data_corte) if r.data_corte else "" }}
                </td>

                <td>
                    {{ fmt_br(r.valor_requisicao) }}
                </td>

                <td style="white-space:nowrap;">

                    <select
                        onchange="salvar({{ r.id }})"
                        id="status_{{ r.id }}"
                        style="min-width:90px; padding:2px;"
                    >

                        <option value=""></option>

                        {% for s in ['ANDAMENTO','ANALISANDO','ANALISADO'] %}

                            <option
                                value="{{ s }}"
                                {% if r.status_analise==s %}selected{% endif %}
                            >
                                {{ s }}
                            </option>

                        {% endfor %}

                    </select>

                </td>

                <td style="white-space:nowrap;">

                    <select
                        onchange="salvar({{ r.id }})"
                        id="tipo_{{ r.id }}"
                        style="min-width:70px; padding:2px;"
                    >

                        <option value=""></option>

                        {% for t in ['CONTRATAÇÃO','LIQUIDAÇÃO','ADITAMENTO'] %}

                            <option
                                value="{{ t }}"
                                {% if r.tipo==t %}selected{% endif %}
                            >
                                {{ t }}
                            </option>

                        {% endfor %}

                    </select>

                </td>

                <td style="white-space:nowrap;">

                    <select
                        onchange="salvar({{ r.id }})"
                        id="criterio_{{ r.id }}"
                        style="min-width:70px; padding:2px;"
                    >

                        <option value=""></option>

                        {% for c in ['MATERIALIDADE','RELEVÂNCIA','RISCO','ENGENHARIA'] %}

                            <option
                                value="{{ c }}"
                                {% if r.criterio==c %}selected{% endif %}
                            >
                                {{ c }}
                            </option>

                        {% endfor %}

                    </select>

                </td>

                <td>

                    <select
                        onchange="salvar({{ r.id }}, true)"
                        id="servidor_{{ r.id }}"
                    >

                        <option value=""></option>

                        {% for col in colaboradores %}

                            <option
                                value="{{ col.id }}"
                                {% if r.servidor_id==col.id %}selected{% endif %}
                            >
                                {{ col.nome }}
                            </option>

                        {% endfor %}

                    </select>

                </td>

                <td>

                    <input
                        type="date"
                        id="data_inicio_{{ r.id }}"
                        value="{{ r.data_inicio if r.data_inicio else '' }}"
                        onchange="atualizarCampo({{ r.id }}, 'data_inicio', this.value)"
                    >

                </td>

                <td>

                    <input
                        type="date"
                        value="{{ r.data_fim or '' }}"
                        onchange="atualizarCampo({{ r.id }}, 'data_fim', this.value)"
                    >

                </td>

                <td>

                    <input
                        type="text"
                        value="{{ r.num_nota or '' }}"
                        id="num_nota_{{ r.id }}"
                        onchange="salvar({{ r.id }})"
                        style="width:90px;"
                    >

                </td>

                <td>

                    <input
                        type="text"
                        value="{{ r.oficio or '' }}"
                        id="oficio_{{ r.id }}"
                        onchange="salvar({{ r.id }})"
                        style="width:100px;"
                    >

                </td>

                <td>

                    <select
                        onchange="salvar({{ r.id }})"
                        id="monitoramento_{{ r.id }}"
                    >

                        <option value=""></option>

                        <option
                            value="SIM"
                            {% if r.monitoramento=='SIM' %}selected{% endif %}
                        >
                            SIM
                        </option>

                        <option
                            value="NÃO"
                            {% if r.monitoramento=='NÃO' %}selected{% endif %}
                        >
                            NÃO
                        </option>

                    </select>

                </td>

                <td class="acoes-cell">

                    {% set url_pdf = gerar_url_pdf_requisicao(r.chave) %}

                    <a
                        href="/requisicao/{{ r.id }}"
                        class="acao-icone"
                        title="Ver requisição"
                    >
                        🔍
                    </a>

                    <a
                        href="/requisicoes/editar/{{ r.id }}"
                        class="acao-icone"
                        title="Editar requisição"
                    >
                        ✏️
                    </a>

                    {% if url_pdf %}

                        <a
                            href="{{ url_pdf }}"
                            target="_blank"
                            rel="noopener noreferrer"
                            class="acao-icone acao-pdf"
                            title="Abrir PDF da requisição"
                        >
                            📄
                        </a>

                    {% endif %}

                    <button
                        onclick="excluir({{ r.id }})"
                        class="acao-icone"
                        title="Excluir"
                    >
                        🗑️
                    </button>

                </td>

                <!-- CHECKLIST -->
                <td class="checklist-cell">

                    {% if r.checklist_status == 'sim' %}

                        <span
                            class="checklist-ok"
                            title="Checklist localizado nas planilhas"
                        >
                            ✓
                        </span>

                    {% elif r.checklist_status == 'nao' %}

                        <span
                            class="checklist-nao"
                            title="Checklist não localizado"
                        >
                            ✕
                        </span>

                    {% else %}

                        <span
                            class="checklist-erro"
                            title="Não foi possível consultar as duas planilhas"
                        >
                            ?
                        </span>

                    {% endif %}

                </td>

                <!-- PDF CHECKLIST -->
                <td class="pdf-checklist-cell">

                    {% if r.pdf_checklist %}

                        {% if r.pdf_checklist|length == 1 %}

                            <a
                                href="{{ r.pdf_checklist[0].link }}"
                                target="_blank"
                                rel="noopener noreferrer"
                                class="acao-icone acao-pdf"
                                title="{{ r.pdf_checklist[0].nome }}"
                            >
                                📄
                            </a>

                        {% else %}

                            <details style="position:relative;">

                                <summary
                                    class="acao-icone acao-pdf"
                                    title="Existem vários PDFs"
                                >
                                    📄 {{ r.pdf_checklist|length }}
                                </summary>

                                <div class="pdf-lista">

                                    {% for pdf in r.pdf_checklist %}

                                        <a
                                            href="{{ pdf.link }}"
                                            target="_blank"
                                            rel="noopener noreferrer"
                                        >
                                            📄 {{ pdf.nome }}
                                        </a>

                                    {% endfor %}

                                </div>

                            </details>

                        {% endif %}

                    {% elif not r.pdf_checklist_consulta_ok %}

                        <span
                            title="Erro na consulta ao Google Drive"
                            style="color:#e0a000;font-weight:bold;"
                        >
                            ?
                        </span>

                    {% else %}

                        <span
                            title="PDF não localizado"
                            style="color:#999;"
                        >
                            —
                        </span>

                    {% endif %}

                </td>

                <!-- PDF DA NOTA -->
                <td class="pdf-vinculado-cell">

                    {% for pdf in r.pdf_nota %}

                        <a
                            href="{{ pdf.link }}"
                            target="_blank"
                            rel="noopener noreferrer"
                            class="acao-icone acao-pdf"
                            title="Abrir PDF da nota"
                            aria-label="Abrir PDF da nota"
                        >
                            📄
                        </a>

                    {% endfor %}

                    {% if not r.pdf_nota %}

                        <span
                            title="PDF da nota não localizado"
                            style="color:#999;"
                        >
                            —
                        </span>

                    {% endif %}

                </td>

                <!-- PDF DA RESPOSTA -->
                <td class="pdf-vinculado-cell">

                    {% for pdf in r.pdf_resposta %}

                        <a
                            href="{{ pdf.link }}"
                            target="_blank"
                            rel="noopener noreferrer"
                            class="acao-icone acao-pdf"
                            title="Abrir PDF da resposta"
                            aria-label="Abrir PDF da resposta"
                        >
                            📄
                        </a>

                    {% endfor %}

                    {% if not r.pdf_resposta %}

                        <span
                            title="PDF da resposta não localizado"
                            style="color:#999;"
                        >
                            —
                        </span>

                    {% endif %}

                </td>

                <!-- REVISÃO -->
                <td>

                    <select
                        id="nota_{{ r.id }}"
                        class="revisao-select {{ 'revisao-sim' if r.nota == 'SIM' else 'revisao-nao' }}"
                        {% if perfil == 'admin' %}
                            onchange="atualizarCorRevisao(this); salvar({{ r.id }})"
                        {% else %}
                            disabled
                            title="Somente administradores podem alterar a revisão"
                        {% endif %}
                    >

                        <option
                            value="SIM"
                            {% if r.nota == 'SIM' %}selected{% endif %}
                        >
                            SIM
                        </option>

                        <option
                            value="NÃO"
                            {% if r.nota != 'SIM' %}selected{% endif %}
                        >
                            NÃO
                        </option>

                    </select>

                </td>

            </tr>

            {% endfor %}

        </table>

    </div>

    <script>

    const podeAtribuirResponsavel =
        {% if perfil == 'admin' %}true{% else %}false{% endif %};


    function salvar(id, responsavelAlterado = false) {

        const fd = new FormData();

        fd.append("acao", "atualizar");
        fd.append("id", id);

        fd.append(
            "status_analise",
            document.getElementById("status_" + id).value
        );

        fd.append(
            "tipo",
            document.getElementById("tipo_" + id).value
        );

        fd.append(
            "criterio",
            document.getElementById("criterio_" + id).value
        );

        fd.append(
            "servidor_id",
            document.getElementById("servidor_" + id).value
        );

        if (podeAtribuirResponsavel) {

            fd.append(
                "nota",
                document.getElementById("nota_" + id).value
            );

        }

        fd.append(
            "num_nota",
            document.getElementById("num_nota_" + id).value
        );

        fd.append(
            "oficio",
            document.getElementById("oficio_" + id).value
        );

        fd.append(
            "monitoramento",
            document.getElementById("monitoramento_" + id).value
        );

        fetch("/requisicoes", {
            method: "POST",
            body: fd
        })

        .then(response => response.text())

        .then(resp => {

            if (resp !== "OK") {

                alert("Erro ao salvar");
                console.error(resp);
                return;

            }

            // Preencher a data na tela após atribuir o responsável.
            if (
                responsavelAlterado &&
                podeAtribuirResponsavel
            ) {

                const responsavel =
                    document.getElementById("servidor_" + id);

                const campoInicio =
                    document.getElementById("data_inicio_" + id);

                if (
                    responsavel &&
                    responsavel.value &&
                    campoInicio &&
                    !campoInicio.value
                ) {

                    const agora = new Date();

                    const ano = agora.getFullYear();

                    const mes = String(
                        agora.getMonth() + 1
                    ).padStart(2, "0");

                    const dia = String(
                        agora.getDate()
                    ).padStart(2, "0");

                    campoInicio.value =
                        `${ano}-${mes}-${dia}`;

                }

            }

        })

        .catch(err => {

            alert("Erro de rede");
            console.error(err);

        });

    }


    function excluir(id) {

        if (!confirm("Excluir esta requisição?")) return;

        let fd = new FormData();

        fd.append("acao", "excluir");
        fd.append("id", id);

        fetch("/requisicoes", {
            method: "POST",
            body: fd
        })
        .then(() => location.reload());

    }


    function atualizarCampo(id, campo, valor) {

        let fd = new FormData();

        fd.append("acao", "atualizar_campo");
        fd.append("id", id);
        fd.append("campo", campo);
        fd.append("valor", valor);

        fetch("/requisicoes", {
            method: "POST",
            body: fd
        });

    }


    function atualizarCorRevisao(select) {

        select.classList.remove(
            "revisao-sim",
            "revisao-nao"
        );

        if (select.value === "SIM") {

            select.classList.add("revisao-sim");

        } else {

            select.classList.add("revisao-nao");

        }

    }

    </script>

    """

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            html
        ),
        rows=rows,
        colaboradores=colaboradores,
        hoje=hoje,
        user=session["user"],
        perfil=session["perfil"],
        page=page,
        tem_proxima=tem_proxima,
        status=status,
        q=q,
        fmt=fmt,
        fmt_br=fmt_br,
        gerar_url_pdf_requisicao=gerar_url_pdf_requisicao
    )

@app.route("/requisicoes/editar/<int:id>", methods=["GET","POST"])
def editar_requisicao(id):
    if "user" not in session:
        return redirect("/")

    if session["perfil"] != "admin":
        return "Acesso negado", 403

    con = get_db()
    cur = con.cursor()

    if request.method == "POST":
        cur.execute("""
            UPDATE requisicoes
            SET
                tipo = NULLIF(%s,''),
                status_analise = NULLIF(%s,''),
                criterio = NULLIF(%s,''),
                servidor_id = %s,
                nota = NULLIF(%s,''),
                num_nota = NULLIF(%s,''),
                oficio = NULLIF(%s,''),
                monitoramento = NULLIF(%s,''),
                monitoramento_resposta = NULLIF(%s,''),
                observacoes = NULLIF(%s,'')
            WHERE id = %s
        """, (
            request.form.get("tipo"),
            request.form.get("status_analise"),
            request.form.get("criterio"),
            request.form.get("servidor_id") or None,
            request.form.get("nota"),
            request.form.get("num_nota"),
            request.form.get("oficio"),
            request.form.get("monitoramento"),
            request.form.get("monitoramento_resposta"),
            request.form.get("observacoes"),
            id
        ))
        con.commit()
        con.close()
        return redirect("/requisicoes")

    cur.execute("SELECT * FROM requisicoes WHERE id = %s", (id,))
    r = cur.fetchone()

    cur.execute("SELECT id, nome FROM colaboradores ORDER BY nome")
    colaboradores = cur.fetchall()

    con.close()

    html = """
    <h3>Editar Requisição</h3>
    
    <form method="post">
    
    <fieldset style="border:1px solid #ccc;padding:10px">
    <legend><b>Dados da Requisição (somente leitura)</b></legend>
    
    <table style="width:100%">
    <tr><td><b>Chave</b></td><td>{{ r.chave }}</td></tr>
    <tr><td><b>Nº Requisição</b></td><td>{{ r.requisicao_num }}</td></tr>
    <tr><td><b>Sigla</b></td><td>{{ r.sigla }}</td></tr>
    <tr><td><b>Secretaria</b></td><td>{{ r.secretaria }}</td></tr>
    <tr><td><b>Tipo Documento</b></td><td>{{ r.tipo_documento }}</td></tr>
    <tr><td><b>Valor</b></td><td>{{ fmt_br(r.valor_requisicao) }}</td></tr>
    <tr><td><b>Solicitante</b></td><td>{{ r.nome_solicitante }}</td></tr>
    <tr><td><b>Status Atual</b></td><td>{{ r.status_atual }}</td></tr>
    <tr><td><b>Data Criação</b></td><td>{{ r.data_criacao }}</td></tr>
    <tr><td><b>Data Tramitação</b></td><td>{{ r.data_tramitacao }}</td></tr>
    <tr><td><b>Natureza Despesa</b></td><td>{{ r.natureza_despesa }}</td></tr>
    <tr><td><b>Item Despesa</b></td><td>{{ r.item_despesa }}</td></tr>
    <tr><td><b>Fornecedor</b></td><td>{{ r.nome_fornecedor }}</td></tr>
    <tr><td><b>Edital</b></td><td>{{ r.edital }}</td></tr>
    <tr><td><b>Contrato</b></td><td>{{ r.contrato }}</td></tr>
    <tr><td><b>Empenho</b></td><td>{{ r.empenho }}</td></tr>
    <tr><td><b>Ficha Despesa</b></td><td>{{ r.ficha_despesa }}</td></tr>
    <tr><td><b>Data Corte</b></td><td>{{ r.data_corte }}</td></tr>
    </table>
    
    </fieldset>
    
    <br>
    
    <fieldset style="border:1px solid #ccc;padding:10px">
    <legend><b>Análise CGM</b></legend>
    
    <label>Status da Análise</label><br>
    <select name="status_analise">
        <option value=""></option>
        {% for s in ['ANDAMENTO','ANALISANDO','ANALISADO'] %}
        <option value="{{s}}" {% if r.status_analise==s %}selected{% endif %}>{{s}}</option>
        {% endfor %}
    </select><br><br>
    
    <label>Tipo</label><br>
    <select name="tipo">
        <option value=""></option>
        {% for t in ['CONTRATAÇÃO','LIQUIDAÇÃO','ADITAMENTO'] %}
        <option value="{{t}}" {% if r.tipo==t %}selected{% endif %}>{{t}}</option>
        {% endfor %}
    </select><br><br>
    
    <label>Critério</label><br>
    <select name="criterio">
        <option value=""></option>
        {% for c in ['MATERIALIDADE','RELEVÂNCIA','RISCO','ENGENHARIA'] %}
        <option value="{{c}}" {% if r.criterio==c %}selected{% endif %}>{{c}}</option>
        {% endfor %}
    </select><br><br>
    
    <label>Responsável</label><br>
    <select name="servidor_id">
        <option value=""></option>
        {% for col in colaboradores %}
        <option value="{{col.id}}" {% if r.servidor_id==col.id %}selected{% endif %}>
            {{col.nome}}
        </option>
        {% endfor %}
    </select><br><br>

    <label>Nota</label><br>
    <select name="nota">
        <option value=""></option>
        <option value="SIM" {% if r.nota=='SIM' %}selected{% endif %}>SIM</option>
        <option value="NÃO" {% if r.nota=='NÃO' %}selected{% endif %}>NÃO</option>
    </select><br><br>
    
    <label>Nº Nota</label><br>
    <input type="text" name="num_nota"
           value="{{ r.num_nota or '' }}"
           style="width:200px;"><br><br>
    
    <label>Ofício</label><br>
    <input type="text" name="oficio"
           value="{{ r.oficio or '' }}"
           style="width:200px;"><br><br>
    
    <label>Monitoramento</label><br>
    <select name="monitoramento">
        <option value=""></option>
        <option value="SIM" {% if r.monitoramento=='SIM' %}selected{% endif %}>SIM</option>
        <option value="NÃO" {% if r.monitoramento=='NÃO' %}selected{% endif %}>NÃO</option>
    </select><br><br>
    
    <label>Resposta do Monitoramento</label><br>
    <input type="text"
           name="monitoramento_resposta"
           value="{{ r.monitoramento_resposta or '' }}"
           style="width:100%;"><br><br>
    
    <label>Observações</label><br>
    <textarea name="observacoes" style="width:100%;min-height:80px;">
    {{ r.observacoes or '' }}
    </textarea>
    </fieldset>
    
    <br>
    
    <button class="btn">Salvar</button>
    <a class="btn" href="/requisicoes">Cancelar</a>
    
    </form>
    """

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        r=r,
        colaboradores=colaboradores,
        user=session["user"],
        perfil=session["perfil"],
        fmt_br=fmt_br,
    )

@app.route("/painel_requisicoes")
def dashboard():
    conn = get_db()
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    # =====================================================
    # UNIVERSO (DISTINTO POR CHAVE)
    # =====================================================
    cur.execute("""
        WITH universo AS (
            SELECT DISTINCT ON (chave)
                chave, sigla, secretaria, tipo, criterio,
                valor_requisicao, status_analise
            FROM requisicoes
            ORDER BY chave, created_at DESC
        )
        SELECT
            COUNT(*) AS qtd_universo,
            SUM(valor_requisicao) AS valor_universo,
            COUNT(*) FILTER (WHERE status_analise='ANALISADO') AS qtd_analisadas,
            SUM(valor_requisicao)
                FILTER (WHERE status_analise='ANALISADO') AS valor_analisado
        FROM universo;
    """)
    cards = cur.fetchone()

    # =====================================================
    # TABELA COMPARATIVA POR SIGLA + TOTAL
    # =====================================================
    cur.execute("""
        WITH universo AS (
            SELECT DISTINCT ON (chave)
                chave, sigla, valor_requisicao, status_analise, num_nota
            FROM requisicoes
            ORDER BY chave, created_at DESC
        ),
        base AS (
            SELECT
                sigla,
        
                COUNT(*) AS qtd_total,
                COUNT(*) FILTER (WHERE status_analise='ANALISADO') AS qtd_analisadas,
        
                SUM(valor_requisicao) AS valor_total,
                SUM(valor_requisicao)
                    FILTER (WHERE status_analise='ANALISADO') AS valor_analisado,
        
                COUNT(DISTINCT num_nota) FILTER (
                    WHERE num_nota IS NOT NULL AND num_nota <> ''
                ) AS qtd_notas,
        
                COUNT(*) FILTER (
                    WHERE num_nota IS NOT NULL AND num_nota <> ''
                ) AS qtd_req_com_nota,
        
                SUM(valor_requisicao) FILTER (
                    WHERE num_nota IS NOT NULL AND num_nota <> ''
                ) AS valor_req_com_nota
        
            FROM universo
            GROUP BY sigla
        )
        
        SELECT *,
            ROUND((valor_analisado/NULLIF(valor_total,0))*100,2) AS perc_valor,
            ROUND((qtd_analisadas::numeric/NULLIF(qtd_total,0))*100,2) AS perc_qtd
        FROM base
        ORDER BY sigla;
    """)
    tabela = cur.fetchall()

    # TOTAL GERAL
    total = {
    "sigla": "TOTAL",
    "qtd_total": cards["qtd_universo"],
    "qtd_analisadas": cards["qtd_analisadas"],
    "valor_total": cards["valor_universo"],
    "valor_analisado": cards["valor_analisado"],

    "perc_valor": round(cards["valor_analisado"] / cards["valor_universo"] * 100, 2)
        if cards["valor_universo"] else 0,

    "perc_qtd": round(cards["qtd_analisadas"] / cards["qtd_universo"] * 100, 2)
        if cards["qtd_universo"] else 0,

    # NOVOS CAMPOS
    "qtd_notas": sum(r["qtd_notas"] or 0 for r in tabela),

    "qtd_req_com_nota": sum(r["qtd_req_com_nota"] or 0 for r in tabela),

    "valor_req_com_nota": sum(r["valor_req_com_nota"] or 0 for r in tabela),
}

    # =====================================================
    # 4 – PIZZA CRITÉRIO (ANALISADAS)
    # =====================================================
    cur.execute("""
    WITH universo AS (
        SELECT DISTINCT ON (chave)
            chave, criterio
        FROM requisicoes
        WHERE status_analise = 'ANALISADO'
          AND criterio IS NOT NULL
        ORDER BY chave, created_at DESC
    )
    SELECT criterio, COUNT(*)::int AS qtd
    FROM universo
    GROUP BY criterio
    ORDER BY criterio;

    """)
    pizza_criterio = cur.fetchall()

    # =====================================================
    # 5 – QTD ANALISADA POR TIPO
    # =====================================================
    cur.execute("""
    WITH universo AS (
        SELECT DISTINCT ON (chave)
            chave, tipo
        FROM requisicoes
        WHERE status_analise='ANALISADO'
          AND tipo IS NOT NULL
        ORDER BY chave, created_at DESC
    )
    SELECT tipo, COUNT(*)::int AS qtd
    FROM universo
    GROUP BY tipo
    ORDER BY tipo;

    """)
    graf_tipo = cur.fetchall()

    # =====================================================
    # 6 – CRITÉRIO × SIGLA (EMPILHADO)
    # =====================================================
    cur.execute("""
        WITH universo AS (
            SELECT DISTINCT ON (chave)
                chave, sigla, criterio
            FROM requisicoes
            WHERE status_analise='ANALISADO'
              AND criterio IS NOT NULL
            ORDER BY chave, created_at DESC
        )
        SELECT sigla, criterio, COUNT(*)::int AS qtd
        FROM universo
        GROUP BY sigla, criterio
        ORDER BY sigla, criterio;
        """)
    empilhado = cur.fetchall()

    # =====================================================
    # 7 – VALOR ANALISADO POR CRITÉRIO
    # =====================================================
    cur.execute("""
        WITH universo AS (
            SELECT DISTINCT ON (chave)
                chave, criterio, valor_requisicao
            FROM requisicoes
            WHERE status_analise='ANALISADO'
              AND criterio IS NOT NULL
            ORDER BY chave, created_at DESC
        )
        SELECT criterio, SUM(valor_requisicao) AS valor
        FROM universo
        GROUP BY criterio
        ORDER BY criterio;
    
        """)
    barras_valor = cur.fetchall()

    # =====================================================
    # 8 – TABELA / GRÁFICO POR COLABORADOR
    # =====================================================
    cur.execute("""
        WITH base AS (
            SELECT DISTINCT ON (r.chave)
                r.chave,
                r.servidor_id,
                r.valor_requisicao
            FROM requisicoes r
            WHERE r.status_analise = 'ANALISADO'
              AND r.servidor_id IS NOT NULL
            ORDER BY r.chave, r.created_at DESC
        ),
        agregado AS (
            SELECT
                c.nome AS colaborador,
                COUNT(*) AS qtd_analisada,
                SUM(b.valor_requisicao) AS valor_analisado
            FROM base b
            JOIN colaboradores c ON c.id = b.servidor_id
            GROUP BY c.nome
        ),
        totais AS (
            SELECT
                SUM(qtd_analisada) AS total_qtd,
                SUM(valor_analisado) AS total_valor
            FROM agregado
        )
        
        -- 🔹 linhas por colaborador
        SELECT
            a.colaborador,
            a.qtd_analisada,
            ROUND(a.qtd_analisada::numeric / t.total_qtd * 100, 2) AS perc_qtd,
            a.valor_analisado,
            ROUND(a.valor_analisado / t.total_valor * 100, 2) AS perc_valor,
            1 AS ordem
        FROM agregado a
        CROSS JOIN totais t
        
        UNION ALL
        
        -- 🔹 linha TOTAL GERAL
        SELECT
            'TOTAL GERAL' AS colaborador,
            t.total_qtd,
            100.00 AS perc_qtd,
            t.total_valor,
            100.00 AS perc_valor,
            2 AS ordem
        FROM totais t
        
        ORDER BY ordem, qtd_analisada DESC;

    """)
    tabela_colaboradores = cur.fetchall()

    # =====================================================
    # 9 – CARDS
    # =====================================================
    cur.execute("""
    WITH notas AS (
        SELECT
            r.num_nota,
            SUM(r.valor_requisicao) AS valor_nota
        FROM requisicoes r
        WHERE r.num_nota IS NOT NULL
          AND r.num_nota <> ''
        GROUP BY r.num_nota
    ),
    auditoria AS (
        SELECT
            n.num_nota,
            n.valor_nota,
            na.valor_posterior
        FROM notas n
        LEFT JOIN notas_auditoria na
            ON na.num_nota = n.num_nota
    )
    SELECT
        COUNT(*) AS qtd_notas,
        SUM(valor_nota) AS valor_notas,
    
        -- 🔹 benefício só quando tem valor_posterior E valor_nota > valor_posterior
        SUM(
            CASE
                WHEN valor_posterior IS NOT NULL
                 AND valor_nota > valor_posterior
                THEN valor_nota - valor_posterior
                ELSE 0
            END
        ) AS beneficio,
    
        -- 🔹 base continua sendo TOTAL das notas (correto)
        SUM(valor_nota) AS base_total
    
    FROM auditoria
    """)
    cards_notas = cur.fetchone()

    perc_beneficio = (
    (cards_notas["beneficio"] / cards["valor_analisado"]) * 100
    if cards["valor_analisado"] else 0
)

    # 10 – Gráfico Notas por Sigla
    cur.execute("""
    SELECT
        sigla,
        COUNT(DISTINCT num_nota) AS qtd_notas,
        COUNT(*) FILTER (
            WHERE num_nota IS NOT NULL AND num_nota <> ''
        ) AS qtd_req_nota
    FROM requisicoes
    WHERE num_nota IS NOT NULL
      AND num_nota <> ''
    GROUP BY sigla
    ORDER BY sigla
    """)
    graf_notas_sigla = cur.fetchall()
    
    # 11 – Cards Reqs com Nota
    cur.execute("""
    SELECT
        COUNT(*) FILTER (
            WHERE num_nota IS NOT NULL AND num_nota <> ''
        ) AS qtd_req_nota,
    
        COUNT(*) FILTER (
            WHERE status_analise='ANALISADO'
        ) AS total_analisadas,
    
        SUM(valor_requisicao) FILTER (
            WHERE num_nota IS NOT NULL AND num_nota <> ''
        ) AS valor_req_nota,
    
        SUM(valor_requisicao) FILTER (
            WHERE status_analise='ANALISADO'
        ) AS valor_total_analisado
    
    FROM requisicoes
    """)
    card_req_nota = cur.fetchone()

    perc_qtd_req_nota = (
    card_req_nota["qtd_req_nota"] / card_req_nota["total_analisadas"] * 100
    if card_req_nota["total_analisadas"] else 0
)

    perc_valor_req_nota = (
        card_req_nota["valor_req_nota"] / card_req_nota["valor_total_analisado"] * 100
        if card_req_nota["valor_total_analisado"] else 0
    )
    
    cur.close()
    conn.close()

    # =====================================================
    # HTML
    # =====================================================
    return render_template_string("""
<!DOCTYPE html>
<html>
<head>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-datalabels@2"></script>
<meta charset="utf-8">
<title>Dashboard</title>

<style>
th, td {
    text-align: left;
}

.chart-box {
    background:white;
    padding:10px;
    border-radius:12px;
    box-shadow:0 6px 14px rgba(0,0,0,.08);
    height:280px;

    /* ❌ REMOVER */
    /* display:flex;
       align-items:center;
       justify-content:center; */

    position: relative;
}

.chart-box canvas {
    width:100% !important;
    height:100% !important;
}


body { font-family: 'Segoe UI', sans-serif; background:#f4f6fa; padding:20px; }
.cards { display:grid; grid-template-columns:repeat(4,1fr); gap:20px; }
.card {
    background:white;
    border-radius:12px;
    padding:18px;
    box-shadow:0 6px 14px rgba(0,0,0,.08);
}
.cards{
    display:grid;
    grid-template-columns:repeat(4,1fr);
    gap:20px;
    margin-bottom:20px;
}

.card{
    position:relative;
    overflow:hidden;
    border-radius:18px;
    padding:20px;
    color:white;
    box-shadow:0 10px 25px rgba(0,0,0,.12);
    transition:.25s;
}

.card:hover{
    transform:translateY(-3px);
}

.card h4{
    margin:0;
    font-size:14px;
    opacity:.9;
    font-weight:600;
}

.card .valor{
    margin-top:10px;
    font-size:28px;
    font-weight:700;
}

.card .sub{
    margin-top:8px;
    font-size:13px;
    opacity:.95;
}

.card .icone{
    position:absolute;
    top:15px;
    right:18px;
    font-size:34px;
    opacity:.25;
}

.card-azul{
    background:linear-gradient(135deg,#2563eb,#1d4ed8);
}

.card-verde{
    background:linear-gradient(135deg,#16a34a,#15803d);
}

.card-roxo{
    background:linear-gradient(135deg,#7c3aed,#6d28d9);
}

.card-laranja{
    background:linear-gradient(135deg,#ea580c,#c2410c);
}

.card-vermelho{
    background:linear-gradient(135deg,#dc2626,#b91c1c);
}

.card-ciano{
    background:linear-gradient(135deg,#0891b2,#0e7490);
}

table {
    width:100%;
    background:white;
    margin-top:25px;
    border-collapse:collapse;
    box-shadow:0 6px 14px rgba(0,0,0,.08);
}
th,td { padding:10px; border-bottom:1px solid #eee; }
th { background:#1a3c8b; color:white; }
tfoot td { font-weight:bold; background:#eef2ff; }

canvas { background:white; border-radius:12px;
         box-shadow:0 6px 14px rgba(0,0,0,.08); }
.grid { display:grid; grid-template-columns:1fr 1fr; gap:25px; margin-top:25px; }
progress{
    width:100%;
    height:16px;
    border:none;
    border-radius:10px;
    overflow:hidden;
}

progress::-webkit-progress-bar{
    background:#dbeafe;
    border-radius:10px;
}

progress.vermelho::-webkit-progress-value{
    background:#dc2626;
}

progress.verde::-webkit-progress-value{
    background:#16a34a;
}
</style>
</head>

<body>

<h2>📊 Dashboard de Requisições</h2>

<div class="cards">

    <div class="card card-verde">
        <div class="icone">🌎</div>
        <h4>Universo</h4>
        <div class="valor">{{ cards.qtd_universo }}</div>
        <div class="sub">
            R$ {{ fmt_br(cards.valor_universo) }}
        </div>
    </div>

    <div class="card card-azul">
        <div class="icone">✅</div>
        <h4>Analisadas</h4>
        <div class="valor">{{ cards.qtd_analisadas }}</div>
        <div class="sub">
            {{ total.perc_qtd }}% do universo
        </div>
    </div>

    <div class="card card-verde">
        <div class="icone">💰</div>
        <h4>Valor Universo</h4>
        <div class="valor">
            R$ {{ fmt_br(cards.valor_universo) }}
        </div>
    </div>

    <div class="card card-azul">
        <div class="icone">📊</div>
        <h4>Valor Analisado</h4>
        <div class="valor">
            R$ {{ fmt_br(cards.valor_analisado) }}
        </div>
        <div class="sub">
            {{ total.perc_valor }}% do valor total
        </div>
    </div>

</div>
<div class="cards">

    <div class="card card-laranja">
        <div class="icone">📝</div>

        <h4>Notas Emitidas</h4>

        <div class="valor">
            {{ cards_notas.qtd_notas }}
        </div>

        <div class="sub">
            R$ {{ fmt_br(cards_notas.valor_notas) }}
        </div>
    </div>


    <div class="card card-laranja">
        <div class="icone">📂</div>

        <h4>Requisições com Nota</h4>

        <div class="valor">
            {{ card_req_nota.qtd_req_nota }}
        </div>

        <div class="sub">
            {{ perc_qtd_req_nota|round(2) }}% das analisadas
        </div>

        <div class="sub">
            R$ {{ fmt_br(card_req_nota.valor_req_nota) }}
            ({{ perc_valor_req_nota|round(2) }}%)
        </div>
    </div>


    <div class="card card-ciano">
        <div class="icone">💵</div>

        <h4>Benefício Financeiro</h4>

        <div class="valor">
            R$ {{ fmt_br(cards_notas.beneficio) }}
        </div>

        <div class="sub">
            {{ perc_beneficio|round(2) }}% do valor analisado
        </div>
    </div>


    <div class="card card-ciano">
        <div class="icone">🎯</div>

        <h4>Meta Financeira</h4>

    <div class="valor"
         style="color:{% if perc_beneficio >= 5 %}#dcfce7{% else %}#fecaca{% endif %};">
        {{ perc_beneficio|round(2) }}%
    </div>

        <div class="sub">
            Meta: 5%
        </div>

        <div style="margin-top:10px;">
    <progress
        class="{{ 'verde' if perc_beneficio >= 5 else 'vermelho' }}"
        value="{{ perc_beneficio }}"
        max="5">
    </progress>
            </progress>
        </div>
    </div>

</div>

<h3>📋 Comparativo por Sigla</h3>
<table>
<tr>
<th>Sigla</th><th>Qtd</th><th>Analis.</th><th>%</th>
<th>Valor</th><th>Vlr Analis.</th><th>%</th><th>Qtd Not.</th><th>Reqs Not.</th><th>Valor Reqs. Not.</th>
</tr>
{% for r in tabela %}
<tr>
<td>{{ r.sigla }}</td>
<td>{{ r.qtd_total }}</td>
<td>{{ r.qtd_analisadas }}</td>
<td>{{ r.perc_qtd }}%</td>
<td>R$ {{ fmt_br(r.valor_total) }}</td>
<td>R$ {{ fmt_br(r.valor_analisado) }}</td>
<td>{{ r.perc_valor }}%</td>
<td>{{ r.qtd_notas }}</td>
<td>{{ r.qtd_req_com_nota }}</td>
<td>R$ {{ fmt_br(r.valor_req_com_nota) }}</td>
</tr>
{% endfor %}
<tfoot>
<tr>
<td>{{ total.sigla }}</td>
<td>{{ total.qtd_total }}</td>
<td>{{ total.qtd_analisadas }}</td>
<td>{{ total.perc_qtd }}%</td>
<td>R$ {{ fmt_br(total.valor_total) }}</td>
<td>R$ {{ fmt_br(total.valor_analisado) }}</td>
<td>{{ total.perc_valor }}%</td>
<td>{{ total.qtd_notas }}</td>
<td>{{ total.qtd_req_com_nota }}</td>
<td>R$ {{ fmt_br(total.valor_req_com_nota) }}</td>
</tr>
</tfoot>
</table>

<h3>👥 Análise por Colaborador</h3>

<table>
<thead>
<tr>
    <th>Colaborador</th>
    <th>Qtd Analisada</th>
    <th>% Qtd</th>
    <th>Valor Analisado</th>
    <th>% Valor</th>
</tr>
</thead>

<tbody>
{% for r in tabela_colaboradores if r.colaborador != 'TOTAL GERAL' %}
<tr>
    <td>{{ r.colaborador }}</td>
    <td>{{ r.qtd_analisada }}</td>
    <td>{{ r.perc_qtd }}%</td>
    <td>R$ {{ fmt_br(r.valor_analisado) }}</td>
    <td>{{ r.perc_valor }}%</td>
</tr>
{% endfor %}
</tbody>

<tfoot>
{% for r in tabela_colaboradores if r.colaborador == 'TOTAL GERAL' %}
<tr>
    <td>{{ r.colaborador }}</td>
    <td>{{ r.qtd_analisada }}</td>
    <td>{{ r.perc_qtd }}%</td>
    <td>R$ {{ fmt_br(r.valor_analisado) }}</td>
    <td>{{ r.perc_valor }}%</td>
</tr>
{% endfor %}
</tfoot>
</table>

<div class="grid">
    <div class="chart-box"><canvas id="pizza"></canvas></div>
    <div class="chart-box"><canvas id="tipo"></canvas></div>
    <div class="chart-box"><canvas id="empilhado"></canvas></div>
    <div class="chart-box"><canvas id="valor"></canvas></div>
</div>
<div class="chart-box" style="height:400px;">
    <canvas id="notas_sigla"></canvas>
</div>

<script>
Chart.register(ChartDataLabels);

/* ============================
   DADOS (ANTES DOS GRÁFICOS)
============================ */
const pizzaLabels = {{ pizza_criterio | map(attribute='criterio') | list | tojson }};
const pizzaData   = {{ pizza_criterio | map(attribute='qtd') | list | tojson }};

const tipoLabels  = {{ graf_tipo | map(attribute='tipo') | list | tojson }};
const tipoData    = {{ graf_tipo | map(attribute='qtd') | list | tojson }};

const dadosEmpilhado = {{ empilhado | tojson }};
const siglas = [...new Set(dadosEmpilhado.map(d => d.sigla))];
const criterios = [...new Set(dadosEmpilhado.map(d => d.criterio))];

const valorLabels = {{ barras_valor | map(attribute='criterio') | list | tojson }};
const valorData   = {{ barras_valor | map(attribute='valor') | list | tojson }};

const notasSiglaLabels = {{ graf_notas_sigla | map(attribute='sigla') | list | tojson }};
const notasData        = {{ graf_notas_sigla | map(attribute='qtd_notas') | list | tojson }};
const reqsData         = {{ graf_notas_sigla | map(attribute='qtd_req_nota') | list | tojson }};
</script>


<script>
/* ============================
   1 - PIZZA CRITÉRIO
============================ */

if (pizzaData.length) {
    new Chart(document.getElementById("pizza"), {
        type: 'pie',
        data: {
            labels: pizzaLabels,
            datasets: [{
                data: pizzaData,
                backgroundColor: ['#1a3c8b','#4caf50','#ff9800','#e53935']
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                datalabels: {
                    color: '#fff',
                    font: { weight: 'bold' },
                    formatter: (v, ctx) => {
                        const total = ctx.chart.data.datasets[0].data
                            .reduce((a,b)=>a+b,0);
                        return total
                            ? ((v/total)*100).toFixed(0)+'%'
                            : '';
                    }
                }
            }
        }
    });
}

/* ============================
   5 - QTD POR TIPO
============================ */

if (tipoData.length) {
    new Chart(document.getElementById("tipo"), {
        type: 'pie',
        data: {
            labels: tipoLabels,
            datasets: [{
                data: tipoData,
                backgroundColor: ['#2196f3','#9c27b0','#ff5722']
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                datalabels: {
                    color: '#fff',
                    font: { weight: 'bold' }
                }
            }
        }
    });
}


/* ============================
   6 - EMPILHADO CRITÉRIO x SIGLA
============================ */

if (siglas.length && criterios.length) {
    new Chart(document.getElementById("empilhado"), {
        type: 'bar',
        data: {
            labels: siglas,
            datasets: criterios.map((c, i) => ({
                label: c,
                data: siglas.map(s => {
                    const r = dadosEmpilhado.find(
                        d => d.sigla === s && d.criterio === c
                    );
                    return r ? Number(r.qtd) : 0;
                }),
                backgroundColor: ['#1a3c8b','#4caf50','#ff9800','#e53935'][i % 4],
                stack: 'stack1'
            }))
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            scales: {
                x: { stacked: true },
                y: { stacked: true, beginAtZero: true }
            }
        }
    });
}

/* ============================
   7 - VALOR POR CRITÉRIO (HORIZONTAL)
============================ */
if (valorData.length) {
    new Chart(document.getElementById("valor"), {
        type: 'bar',
        data: {
            labels: valorLabels,
            datasets: [{
                label: 'Valor Analisado (R$)',
                data: valorData.map(Number),
                backgroundColor: '#1a3c8b'
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            indexAxis: 'y',
            scales: {
                x: { beginAtZero: true }
            },
            plugins: {
                datalabels: {
                    anchor: 'end',
                    align: 'right',
                    formatter: v =>
                        'R$ ' + v.toLocaleString('pt-BR',
                            { minimumFractionDigits:2 })
                }
            }
        }
    });
}

if (notasData.length) {
    new Chart(document.getElementById("notas_sigla"), {
        type: 'bar',
        data: {
            labels: notasSiglaLabels,
            datasets: [
                {
                    label: 'Qtd Notas',
                    data: notasData
                },
                {
                    label: 'Req com Nota',
                    data: reqsData
                }
            ]
        },
        options: {
            indexAxis: 'y',  // 👈 horizontal
            responsive: true,
            maintainAspectRatio: false,
            scales: {
                x: {
                    beginAtZero: true
                }
            },
            plugins: {
                datalabels: {
                    anchor: 'end',
                    align: 'right'
                }
            }
        }
    });
}
</script>

</body>
</html>
""",
cards=cards,
tabela=tabela,
total=total,
pizza_criterio=pizza_criterio,
graf_tipo=graf_tipo,
empilhado=empilhado,
barras_valor=barras_valor,
tabela_colaboradores=tabela_colaboradores,  # 👈 FALTAVA ISSO
cards_notas=cards_notas,
perc_beneficio=perc_beneficio,
graf_notas_sigla=graf_notas_sigla,
card_req_nota=card_req_nota,
perc_qtd_req_nota=perc_qtd_req_nota,
perc_valor_req_nota=perc_valor_req_nota,
fmt_br=fmt_br
)

# ================================================================
# RESPOSTAS DE NOTAS DE AUDITORIA - CONFIGURAÇÃO E FUNÇÕES AUXILIARES
# Cole esta parte UMA VEZ, antes da rota /notas-auditoria.
# Usa requests, json e time já existentes no app.py.
# ================================================================

DRIVE_RESPOSTAS_NA_FOLDER_ID = "1m2Ov6s5K-X-TGTanX1u1ox5M7QyiHErR"
DRIVE_NOTAS_NA_FOLDER_ID = "1nkAdN9avNTXBuwjq-cYQ-CClg0hw1T3H"

# Para teste, os dados podem ficar diretamente no app.py.
# NÃO são a API key: são credenciais OAuth do usuário que tem acesso à pasta.
GOOGLE_DRIVE_OAUTH_CLIENT_ID = "384831111222-rfr11cfeq10ouu63lip626gbtc5ee5tp.apps.googleusercontent.com"
GOOGLE_DRIVE_OAUTH_CLIENT_SECRET = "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"
GOOGLE_DRIVE_OAUTH_REFRESH_TOKEN = "1//04p-bXGyjYKW8CgYIARAAGAQSSQF-L9IrJXemD1SwoCYqBQF8hJFLM0nP73GqhrQg6v9ciT24_nYN-jqSCc1kOTv0-6LIwhBaD84qujCjHPJ39ztg6XEWNISC7wQ"

DRIVE_RESPOSTAS_MAX_BYTES = 25 * 1024 * 1024  # 25 MB


def _erro_google_drive(resposta, etapa):
    """Extrai somente código/mensagem de erro, nunca tokens ou segredos."""
    try:
        dados = resposta.json()
    except Exception:
        dados = {}

    erro = dados.get("error", {}) if isinstance(dados, dict) else {}

    # OAuth token endpoint costuma retornar error + error_description.
    if isinstance(erro, str):
        codigo = erro
        descricao = dados.get("error_description", "") if isinstance(dados, dict) else ""
        return f"{etapa}: HTTP {resposta.status_code}; {codigo}: {descricao}".strip()

    if isinstance(erro, dict):
        codigo = erro.get("status") or erro.get("code") or ""
        mensagem = erro.get("message") or dados.get("error_description") or ""
        motivos = []
        for item in erro.get("errors", []) or []:
            if isinstance(item, dict) and item.get("reason"):
                motivos.append(str(item["reason"]))
        extra = f"; motivos: {', '.join(motivos)}" if motivos else ""
        return f"{etapa}: HTTP {resposta.status_code}; {codigo}; {mensagem}{extra}".strip()

    descricao = dados.get("error_description", "") if isinstance(dados, dict) else ""
    return f"{etapa}: HTTP {resposta.status_code}; {descricao or 'resposta sem detalhe'}"


def obter_token_oauth_drive_respostas():
    """Gera um access token novo usando o refresh token OAuth."""

    credenciais = {
        "Client ID": GOOGLE_DRIVE_OAUTH_CLIENT_ID,
        "Client Secret": GOOGLE_DRIVE_OAUTH_CLIENT_SECRET,
        "Refresh Token": GOOGLE_DRIVE_OAUTH_REFRESH_TOKEN
    }
    faltando = [
        nome for nome, valor in credenciais.items()
        if not valor or str(valor).startswith("COLE_AQUI_")
    ]
    if faltando:
        raise ValueError(
            "Preencha no app.py: " + ", ".join(faltando) +
            ". Os textos COLE_AQUI_ são apenas marcadores."
        )

    resposta = requests.post(
        "https://oauth2.googleapis.com/token",
        data={
            "client_id": GOOGLE_DRIVE_OAUTH_CLIENT_ID,
            "client_secret": GOOGLE_DRIVE_OAUTH_CLIENT_SECRET,
            "refresh_token": GOOGLE_DRIVE_OAUTH_REFRESH_TOKEN,
            "grant_type": "refresh_token"
        },
        timeout=(10, 30)
    )

    if resposta.status_code != 200:
        raise RuntimeError(_erro_google_drive(resposta, "Renovação OAuth"))

    dados = resposta.json()
    token = dados.get("access_token")
    if not token:
        raise RuntimeError("OAuth respondeu sem access_token.")
    return token


def verificar_pasta_drive(token, folder_id):
    """Confirma se uma pasta existe e se a conta OAuth pode adicionar arquivos."""
    resposta = requests.get(
        "https://www.googleapis.com/drive/v3/files/" + folder_id,
        params={
            "supportsAllDrives": "true",
            "fields": "id,name,mimeType,capabilities(canAddChildren)"
        },
        headers={"Authorization": f"Bearer {token}"},
        timeout=(10, 30)
    )
    if resposta.status_code != 200:
        raise RuntimeError(_erro_google_drive(resposta, "Verificação da pasta de destino"))

    pasta = resposta.json()
    if pasta.get("mimeType") != "application/vnd.google-apps.folder":
        raise RuntimeError(
            "O ID configurado existe, mas não identifica uma pasta do Google Drive."
        )

    pode_adicionar = (pasta.get("capabilities") or {}).get("canAddChildren")
    if pode_adicionar is not True:
        raise PermissionError(
            "A conta autorizada pelo OAuth não tem permissão para adicionar arquivos "
            "nessa pasta. Compartilhe a pasta com essa conta como Editor."
        )
    return pasta


def verificar_pasta_respostas_drive(token):
    """Mantida para compatibilidade com o diagnóstico já existente."""
    return verificar_pasta_drive(token, DRIVE_RESPOSTAS_NA_FOLDER_ID)


def enviar_pdf_resposta_drive(token, conteudo_pdf, nome_original, num_nota):
    """Envia PDF com o nome original e associa a N.A. por metadado interno."""

    if not DRIVE_RESPOSTAS_NA_FOLDER_ID:
        raise ValueError("Pasta de respostas do Drive não configurada.")

    metadata = {
        "name": nome_original,
        "mimeType": "application/pdf",
        "parents": [DRIVE_RESPOSTAS_NA_FOLDER_ID],
        # Metadado privado da aplicação. Não depende do nome do arquivo.
        "appProperties": {
            "cgmpmu_tipo": "resposta_nota_auditoria",
            "cgmpmu_num_nota": str(num_nota)
        }
    }

    # Drive v3 recebe upload multipart/related.
    boundary = "cgmpmu_resposta_" + str(int(time.time() * 1000000))
    boundary_bytes = boundary.encode("ascii")

    corpo = (
        b"--" + boundary_bytes + b"\r\n"
        b"Content-Type: application/json; charset=UTF-8\r\n\r\n"
        + json.dumps(metadata, ensure_ascii=False).encode("utf-8")
        + b"\r\n--" + boundary_bytes + b"\r\n"
        b"Content-Type: application/pdf\r\n"
        b"Content-Transfer-Encoding: binary\r\n\r\n"
        + conteudo_pdf
        + b"\r\n--" + boundary_bytes + b"--\r\n"
    )

    resposta = requests.post(
        "https://www.googleapis.com/upload/drive/v3/files",
        params={
            "uploadType": "multipart",
            "supportsAllDrives": "true",
            "fields": "id,name,mimeType,webViewLink,createdTime"
        },
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": f"multipart/related; boundary={boundary}"
        },
        data=corpo,
        timeout=(20, 180)
    )

    if resposta.status_code not in (200, 201):
        # Evita devolver conteúdo potencialmente sensível do Google ao navegador.
        raise RuntimeError(
            "Falha no upload para o Google Drive "
            f"(HTTP {resposta.status_code}). Confira a permissão de edição na pasta."
        )

    arquivo_drive = resposta.json()

    if not arquivo_drive.get("id"):
        raise RuntimeError("O Google Drive não retornou o ID do arquivo enviado.")

    arquivo_drive["webViewLink"] = arquivo_drive.get("webViewLink") or (
        "https://drive.google.com/file/d/"
        f"{arquivo_drive['id']}/view"
    )

    return arquivo_drive


def enviar_pdf_nota_drive(token, conteudo_pdf, nome_original, num_nota):
    """Envia o PDF da nota para a pasta própria e vincula pela N.A."""
    metadata = {
        "name": nome_original,
        "mimeType": "application/pdf",
        "parents": [DRIVE_NOTAS_NA_FOLDER_ID],
        "appProperties": {
            "cgmpmu_tipo": "nota_auditoria",
            "cgmpmu_num_nota": str(num_nota)
        }
    }

    boundary = "cgmpmu_nota_" + str(int(time.time() * 1000000))
    boundary_bytes = boundary.encode("ascii")
    corpo = (
        b"--" + boundary_bytes + b"\r\n"
        b"Content-Type: application/json; charset=UTF-8\r\n\r\n"
        + json.dumps(metadata, ensure_ascii=False).encode("utf-8")
        + b"\r\n--" + boundary_bytes + b"\r\n"
        b"Content-Type: application/pdf\r\n"
        b"Content-Transfer-Encoding: binary\r\n\r\n"
        + conteudo_pdf
        + b"\r\n--" + boundary_bytes + b"--\r\n"
    )

    resposta = requests.post(
        "https://www.googleapis.com/upload/drive/v3/files",
        params={
            "uploadType": "multipart",
            "supportsAllDrives": "true",
            "fields": "id,name,mimeType,webViewLink,createdTime"
        },
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": f"multipart/related; boundary={boundary}"
        },
        data=corpo,
        timeout=(20, 180)
    )

    if resposta.status_code not in (200, 201):
        raise RuntimeError(
            "Falha no upload do PDF da nota para o Google Drive "
            f"(HTTP {resposta.status_code}). Confira a permissão da pasta."
        )

    arquivo_drive = resposta.json()
    if not arquivo_drive.get("id"):
        raise RuntimeError("O Google Drive não retornou o ID do PDF da nota.")

    arquivo_drive["webViewLink"] = arquivo_drive.get("webViewLink") or (
        "https://drive.google.com/file/d/" + arquivo_drive["id"] + "/view"
    )
    return arquivo_drive


# ================================================================
# SQL PARA EXECUTAR UMA ÚNICA VEZ NO POSTGRESQL
# ================================================================
# CREATE TABLE IF NOT EXISTS notas_auditoria_respostas (
#     id BIGSERIAL PRIMARY KEY,
#     num_nota TEXT NOT NULL,
#     drive_file_id TEXT NOT NULL UNIQUE,
#     nome_arquivo TEXT NOT NULL,
#     web_view_link TEXT,
#     mime_type TEXT NOT NULL DEFAULT 'application/pdf',
#     servidor_id BIGINT,
#     criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
# );
# CREATE INDEX IF NOT EXISTS idx_notas_auditoria_respostas_num_nota
#     ON notas_auditoria_respostas (num_nota);
#
# CREATE TABLE IF NOT EXISTS notas_auditoria_notas (
#     id BIGSERIAL PRIMARY KEY,
#     num_nota TEXT NOT NULL,
#     drive_file_id TEXT NOT NULL UNIQUE,
#     nome_arquivo TEXT NOT NULL,
#     web_view_link TEXT,
#     mime_type TEXT NOT NULL DEFAULT 'application/pdf',
#     servidor_id BIGINT,
#     criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
# );
# CREATE INDEX IF NOT EXISTS idx_notas_auditoria_notas_num_nota
#     ON notas_auditoria_notas (num_nota);
# ================================================================


@app.route("/diagnosticar-drive-respostas")
def diagnosticar_drive_respostas():
    """Teste administrativo de OAuth e permissão de escrita, sem enviar PDF."""
    if "user" not in session:
        return redirect("/")
    if session.get("perfil") != "admin":
        return "Acesso negado", 403

    try:
        token = obter_token_oauth_drive_respostas()
        pasta = verificar_pasta_respostas_drive(token)

        # Confere também se a tabela que registra os vínculos existe.
        con_diag = get_db()
        cur_diag = con_diag.cursor()
        cur_diag.execute("SELECT 1 FROM notas_auditoria_respostas LIMIT 1")
        cur_diag.fetchone()
        con_diag.close()

        return (
            "Conexão com Google Drive OK.\n"
            f"Pasta: {pasta.get('name', '(sem nome)')}\n"
            "Permissão para adicionar arquivos: SIM\n"
            "Tabela notas_auditoria_respostas: OK\n"
            "Agora teste o upload pela tela de Notas de Auditoria."
        ), 200, {"Content-Type": "text/plain; charset=utf-8"}
    except Exception as erro:
        print(
            "DIAGNÓSTICO DRIVE RESPOSTAS:",
            type(erro).__name__,
            str(erro)
        )
        return (
            "Falha na conexão/permissão do Google Drive: " + str(erro) +
            "\nOs tokens e segredos não são exibidos nesta página.",
            400,
            {"Content-Type": "text/plain; charset=utf-8"}
        )


@app.route("/notas-auditoria", methods=["GET", "POST"])
def notas_auditoria():

    if "user" not in session:
        return redirect("/")

    perfil = session.get("perfil")
    user_id = session.get("user_id")

    con = get_db()
    cur = con.cursor()

    # ============================================================
    # PAGINAÇÃO E BUSCA
    # ============================================================
    try:
        page = max(1, int(request.args.get("page", 1)))
    except (TypeError, ValueError):
        page = 1

    try:
        per_page = int(request.args.get("per_page", 25))
        if per_page not in (10, 25, 50, 100):
            per_page = 25
    except (TypeError, ValueError):
        per_page = 25

    offset = (page - 1) * per_page
    busca = request.args.get("busca", "").strip()

    return_to_padrao = request.full_path
    if return_to_padrao.endswith("?"):
        return_to_padrao = return_to_padrao[:-1]
    if not return_to_padrao.startswith("/notas-auditoria"):
        return_to_padrao = "/notas-auditoria"

    def redirecionar_com_status(status):
        destino = request.form.get("return_to", "/notas-auditoria")
        # Impede que o campo hidden seja usado como redirecionamento externo.
        if not destino.startswith("/notas-auditoria"):
            destino = "/notas-auditoria"
        separador = "&" if "?" in destino else "?"
        return redirect(destino + separador + status)

    # ============================================================
    # POST: SUBIR RESPOSTA OU SALVAR DADOS DA NOTA
    # ============================================================
    if request.method == "POST":

        acao = request.form.get("acao", "salvar")
        num_nota = (request.form.get("num_nota") or "").strip()

        if not num_nota:
            con.close()
            return redirect("/notas-auditoria")

        # Confirma que a N.A. pertence ao conjunto visível ao usuário.
        cur.execute("""
            SELECT 1
            FROM requisicoes r
            WHERE r.num_nota::text = %s
              AND (%s = 'admin' OR r.servidor_id = %s)
            LIMIT 1
        """, (num_nota, perfil, user_id))

        pode_acessar_nota = cur.fetchone()
        if not pode_acessar_nota:
            con.close()
            return "Acesso negado", 403

        # --------------------------------------------------------
        # UPLOAD DO PDF DA NOTA OU DA RESPOSTA
        # Cada tipo usa sua própria tabela e pasta do Drive.
        # --------------------------------------------------------
        if acao in ("upload_nota", "upload_resposta"):

            eh_nota = acao == "upload_nota"
            campo_arquivo = "arquivo_nota" if eh_nota else "arquivo_resposta"
            tabela = "notas_auditoria_notas" if eh_nota else "notas_auditoria_respostas"
            descricao = "NOTA" if eh_nota else "RESPOSTA"
            pasta_id = DRIVE_NOTAS_NA_FOLDER_ID if eh_nota else DRIVE_RESPOSTAS_NA_FOLDER_ID
            func_upload = enviar_pdf_nota_drive if eh_nota else enviar_pdf_resposta_drive
            status_prefixo = "upload_nota" if eh_nota else "upload_resposta"

            arquivo = request.files.get(campo_arquivo)
            if not arquivo or not arquivo.filename:
                con.close()
                return redirecionar_com_status(f"{status_prefixo}=sem_arquivo")

            nome_original = arquivo.filename.replace("\\", "/").rsplit("/", 1)[-1].strip()
            if not nome_original or not nome_original.lower().endswith(".pdf"):
                con.close()
                return redirecionar_com_status(f"{status_prefixo}=nao_pdf")

            conteudo_pdf = arquivo.read(DRIVE_RESPOSTAS_MAX_BYTES + 1)
            if len(conteudo_pdf) > DRIVE_RESPOSTAS_MAX_BYTES:
                con.close()
                return redirecionar_com_status(f"{status_prefixo}=grande")

            if not conteudo_pdf.startswith(b"%PDF-"):
                con.close()
                return redirecionar_com_status(f"{status_prefixo}=nao_pdf")

            try:
                token = obter_token_oauth_drive_respostas()
                pasta_destino = verificar_pasta_drive(token, pasta_id)
                print(
                    f"DRIVE {descricao}: pasta confirmada:",
                    pasta_destino.get("name"),
                    "| canAddChildren=True"
                )

                arquivo_drive = func_upload(
                    token=token,
                    conteudo_pdf=conteudo_pdf,
                    nome_original=nome_original,
                    num_nota=num_nota
                )

                drive_file_id = arquivo_drive["id"]
                web_view_link = arquivo_drive.get("webViewLink") or (
                    "https://drive.google.com/file/d/" + drive_file_id + "/view"
                )

                try:
                    cur.execute(f"""
                        INSERT INTO {tabela}
                            (num_nota, drive_file_id, nome_arquivo,
                             web_view_link, mime_type, servidor_id)
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, (
                        num_nota,
                        drive_file_id,
                        nome_original,
                        web_view_link,
                        "application/pdf",
                        user_id
                    ))
                    con.commit()

                except Exception:
                    con.rollback()
                    # Se o banco falhar, remove o arquivo recém-enviado do Drive.
                    try:
                        requests.delete(
                            "https://www.googleapis.com/drive/v3/files/" + drive_file_id,
                            headers={"Authorization": f"Bearer {token}"},
                            params={"supportsAllDrives": "true"},
                            timeout=(10, 30)
                        )
                    except Exception:
                        pass
                    raise

                con.close()
                return redirecionar_com_status(f"{status_prefixo}=ok")

            except Exception as erro:
                con.rollback()
                print(
                    f"ERRO AO SUBIR {descricao} DA N.A.",
                    num_nota,
                    type(erro).__name__,
                    str(erro)
                )
                con.close()
                return redirecionar_com_status(f"{status_prefixo}=erro")

        # --------------------------------------------------------
        # SALVAR VALOR POSTERIOR / OBSERVAÇÕES / STATUS
        # --------------------------------------------------------
        valor_posterior = request.form.get("valor_posterior")

        if valor_posterior:
            valor_posterior = (
                valor_posterior.strip()
                .replace(".", "")
                .replace(",", ".")
            )
        else:
            valor_posterior = None

        observacoes = request.form.get("observacoes")
        status = request.form.get("status")

        cur.execute("""
            INSERT INTO notas_auditoria
                (num_nota, valor_posterior, observacoes, status)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (num_nota)
            DO UPDATE SET
                valor_posterior = EXCLUDED.valor_posterior,
                observacoes = EXCLUDED.observacoes,
                status = EXCLUDED.status
        """, (num_nota, valor_posterior, observacoes, status))

        con.commit()
        con.close()
        return redirecionar_com_status("salvo=ok")

    # ============================================================
    # TOTAL DE NOTAS PARA PAGINAÇÃO
    # A busca considera N.A., colaborador e chave da requisição.
    # ============================================================
    count_sql = """
        SELECT COUNT(*) AS total
        FROM (
            SELECT DISTINCT r.num_nota
            FROM requisicoes r
            LEFT JOIN colaboradores c ON c.id = r.servidor_id
            WHERE r.num_nota IS NOT NULL
              AND r.num_nota::text <> ''
    """
    count_params = []

    if perfil != "admin":
        count_sql += " AND r.servidor_id = %s"
        count_params.append(user_id)

    if busca:
        count_sql += """
              AND (
                    r.num_nota::text ILIKE %s
                 OR COALESCE(c.nome, '') ILIKE %s
                 OR COALESCE(r.chave::text, '') ILIKE %s
              )
        """
        termo = f"%{busca}%"
        count_params.extend([termo, termo, termo])

    count_sql += ") AS notas_encontradas"

    cur.execute(count_sql, count_params)
    total = cur.fetchone()["total"]

    # ============================================================
    # LISTAGEM DAS NOTAS
    # A CTE encontra as N.A. que correspondem à busca. A consulta
    # externa agrega TODAS as requisições daquela N.A. no escopo
    # de acesso do usuário, e não apenas a chave que coincidiu.
    # ============================================================
    sql = """
        WITH notas_filtradas AS (
            SELECT DISTINCT r.num_nota
            FROM requisicoes r
            LEFT JOIN colaboradores c ON c.id = r.servidor_id
            WHERE r.num_nota IS NOT NULL
              AND r.num_nota::text <> ''
    """
    params = []

    if perfil != "admin":
        sql += " AND r.servidor_id = %s"
        params.append(user_id)

    if busca:
        sql += """
              AND (
                    r.num_nota::text ILIKE %s
                 OR COALESCE(c.nome, '') ILIKE %s
                 OR COALESCE(r.chave::text, '') ILIKE %s
              )
        """
        termo = f"%{busca}%"
        params.extend([termo, termo, termo])

    sql += """
        )
        SELECT
            r.num_nota,
            COUNT(DISTINCT r.id) AS qtd_requisicoes,
            COALESCE(SUM(r.valor_requisicao), 0) AS valor_nota,
            na.valor_posterior,
            na.observacoes,
            na.status,
            STRING_AGG(DISTINCT c.nome, ', ' ORDER BY c.nome)
                FILTER (WHERE c.nome IS NOT NULL) AS responsavel,
            STRING_AGG(
                DISTINCT r.chave::text,
                E'\\n' ORDER BY r.chave::text
            ) FILTER (WHERE r.chave IS NOT NULL) AS reqs,
            CASE
                WHEN na.valor_posterior IS NOT NULL
                THEN COALESCE(SUM(r.valor_requisicao), 0) - na.valor_posterior
                ELSE NULL
            END AS diferenca
        FROM requisicoes r
        LEFT JOIN colaboradores c ON c.id = r.servidor_id
        LEFT JOIN notas_auditoria na ON na.num_nota = r.num_nota
        WHERE r.num_nota IN (SELECT num_nota FROM notas_filtradas)
    """

    # Mantém o mesmo recorte de acesso na agregação das requisições.
    if perfil != "admin":
        sql += " AND r.servidor_id = %s"
        params.append(user_id)

    sql += """
        GROUP BY
            r.num_nota,
            na.valor_posterior,
            na.observacoes,
            na.status
        ORDER BY r.num_nota
        LIMIT %s OFFSET %s
    """
    params.extend([per_page, offset])

    cur.execute(sql, params)
    notas = cur.fetchall()

    # ============================================================
    # CARREGA RESPOSTAS JÁ VINCULADAS NO POSTGRESQL
    # O vínculo usa num_nota + drive_file_id; não usa o nome do PDF.
    # ============================================================
    num_notas_pagina = [str(n["num_nota"]) for n in notas]
    respostas_por_nota = {}

    if num_notas_pagina:
        cur.execute("""
            SELECT
                num_nota,
                drive_file_id,
                nome_arquivo,
                web_view_link,
                criado_em
            FROM notas_auditoria_respostas
            WHERE num_nota = ANY(%s)
            ORDER BY criado_em DESC, id DESC
        """, (num_notas_pagina,))

        for resposta in cur.fetchall():
            chave_na = str(resposta["num_nota"])
            resposta["link"] = resposta.get("web_view_link") or (
                "https://drive.google.com/file/d/"
                f"{resposta['drive_file_id']}/view"
            )
            respostas_por_nota.setdefault(chave_na, []).append(resposta)

    # PDFs da nota de auditoria, armazenados separadamente das respostas.
    notas_pdf_por_nota = {}
    if num_notas_pagina:
        cur.execute("""
            SELECT
                num_nota,
                drive_file_id,
                nome_arquivo,
                web_view_link,
                criado_em
            FROM notas_auditoria_notas
            WHERE num_nota = ANY(%s)
            ORDER BY criado_em DESC, id DESC
        """, (num_notas_pagina,))

        for arquivo_nota in cur.fetchall():
            chave_na = str(arquivo_nota["num_nota"])
            arquivo_nota["link"] = arquivo_nota.get("web_view_link") or (
                "https://drive.google.com/file/d/"
                f"{arquivo_nota['drive_file_id']}/view"
            )
            notas_pdf_por_nota.setdefault(chave_na, []).append(arquivo_nota)

    # ============================================================
    # CARREGA TODAS AS REQUISIÇÕES DE CADA N.A. DA PÁGINA
    # para montar a coluna Reqs e localizar seus PDFs de checklist.
    # ============================================================
    requisicoes_por_nota = {}

    if num_notas_pagina:
        sql_reqs = """
            SELECT
                r.num_nota::text AS num_nota,
                r.chave::text AS chave,
                r.secretaria
            FROM requisicoes r
            WHERE r.num_nota::text = ANY(%s)
        """
        params_reqs = [num_notas_pagina]

        if perfil != "admin":
            sql_reqs += " AND r.servidor_id = %s"
            params_reqs.append(user_id)

        sql_reqs += " ORDER BY r.num_nota, r.chave"

        cur.execute(sql_reqs, params_reqs)

        for req in cur.fetchall():
            requisicoes_por_nota.setdefault(str(req["num_nota"]), []).append(req)

    con.close()

    # Aplica os PDFs de resposta e checklist em cada registro da tabela.
    for n in notas:
        chave_na = str(n["num_nota"])
        n["respostas"] = respostas_por_nota.get(chave_na, [])
        n["notas_pdf"] = notas_pdf_por_nota.get(chave_na, [])
        n["reqs_lista"] = requisicoes_por_nota.get(chave_na, [])
        n["pdf_checklist"] = []

    # Usa as funções e o cache de PDFs de checklist que já existem no app.py.
    try:
        indice_pdfs_checklist, consulta_pdfs_ok = carregar_pdfs_checklist_drive()

        for n in notas:
            pdfs_na = {}

            for req in n.get("reqs_lista", []):
                for pdf in localizar_pdf_requisicao(req, indice_pdfs_checklist):
                    # Evita repetir o mesmo arquivo se estiver ligado a mais de uma chave.
                    pdfs_na[pdf.get("id") or pdf.get("link")] = pdf

            n["pdf_checklist"] = sorted(
                pdfs_na.values(),
                key=lambda item: item.get("modificado", ""),
                reverse=True
            )
            n["pdf_checklist_consulta_ok"] = consulta_pdfs_ok

    except Exception as erro:
        print("ERRO AO ASSOCIAR PDFS DE CHECKLIST ÀS N.A.", type(erro).__name__, str(erro))
        for n in notas:
            n["pdf_checklist_consulta_ok"] = False

    # ============================================================
    # HTML
    # ============================================================
    html = """
<style>
.table-wrap{width:100%;overflow-x:auto;margin-top:10px;border-radius:16px;}
.audit-table{width:100%;min-width:1650px;table-layout:auto;border-collapse:separate;border-spacing:0;background:#fff;border-radius:16px;overflow:hidden;box-shadow:0 6px 18px rgba(0,0,0,.08);}
.audit-table th{background:linear-gradient(90deg,#2563eb,#3b82f6);color:white;padding:12px;text-align:left;font-weight:600;font-size:14px;white-space:nowrap;position:sticky;top:0;z-index:1;}
.audit-table td{padding:10px;border-bottom:1px solid #e5e7eb;vertical-align:top;background:white;}
.audit-table tr:nth-child(even) td{background:#fafafa;}
.audit-table tr:hover td{background:#eff6ff;}
.audit-input,.audit-select{width:100%;min-width:140px;padding:9px 12px;border:1px solid #d1d5db;border-radius:8px;box-sizing:border-box;transition:.2s;}
.audit-select{background:white;}
.audit-textarea{width:100%;min-width:360px;min-height:90px;resize:vertical;padding:10px 12px;border:1px solid #d1d5db;border-radius:8px;box-sizing:border-box;font-family:inherit;transition:.2s;}
.audit-input:focus,.audit-select:focus,.audit-textarea:focus{outline:none;border-color:#3b82f6;box-shadow:0 0 0 3px rgba(59,130,246,.15);}
.btn-save,.btn-upload{display:inline-block;border:0;border-radius:9px;padding:9px 13px;cursor:pointer;font-weight:600;text-decoration:none;white-space:nowrap;}
.btn-save{background:linear-gradient(135deg,#16a34a,#22c55e);color:white;box-shadow:0 2px 8px rgba(0,0,0,.12);}
.btn-upload{background:#e0f2fe;color:#075985;margin-top:6px;}
.btn-save:hover,.btn-upload:hover{filter:brightness(.96);}
.busca-auditoria{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:15px;}
.busca-auditoria input{width:380px;max-width:100%;padding:10px 14px;border:1px solid #d1d5db;border-radius:10px;}
.busca-auditoria select{padding:10px;border:1px solid #d1d5db;border-radius:10px;}
.btn-exportar{display:inline-block;margin-bottom:15px;padding:10px 16px;border-radius:10px;text-decoration:none;font-weight:600;color:white;background:linear-gradient(135deg,#059669,#10b981);box-shadow:0 4px 12px rgba(0,0,0,.10);}
.reqs-cell{white-space:pre-line;min-width:170px;max-width:260px;line-height:1.6;font-size:13px;}
.pdf-lista{min-width:150px;max-width:250px;}
.pdf-lista summary{cursor:pointer;color:#b91c1c;font-weight:700;white-space:nowrap;}
.pdf-lista a{display:block;margin:7px 0;color:#1d4ed8;text-decoration:none;overflow-wrap:anywhere;font-size:13px;}
.pdf-lista a:hover{text-decoration:underline;}
.upload-cell{min-width:205px;max-width:245px;}
.upload-cell input[type=file]{display:block;width:205px;max-width:205px;font-size:12px;margin-bottom:5px;}
.upload-bloco{margin-bottom:10px;padding-bottom:9px;border-bottom:1px solid #e5e7eb;}
.upload-bloco:last-child{margin-bottom:0;padding-bottom:0;border-bottom:0;}
.alerta-upload{padding:11px 14px;border-radius:9px;margin:10px 0 15px;font-weight:600;}
.alerta-ok{background:#dcfce7;color:#166534;}
.alerta-erro{background:#fee2e2;color:#991b1b;}
.alerta-info{background:#dbeafe;color:#1e40af;}
</style>

<h2>Notas de Auditoria</h2>

<a href="/exportar-notas-auditoria" class="btn-exportar">Exportar Notas Auditoria</a>

{% for campo, rotulo in [('upload_nota', 'nota'), ('upload_resposta', 'resposta')] %}
    {% if request.args.get(campo) == 'ok' %}
    <div class="alerta-upload alerta-ok">PDF da {{rotulo}} enviado e vinculado à N.A. com sucesso.</div>
    {% elif request.args.get(campo) == 'sem_arquivo' %}
    <div class="alerta-upload alerta-erro">Selecione o PDF da {{rotulo}} antes de enviar.</div>
    {% elif request.args.get(campo) == 'nao_pdf' %}
    <div class="alerta-upload alerta-erro">O arquivo selecionado para a {{rotulo}} não é um PDF válido.</div>
    {% elif request.args.get(campo) == 'grande' %}
    <div class="alerta-upload alerta-erro">O PDF da {{rotulo}} ultrapassa o limite de 25 MB.</div>
    {% elif request.args.get(campo) == 'erro' %}
    <div class="alerta-upload alerta-erro">Não foi possível enviar o PDF da {{rotulo}}. Confira o OAuth e a permissão da pasta do Drive.</div>
    {% endif %}
{% endfor %}
{% if request.args.get('salvo') == 'ok' %}
<div class="alerta-upload alerta-ok">Dados da nota salvos com sucesso.</div>
{% endif %}

<form method="get" class="busca-auditoria">
    <input type="text" name="busca"
           placeholder="Buscar por N.A., requisição ou colaborador"
           value="{{request.args.get('busca','')}}">
    Exibir:
    <select name="per_page" onchange="this.form.submit()">
        {% for opt in [10,25,50,100] %}
        <option value="{{opt}}" {% if opt==per_page %}selected{% endif %}>{{opt}}</option>
        {% endfor %}
    </select>
    <button class="btn">Pesquisar</button>
</form>

<div class="table-wrap">
<table class="audit-table">
<thead>
<tr>
    <th>N.A.</th>
    <th>Reqs</th>
    <th>Responsável</th>
    <th>Qtd Requisições</th>
    <th>Valor Nota</th>
    <th>Valor Posterior</th>
    <th>Diferença</th>
    <th>Status</th>
    <th style="min-width:360px;">Observações</th>
    <th>Nota</th>
    <th>Resposta</th>
    <th>PDF Checklist</th>
    <th>Salvar</th>
</tr>
</thead>
<tbody>
{% for n in notas %}
<tr>
    <td>
        <strong>{{n.num_nota}}</strong>
        <form id="form-save-{{loop.index}}" method="post"></form>
        <form id="form-upload-nota-{{loop.index}}" method="post" enctype="multipart/form-data"></form>
        <form id="form-upload-resposta-{{loop.index}}" method="post" enctype="multipart/form-data"></form>
        <input form="form-save-{{loop.index}}" type="hidden" name="acao" value="salvar">
        <input form="form-save-{{loop.index}}" type="hidden" name="num_nota" value="{{n.num_nota}}">
        <input form="form-save-{{loop.index}}" type="hidden" name="return_to" value="{{return_to}}">
        <input form="form-upload-nota-{{loop.index}}" type="hidden" name="acao" value="upload_nota">
        <input form="form-upload-nota-{{loop.index}}" type="hidden" name="num_nota" value="{{n.num_nota}}">
        <input form="form-upload-nota-{{loop.index}}" type="hidden" name="return_to" value="{{return_to}}">
        <input form="form-upload-resposta-{{loop.index}}" type="hidden" name="acao" value="upload_resposta">
        <input form="form-upload-resposta-{{loop.index}}" type="hidden" name="num_nota" value="{{n.num_nota}}">
        <input form="form-upload-resposta-{{loop.index}}" type="hidden" name="return_to" value="{{return_to}}">
    </td>

    <td class="reqs-cell">{{n.reqs or ''}}</td>
    <td>{{n.responsavel or ''}}</td>
    <td>{{n.qtd_requisicoes}}</td>
    <td>{{fmt_br(n.valor_nota)}}</td>

    <td>
        <input form="form-save-{{loop.index}}" class="audit-input" name="valor_posterior"
               value="{{fmt_br(n.valor_posterior) if n.valor_posterior else ''}}">
    </td>

    <td>{% if n.diferenca is not none %}{{fmt_br(n.diferenca)}}{% endif %}</td>

    <td>
        <select form="form-save-{{loop.index}}" name="status" class="audit-select">
            <option value=""></option>
            <option value="MONITORADA" {% if n.status=="MONITORADA" %}selected{% endif %}>Monitorada</option>
        </select>
    </td>

    <td>
        <textarea form="form-save-{{loop.index}}" name="observacoes" class="audit-textarea">{{n.observacoes or ''}}</textarea>
    </td>

    <td class="upload-cell">
        <div class="upload-bloco">
            <input form="form-upload-nota-{{loop.index}}" type="file" name="arquivo_nota"
                   accept="application/pdf,.pdf" required>
            <button form="form-upload-nota-{{loop.index}}" type="submit" class="btn-upload">⬆ Subir Nota</button>
        </div>
        {% if n.notas_pdf %}
        <details class="pdf-lista">
            <summary>📄 {{n.notas_pdf|length}} PDF(s) da nota</summary>
            {% for arq in n.notas_pdf %}
            <a href="{{arq.link}}" target="_blank" rel="noopener">📕 {{arq.nome_arquivo}}</a>
            {% endfor %}
        </details>
        {% else %}
        <span style="color:#9ca3af;">Nenhum PDF cadastrado</span>
        {% endif %}
    </td>

    <td class="upload-cell">
        <div class="upload-bloco">
            <input form="form-upload-resposta-{{loop.index}}" type="file" name="arquivo_resposta"
                   accept="application/pdf,.pdf" required>
            <button form="form-upload-resposta-{{loop.index}}" type="submit" class="btn-upload">⬆ Subir Resposta</button>
        </div>
        {% if n.respostas %}
        <details class="pdf-lista">
            <summary>📄 {{n.respostas|length}} PDF(s) de resposta</summary>
            {% for arq in n.respostas %}
            <a href="{{arq.link}}" target="_blank" rel="noopener">📕 {{arq.nome_arquivo}}</a>
            {% endfor %}
        </details>
        {% else %}
        <span style="color:#9ca3af;">Nenhum PDF cadastrado</span>
        {% endif %}
    </td>

    <td>
        {% if n.pdf_checklist %}
        <details class="pdf-lista">
            <summary>📑 {{n.pdf_checklist|length}} PDF(s)</summary>
            {% for pdf in n.pdf_checklist %}
            <a href="{{pdf.link}}" target="_blank" rel="noopener">📕 {{pdf.nome}}</a>
            {% endfor %}
        </details>
        {% else %}
        <span style="color:#9ca3af;" title="Nenhum PDF de checklist localizado para as requisições desta N.A.">—</span>
        {% endif %}
    </td>

    <td style="text-align:center;">
        <button form="form-save-{{loop.index}}" type="submit" class="btn-save">💾 Salvar</button>
    </td>
</tr>
{% endfor %}
</tbody>
</table>
</div>

<div style="margin-top:14px;display:flex;gap:14px;align-items:center;">
    {% if page > 1 %}
        <a href="?page={{page-1}}&per_page={{per_page}}&busca={{busca|urlencode}}">Anterior</a>
    {% endif %}
    Página {{page}} de {{total_paginas}}
    {% if page * per_page < total %}
        <a href="?page={{page+1}}&per_page={{per_page}}&busca={{busca|urlencode}}">Próxima</a>
    {% endif %}
</div>
"""

    total_paginas = max(1, (total + per_page - 1) // per_page)

    return render_template_string(
        BASE.replace("{% block content %}{% endblock %}", html),
        notas=notas,
        fmt_br=fmt_br,
        user=session["user"],
        perfil=perfil,
        request=request,
        page=page,
        per_page=per_page,
        total=total,
        total_paginas=total_paginas,
        busca=busca,
        return_to=return_to_padrao
    )

@app.route("/exportar-notas-auditoria")
def exportar_notas_auditoria():

    if "user" not in session:
        return redirect("/")

    con = get_db()
    cur = con.cursor()

    sql = """
    SELECT
        r.num_nota,
        r.chave,
        r.secretaria,
        r.tipo,
        r.criterio,
        r.edital,
        r.contrato,
        r.nome_fornecedor,
        r.valor_requisicao,
        c.nome AS colaborador,
        na.valor_posterior,
        na.observacoes,
        na.status,
        SUM(r.valor_requisicao) OVER (PARTITION BY r.num_nota) AS valor_nota
    FROM requisicoes r
    LEFT JOIN colaboradores c
        ON c.id = r.servidor_id
    LEFT JOIN notas_auditoria na
        ON na.num_nota = r.num_nota
    WHERE r.num_nota IS NOT NULL
      AND r.num_nota <> ''
    """

    params = []

    if session.get("perfil") != "admin":
        sql += " AND r.servidor_id = %s"
        params.append(session.get("user_id"))

    sql += " ORDER BY r.num_nota, r.chave"

    cur.execute(sql, params)
    dados = cur.fetchall()
    con.close()

    import csv
    import io
    from collections import defaultdict
    
    def gerar():
    
        output = io.StringIO()
        writer = csv.writer(output, delimiter=';', quoting=csv.QUOTE_ALL)
    
        # BOM
        yield "\ufeff"
    
        header = [
            "num_nota",
            "qtd_requisicoes",
            "valor_nota",
            "valor_posterior",
            "diferenca",
            "status",
            "observacoes",
            "chaves",
            "valores_requisicoes"
        ]
    
        writer.writerow(header)
        yield output.getvalue()
        output.seek(0)
        output.truncate(0)
    
        agrupado = defaultdict(list)
    
        for d in dados:
            agrupado[d["num_nota"]].append(d)
    
        for nota, itens in agrupado.items():
    
            base = itens[0]
    
            valor_nota = float(base["valor_nota"] or 0)
    
            if base["valor_posterior"] is not None:
                valor_post = float(base["valor_posterior"])
                diferenca = valor_nota - valor_post
            else:
                valor_post = None
                diferenca = None
    
            chaves = []
            valores = []
    
            for i in itens:
                chaves.append(str(i["chave"]))
                valores.append(fmt_br(i["valor_requisicao"]))
    
            linha = [
                str(nota),
                str(len(itens)),
                fmt_br(valor_nota),
                fmt_br(valor_post) if valor_post is not None else "",
                fmt_br(diferenca) if diferenca is not None else "",
                str(base["status"] or ""),
                str(base["observacoes"] or ""),
                "\n".join(chaves),   # agora funciona
                "\n".join(valores)   # agora funciona
            ]
    
            writer.writerow(linha)
            yield output.getvalue()
            output.seek(0)
            output.truncate(0)

    return Response(
        gerar(),
        mimetype="text/csv; charset=utf-8",
        headers={
            "Content-Disposition":
            "attachment; filename=notas_auditoria.csv"
        }
    )

@app.route("/painel_audit")
def painel_audit():

    if "user" not in session:
        return redirect("/")

    conn = get_db()
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    # =====================================================
    # PROJETOS PAINT
    # =====================================================

    cur.execute("""
        SELECT COUNT(*) AS total
        FROM projeto_paint
    """)
    total_paint = cur.fetchone()["total"] or 0

    cur.execute("""
        SELECT SUM(COALESCE(hh_atual,0)) AS total_hh
        FROM projeto_paint
    """)
    total_hh = cur.fetchone()["total_hh"] or 0

    cur.execute("""
        SELECT
            p.*,
    
            COALESCE(h.minutos_exec,0) AS minutos_exec,
    
            ROUND(
                COALESCE(h.minutos_exec,0) / 60.0,
                2
            ) AS hh_exec,
    
            CASE
                WHEN COALESCE(p.hh_atual,0) > 0
                THEN ROUND(
                    (
                        COALESCE(h.minutos_exec,0) / 60.0
                    ) / p.hh_atual * 100,
                    2
                )
                ELSE 0
            END AS percentual
    
        FROM projeto_paint p
    
        LEFT JOIN (
    
            SELECT
                item_paint,
                SUM(duracao_minutos) AS minutos_exec
    
            FROM horas
    
            WHERE item_paint IS NOT NULL
    
            GROUP BY item_paint
    
        ) h
            ON h.item_paint = p.item_paint
    
        ORDER BY p.item_paint
    """)
    
    projetos = cur.fetchall()
    
    # =====================================================
    # HORAS EXECUTADAS
    # =====================================================

    cur.execute("""
        SELECT SUM(COALESCE(duracao_minutos,0)) AS minutos
        FROM horas
    """)
    total_exec_min = cur.fetchone()["minutos"] or 0

    exec_hh = total_exec_min // 60
    exec_mm = total_exec_min % 60

    total_exec_hhmm = f"{int(exec_hh):02d}:{int(exec_mm):02d}"

    total_hh_min = int(total_hh) * 60

    percentual_global = (
        (total_exec_min / total_hh_min) * 100
        if total_hh_min > 0 else 0
    )

    # =====================================================
    # HORAS POR PROJETO
    # =====================================================

    cur.execute("""
        SELECT
            item_paint,
            SUM(duracao_minutos) AS minutos,
        
            FLOOR(
                SUM(duracao_minutos)/60
            )::int AS horas,
        
            MOD(
                SUM(duracao_minutos),
                60
            )::int AS minutos_restantes
        
        FROM horas
        WHERE item_paint IS NOT NULL
        GROUP BY item_paint
        ORDER BY minutos DESC
    """)
    graf_horas_projeto = cur.fetchall()

    # =====================================================
    # HORAS POR ATIVIDADE
    # =====================================================

    cur.execute("""
        SELECT
            atividade,
            SUM(duracao_minutos) AS minutos
        FROM horas
        WHERE atividade IS NOT NULL
        GROUP BY atividade
        ORDER BY minutos DESC
    """)
    graf_horas_atividade = cur.fetchall()

    # =====================================================
    # TOTAL OS
    # =====================================================

    cur.execute("""
        SELECT COUNT(*) AS total
        FROM os
    """)
    total_os = cur.fetchone()["total"] or 0

    # =====================================================
    # PIPELINE OS
    # =====================================================

    cur.execute("""
        SELECT COUNT(*) AS qtd
        FROM os
        WHERE COALESCE(plan0100,0)=100
    """)
    os_plan = cur.fetchone()["qtd"] or 0

    cur.execute("""
        SELECT COUNT(*) AS qtd
        FROM os
        WHERE COALESCE(exec0100,0)=100
    """)
    os_exec = cur.fetchone()["qtd"] or 0

    cur.execute("""
        SELECT COUNT(*) AS qtd
        FROM os
        WHERE COALESCE(rp0100,0)=100
    """)
    os_rp = cur.fetchone()["qtd"] or 0

    cur.execute("""
        SELECT COUNT(*) AS qtd
        FROM os
        WHERE COALESCE(rf0100,0)=100
    """)
    os_rf = cur.fetchone()["qtd"] or 0

    # =====================================================
    # CONSULTORIAS
    # =====================================================

    cur.execute("""
        SELECT COUNT(*) AS total
        FROM consultorias
    """)
    total_consultorias = cur.fetchone()["total"] or 0

    cur.execute("""
        SELECT
            SUM(COALESCE(duracao_minutos,0)) AS minutos
        FROM consultorias
    """)
    min_consultorias = cur.fetchone()["minutos"] or 0

    hh_cons = min_consultorias // 60
    mm_cons = min_consultorias % 60

    hhmm_consultorias = f"{hh_cons:02d}:{mm_cons:02d}"

    # =====================================================
    # ATENDIMENTOS
    # =====================================================

    cur.execute("""
        SELECT COUNT(*) AS total
        FROM atendimentos
    """)
    total_atendimentos = cur.fetchone()["total"] or 0

    cur.execute("""
        SELECT
            SUM(COALESCE(duracao_minutos,0)) AS minutos
        FROM atendimentos
    """)
    min_atendimentos = cur.fetchone()["minutos"] or 0

    hh_at = min_atendimentos // 60
    mm_at = min_atendimentos % 60

    hhmm_atendimentos = f"{hh_at:02d}:{mm_at:02d}"

    # =====================================================
    # SECRETARIAS ATENDIDAS
    # =====================================================

    cur.execute("""
    WITH dados AS (
    
        SELECT
            trim(
                regexp_split_to_table(
                    COALESCE(secretarias,''),
                    ','
                )
            ) AS secretaria,
    
            COALESCE(duracao_minutos,0) AS minutos
    
        FROM consultorias
    
        UNION ALL
    
        SELECT
            trim(
                regexp_split_to_table(
                    COALESCE(entidades,''),
                    ','
                )
            ) AS secretaria,
    
            COALESCE(duracao_minutos,0) AS minutos
    
        FROM atendimentos
    )
    
    SELECT
        secretaria,
    
        SUM(minutos)::int AS minutos,
    
        COUNT(*)::int AS qtd
    
    FROM dados
    
    WHERE secretaria IS NOT NULL
      AND secretaria <> ''
    
    GROUP BY secretaria
    
    ORDER BY minutos DESC
    """)
    
    graf_secretarias = cur.fetchall()

    # =====================================================
    # REQUISIÇÕES - UNIVERSO
    # =====================================================

    cur.execute("""
        WITH universo AS (
            SELECT DISTINCT ON (chave)
                chave,
                valor_requisicao,
                status_analise
            FROM requisicoes
            ORDER BY chave, created_at DESC
        )
        SELECT
            COUNT(*) AS qtd_universo,
            SUM(valor_requisicao) AS valor_universo,
            COUNT(*) FILTER (
                WHERE status_analise='ANALISADO'
            ) AS qtd_analisadas,
            SUM(valor_requisicao)
            FILTER (
                WHERE status_analise='ANALISADO'
            ) AS valor_analisado
        FROM universo
    """)
    cards_req = cur.fetchone()

    # =====================================================
    # NOTAS
    # =====================================================

    cur.execute("""
        WITH notas AS (

            SELECT
                r.num_nota,
                SUM(r.valor_requisicao) AS valor_nota
            FROM requisicoes r
            WHERE r.num_nota IS NOT NULL
              AND r.num_nota <> ''
            GROUP BY r.num_nota

        ),

        auditoria AS (

            SELECT
                n.num_nota,
                n.valor_nota,
                na.valor_posterior
            FROM notas n
            LEFT JOIN notas_auditoria na
                ON na.num_nota = n.num_nota

        )

        SELECT

            COUNT(*) AS qtd_notas,

            SUM(valor_nota) AS valor_notas,

            SUM(
                CASE
                    WHEN valor_posterior IS NOT NULL
                     AND valor_nota > valor_posterior
                    THEN valor_nota - valor_posterior
                    ELSE 0
                END
            ) AS beneficio,

            SUM(valor_nota) AS base_total

        FROM auditoria
    """)
    cards_notas = cur.fetchone()

    # =====================================================
    # REQ COM NOTA
    # =====================================================

    cur.execute("""
        SELECT

            COUNT(*) FILTER (
                WHERE num_nota IS NOT NULL
                  AND num_nota <> ''
            ) AS qtd_req_nota,

            COUNT(*) FILTER (
                WHERE status_analise='ANALISADO'
            ) AS total_analisadas,

            SUM(valor_requisicao)
            FILTER (
                WHERE num_nota IS NOT NULL
                  AND num_nota <> ''
            ) AS valor_req_nota,

            SUM(valor_requisicao)
            FILTER (
                WHERE status_analise='ANALISADO'
            ) AS valor_total_analisado

        FROM requisicoes
    """)
    card_req_nota = cur.fetchone()

    # =====================================================
    # BENEFÍCIO %
    # =====================================================

    perc_beneficio = (
        (
            (cards_notas["beneficio"] or 0)
            /
            (cards_req["valor_analisado"] or 1)
        ) * 100
        if cards_req["valor_analisado"]
        else 0
    )

    perc_qtd_req_nota = (
        (
            card_req_nota["qtd_req_nota"]
            /
            card_req_nota["total_analisadas"]
        ) * 100
        if card_req_nota["total_analisadas"]
        else 0
    )

    perc_valor_req_nota = (
        (
            card_req_nota["valor_req_nota"]
            /
            card_req_nota["valor_total_analisado"]
        ) * 100
        if card_req_nota["valor_total_analisado"]
        else 0
    )

    # =====================================================
    # CRITÉRIOS
    # =====================================================

    cur.execute("""
        WITH universo AS (
            SELECT DISTINCT ON (chave)
                chave,
                criterio
            FROM requisicoes
            WHERE status_analise='ANALISADO'
              AND criterio IS NOT NULL
            ORDER BY chave, created_at DESC
        )

        SELECT
            criterio,
            COUNT(*)::int AS qtd
        FROM universo
        GROUP BY criterio
        ORDER BY criterio
    """)
    pizza_criterio = cur.fetchall()

    cur.execute("""
        SELECT *
        FROM os
        ORDER BY codigo
        """)
    os_rows = cur.fetchall()

    # =====================================================
    # VALOR POR CRITÉRIO
    # =====================================================

    cur.execute("""
        WITH universo AS (
            SELECT DISTINCT ON (chave)
                chave,
                criterio,
                valor_requisicao
            FROM requisicoes
            WHERE status_analise='ANALISADO'
              AND criterio IS NOT NULL
            ORDER BY chave, created_at DESC
        )

        SELECT
            criterio,
            SUM(valor_requisicao) AS valor
        FROM universo
        GROUP BY criterio
        ORDER BY criterio
    """)
    valor_criterio = cur.fetchall()

    # =====================================================
    # CALCULOS PERCENTUAIS E INDICADORES EXEUCAO OS E PAINT
    # =====================================================

    cur.execute("""
    SELECT COUNT(*) AS qtd
    FROM os o
    WHERE
        COALESCE(o.plan0100,0) > 0
        OR COALESCE(o.exec0100,0) > 0
        OR COALESCE(o.rp0100,0) > 0
        OR COALESCE(o.rf0100,0) > 0
        OR EXISTS (
            SELECT 1
            FROM horas h
            WHERE h.os_codigo = o.codigo
              AND COALESCE(h.duracao_minutos,0) > 0
        )
    """)
    
    os_iniciadas = cur.fetchone()["qtd"] or 0

    perc_os_exec = (
        (os_iniciadas / total_os) * 100
        if total_os else 0
    )

    cur.execute("""
        SELECT COUNT(*) AS total
        FROM projeto_paint
        WHERE COALESCE(hh_atual,0) > 0
    """)
    
    paint_planejados = cur.fetchone()["total"] or 0

    cur.execute("""
        SELECT COUNT(DISTINCT item_paint) AS total
        FROM horas
        WHERE item_paint IS NOT NULL
          AND item_paint <> ''
    """)
    
    paint_executados = cur.fetchone()["total"] or 0

    perc_paint_exec = (
        (paint_executados / paint_planejados) * 100
        if paint_planejados else 0
    )

    cur.close()
    conn.close()

    # =====================================================
    # HTML VIRÁ NA PARTE 2
    # =====================================================

    html = """
    <style>
    
    .dashboard{
        padding:20px;
        color:white;
    }
    
    .dashboard h1{
        margin-bottom:25px;
        font-size:32px;
        font-weight:700;
        color: white;
    }
    
    body{
        background:#08172b;
    }
    
    .cards{
        display:grid;
        grid-template-columns:repeat(4,1fr);
        gap:20px;
        margin-bottom:25px;
    }
    
    .cards-5{
        display:grid;
        grid-template-columns:repeat(5,1fr);
        gap:20px;
        margin-bottom:25px;
    }

    .cards-6{
        display:grid;
        grid-template-columns:repeat(6,1fr);
        gap:20px;
        margin-bottom:25px;
    }
    
    .cards-3{
        display:grid;
        grid-template-columns:repeat(3,1fr);
        gap:20px;
        margin-bottom:25px;
    }
    
    .card{
        position:relative;
        overflow:hidden;
    
        border-radius:18px;
        padding:20px;
    
        color:white;
    
        box-shadow:
            0 12px 30px rgba(0,0,0,.25);
    
        transition:.25s;
    }
    
    .card:hover{
        transform:translateY(-4px);
    }
    
    .card h4{
        margin:0;
        font-size:14px;
        opacity:.9;
        color:white !important;
    }
    
    .card .valor{
        margin-top:10px;
        font-size:30px;
        font-weight:700;
        color:white !important;
    }
    
    .card .sub{
        margin-top:8px;
        font-size:13px;
        opacity:.95;
        color:white !important;
    }
    
    .card .icone{
        position:absolute;
        right:18px;
        top:15px;
        font-size:36px;
        opacity:.25;
    }
    
    .card-azul{
        background:
        linear-gradient(
            135deg,
            #2563eb,
            #1d4ed8
        );
        color:white !important;
    }
    
    .card-verde{
        background:
        linear-gradient(
            135deg,
            #16a34a,
            #15803d
        );
        color:white !important;
    }
    
    .card-roxo{
        background:
        linear-gradient(
            135deg,
            #7c3aed,
            #6d28d9
        );
        color:white !important;
    }
    
    .card-laranja{
        background:
        linear-gradient(
            135deg,
            #ea580c,
            #c2410c
        );
        color:white !important;
    }
    
    .card-ciano{
        background:
        linear-gradient(
            135deg,
            #0891b2,
            #0e7490
        );
        color:white !important;
    }
    
    .chart-box{
        background:#10233f;
    
        border-radius:18px;
    
        padding:20px;
    
        box-shadow:
            0 10px 25px rgba(0,0,0,.25);
    }
    
    .chart-title{
        margin-bottom:10px;
        font-size:18px;
        font-weight:600;
    }
    
    .grid-2{
        display:grid;
        grid-template-columns:1fr 1fr;
        gap:20px;
        margin-bottom:25px;
    }
    
    .pipeline{
        display:grid;
        grid-template-columns:repeat(5,1fr);
        gap:20px;
        margin-bottom:25px;
    }
    
    .pipeline .card{
        text-align:center;
    }
    
    .progress-box{
        background:#10233f;
        border-radius:18px;
        padding:20px;
        margin-bottom:25px;
        color:white !important;
    }

    .progress-box h3{
        color:white !important;
    }
    
    .progress{
        width:100%;
        height:20px;
        border-radius:10px;
        overflow:hidden;
        background:#1b3358;
    }
    
    .progress-bar{
        height:100%;
        background:
        linear-gradient(
            90deg,
            #16a34a,
            #22c55e
        );
    }
    
    .section-title{
        margin-top:35px;
        margin-bottom:15px;
        font-size:22px;
        font-weight:700;
    }
    
    canvas{
        width:100% !important;
        height:380px !important;
    }
    
    @media(max-width:1200px){
    
        .cards,
        .cards-5,
        .cards-3,
        .pipeline{
            grid-template-columns:repeat(2,1fr);
        }
    
        .grid-2{
            grid-template-columns:1fr;
        }
    }

    .modal{
    display:none;
    position:fixed;
    z-index:99999;
    inset:0;
    background:rgba(0,0,0,.75);
}

.modal-content{
    width:95%;
    height:90%;
    margin:2% auto;

    background:#08172b;

    border-radius:18px;

    padding:20px;

    overflow:auto;

    color:white;
}

.close-modal{
    float:right;
    cursor:pointer;
    font-size:28px;
    font-weight:bold;
}

.busca input{
    width:100%;
    padding:10px;
    border-radius:10px;
    border:none;
    margin-bottom:15px;
}

.table-modal{
    width:100%;
    border-collapse:collapse;
}

.table-modal th{
    background:#1e3a8a;
    color:white;
    padding:10px;
    position:sticky;
    top:0;
}

.table-modal td{
    padding:8px;
    border-bottom:1px solid rgba(255,255,255,.1);
}

.table-modal tr:hover{
    background:rgba(255,255,255,.05);
}

.card-click{
    cursor:pointer;
}

.table-modal{
    min-width:2200px;
}

.modal-content{
    overflow:auto;
}
    
    </style>
    
    <div class="dashboard">
    
    <h1>📊 Auditoria - PAINT 2026</h1>
    
    <div class="section-title">
    Visão Geral
    </div>
    
    <div class="cards">
    
        <div
            class="card card-azul card-click"
            onclick="abrirPaint()">
            <div class="icone">📁</div>
            <h4>Projetos Paint</h4>
            <div class="valor">{{ total_paint }}</div>
        </div>
    
        <div
            class="card card-roxo card-click"
            onclick="abrirOS()">
            <div class="icone">🗂️</div>
            <h4>OS</h4>
            <div class="valor">{{ total_os }}</div>
        </div>
    
        <div class="card card-ciano">
            <div class="icone">⏱️</div>
            <h4>HH Planejadas</h4>
            <div class="valor">{{ total_hh }}</div>
        </div>
    
        <div class="card card-verde">
            <div class="icone">🚀</div>
            <h4>HH Executadas</h4>
            <div class="valor">{{ total_exec_hhmm }}</div>
        </div>
    
    </div>
    
    <div class="progress-box">
    
        <h3 style="color:white !important;">Execução Global do PAINT por HORAS EXECUTADAS / PREVISTAS</h3>
    
        <div style="margin-bottom:10px;">
            {{ percentual_global|round(2) }}%
        </div>
    
        <div class="progress">
            <div
                class="progress-bar"
                style="width:{{ percentual_global }}%">
            </div>
        </div>
    
    </div>

    <div class="progress-box">

    <h3 style="color:white !important;">% de Execução do PAINT 2026 - Projetos Em Execução</h3>

    <div style="margin-bottom:10px;">
        {{ paint_executados }}
        de
        {{ paint_planejados }}
        ({{ perc_paint_exec|round(2) }}%)
    </div>

    <div class="progress">
        <div
            class="progress-bar"
            style="width:{{ perc_paint_exec }}%">
        </div>
    </div>

</div>
    
    <div class="section-title">
    Pipeline das OS
    </div>
    
    <div class="pipeline">
    
        <div class="card card-roxo">
            <h4>Total OS</h4>
            <div class="valor">{{ total_os }}</div>
        </div>
    
        <div class="card card-ciano">
            <h4>PLANEJADAS</h4>
            <div class="valor">{{ os_plan }}</div>
        </div>
    
        <div class="card card-verde">
            <h4>EXECUTADAS</h4>
            <div class="valor">{{ os_exec }}</div>
        </div>
    
        <div class="card card-laranja">
            <h4>RP</h4>
            <div class="valor">{{ os_rp }}</div>
        </div>
    
        <div class="card card-azul">
            <h4>RF</h4>
            <div class="valor">{{ os_rf }}</div>
        </div>
    </div>

    <div class="progress-box">

        <h3 style="color:white !important;">Indicador de Execução das O.S</h3>
    
        <div style="margin-bottom:10px;">
            {{ os_iniciadas }}
            de
            {{ total_os }}
            ({{ perc_os_exec|round(2) }}%)
        </div>
    
        <div class="progress">
            <div
                class="progress-bar"
                style="width:{{ perc_os_exec }}%">
            </div>
        </div>
    
    </div>
    
    <div class="section-title">
    Consultorias/Treinamentos e Orientações para Secretarias
    </div>
    
    <div class="cards">
    
        <div class="card card-ciano">
            <div class="icone">📞</div>
            <h4>Consultorias</h4>
            <div class="valor">
                {{ total_consultorias }}
            </div>
            <div class="sub">
                {{ hhmm_consultorias }} horas
            </div>
        </div>
    
        <div class="card card-verde">
            <div class="icone">🤝</div>
            <h4>Atendimentos</h4>
            <div class="valor">
                {{ total_atendimentos }}
            </div>
            <div class="sub">
                {{ hhmm_atendimentos }} horas
            </div>
        </div>
    
    </div>
    
    <div class="section-title">
    Requisições Preventivas - Resumo
    </div>
    
            <div class="cards-6">
        
            <div class="card card-ciano">
        
            <div class="icone">✅</div>
        
            <h4>Qtd. Analisadas</h4>
        
            <div class="valor">
                {{ cards_req.qtd_analisadas }}
            </div>
        
        </div>
        
        <div class="card card-ciano">
        
            <div class="icone">💵</div>
        
            <h4>Valor Analisado</h4>
        
            <div class="valor">
                R$ {{ fmt_br(cards_req.valor_analisado) }}
            </div>
        
        </div>
    
        <div class="card card-roxo">
            <div class="icone">📝</div>
            <h4>Notas Emitidas</h4>
            <div class="valor">
                {{ cards_notas.qtd_notas }}
            </div>
        </div>
    
        <div class="card card-roxo">
            <div class="icone">📂</div>
            <h4>Req. com Nota</h4>
            <div class="valor">
                {{ card_req_nota.qtd_req_nota }}
            </div>
            <div class="sub">
                {{ perc_qtd_req_nota|round(2) }}%
            </div>
        </div>
    
        <div class="card card-verde">
            <div class="icone">💰</div>
            <h4>Benefício Financeiro</h4>
    
            <div class="valor">
                R$ {{ fmt_br(cards_notas.beneficio) }}
            </div>
    
            <div class="sub">
                {{ perc_beneficio|round(2) }}%
            </div>
        </div>
    
        <div class="card card-verde">
    
            <div class="icone">🎯</div>
    
            <h4>Meta Financeira</h4>
    
            <div class="valor">
                {{ perc_beneficio|round(2) }}%
            </div>
    
            <div class="sub">
                Meta 5%
            </div>
    
            <progress
                value="{{ perc_beneficio }}"
                max="5"
                style="
                    width:100%;
                    margin-top:10px;
                    height:16px;
                ">
            </progress>
    
        </div>
    
    </div>
    
    <div class="section-title">
    Gráficos
    </div>
    
    <div class="grid-2">
    
        <div class="chart-box">
            <div class="chart-title">
                Horas por Atividade
            </div>
            <canvas id="grafAtividade"></canvas>
        </div>
    
        <div class="chart-box">
            <div class="chart-title">
                Horas por Projeto Paint
            </div>
            <canvas id="grafProjeto"></canvas>
        </div>
    
    </div>
    
    <div class="grid-2">
    
        <div class="chart-box">
            <div class="chart-title">
                Secretarias Atendidas
            </div>
            <canvas id="grafSecretarias"></canvas>
        </div>
    
        <div class="chart-box">
            <div class="chart-title">
                Critérios das Requisições Preventivas
            </div>
            <canvas id="grafCriterio"></canvas>
        </div>
    
    </div>
    <div id="modalPaint" class="modal">
    
        <div class="modal-content">
    
            <span
                class="close-modal"
                onclick="fecharPaint()">
                ×
            </span>
    
            <h2>Projetos PAINT</h2>
    
            <div class="busca">
                <input
                    type="text"
                    id="searchPaint"
                    placeholder="Pesquisar..."
                    onkeyup="filterTable('searchPaint','paintTable')">
            </div>
    
            <table id="paintTable" class="table-modal">
            
            <tr>
                <th>Classificação</th>
                <th>Item</th>
                <th>O.S</th>
                <th>Tipo</th>
                <th>Objeto</th>
                <th>Objetivo Geral</th>
                <th>Início</th>
                <th>Fim</th>
                <th>HH Atual</th>
                <th>HH Executada</th>
                <th>% Executado</th>
                <th>Obs</th>
            </tr>
            
            {% for r in paint_data %}
            <tr>
                <td>{{ r.classificacao }}</td>
                <td>{{ r.item_paint }}</td>
                <td>{{ r.os_list }}</td>
                <td>{{ r.tipo_atividade }}</td>
                <td>{{ r.objeto }}</td>
                <td>{{ r.objetivo_geral }}</td>
                <td>{{ r.dt_ini }}</td>
                <td>{{ r.dt_fim }}</td>
                <td>{{ r.hh_atual }}</td>
                <td>{{ r.hh_exec }}</td>
                <td>{{ r.percentual }}%</td>
                <td>{{ r.obs }}</td>
            </tr>
            {% endfor %}
            
            </table>
    
        </div>
    
    </div>
    
    <div id="modalOS" class="modal">
    
        <div class="modal-content">
    
            <span
                class="close-modal"
                onclick="fecharOS()">
                ×
            </span>
    
            <h2>Ordens de Serviço</h2>
    
            <div class="busca">
                <input
                    type="text"
                    id="searchOS"
                    placeholder="Pesquisar..."
                    onkeyup="filterTable('searchOS','osTable')">
            </div>
    
            <table id="osTable" class="table-modal">

            <tr>
                <th>Código</th>
                <th>Item PAINT</th>
                <th>Resumo</th>
                <th>Unidade</th>
                <th>Coordenação</th>
                <th>Equipe</th>
                <th>Observação</th>
                <th>Status</th>
                <th>PLAN</th>
                <th>EXEC</th>
                <th>RP</th>
                <th>RF</th>
                <th>Início</th>
                <th>Fim</th>
                <th>Conclusão</th>
            </tr>
            
            {% for r in os_rows %}
            <tr>
            
            <td>{{ r.codigo }}</td>
            <td>{{ r.item_paint }}</td>
            <td>{{ r.resumo }}</td>
            <td>{{ r.unidade }}</td>
            <td>{{ r.coordenacao }}</td>
            <td>{{ r.equipe }}</td>
            <td>{{ r.observacao }}</td>
            <td>{{ r.status }}</td>
            
            <td>{{ r.plan0100 }}%</td>
            <td>{{ r.exec0100 }}%</td>
            <td>{{ r.rp0100 }}%</td>
            <td>{{ r.rf0100 }}%</td>
            
            <td>{{ r.dt_inicio }}</td>
            <td>{{ r.dt_fim }}</td>
            <td>{{ r.dt_conclusao }}</td>
            
            </tr>
            {% endfor %}
            
            </table>
    
        </div>
    
    </div>
    </div>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-datalabels@2"></script>
    <script>
    
    function minutosParaHHMM(minutos){
    
        let hh = Math.floor(minutos / 60);
        let mm = minutos % 60;
    
        return (
            String(hh).padStart(2,'0')
            + ':'
            + String(mm).padStart(2,'0')
        );
    }

const atividade_labels =
{{ graf_horas_atividade|map(attribute='atividade')|list|tojson }};

const atividade_data =
{{ graf_horas_atividade|map(attribute='minutos')|list|tojson }};

const projeto_labels =
{{ graf_horas_projeto|map(attribute='item_paint')|list|tojson }};

const projeto_data =
{{ graf_horas_projeto|map(attribute='minutos')|list|tojson }};

const secretaria_labels =
{{ graf_secretarias|map(attribute='secretaria')|list|tojson }};

const secretaria_data =
{{ graf_secretarias|map(attribute='minutos')|list|tojson }};

const criterio_labels =
{{ pizza_criterio|map(attribute='criterio')|list|tojson }};

const criterio_data =
{{ pizza_criterio|map(attribute='qtd')|list|tojson }};

</script>

<script>

if(document.getElementById("grafAtividade")){

new Chart(
document.getElementById("grafAtividade"),
{
    type:"pie",

    data:{
        labels:atividade_labels,

        datasets:[{
            data:atividade_data
        }]
    },

    plugins:[ChartDataLabels],

    options:{

        responsive:true,
        maintainAspectRatio:false,

        plugins:{

            legend:{
                labels:{
                    color:"white"
                }
            },

            tooltip:{
                callbacks:{
                    label:function(context){
    
                        let valor = context.raw;
    
                        return minutosParaHHMM(valor);
                    }
                }
            },

            datalabels:{

                color:"#fff",

                formatter:function(value, ctx){

                    let total =
                        ctx.chart.data.datasets[0].data
                        .reduce((a,b)=>a+b,0);

                    let perc =
                        ((value/total)*100)
                        .toFixed(1);

                    return minutosParaHHMM(value) + " - " + perc + "%";
                }
            }
        }
    }
});

}

if(document.getElementById("grafProjeto")){

new Chart(
document.getElementById("grafProjeto"),
{
    type:"bar",

    data:{
        labels:projeto_labels,

        datasets:[{
            label:"Horas",
            data:projeto_data
        }]
    },

    options:{

        responsive:true,
        maintainAspectRatio:false,

        indexAxis:"y",

        scales:{

            x:{
                ticks:{
                    color:"white",

                    callback:function(value){
                        return minutosParaHHMM(value);
                    }
                },

                grid:{
                    color:"rgba(255,255,255,.08)"
                }
            },

            y:{
                ticks:{
                    color:"white"
                },

                grid:{
                    display:false
                }
            }
        },

        plugins:{

            legend:{
                display:false
            },

            tooltip:{
                callbacks:{
                    label:function(context){

                        return (
                            "Horas: "
                            + minutosParaHHMM(context.raw)
                        );
                    }
                }
            }
        }
    }
});

}

if(document.getElementById("grafSecretarias")){

new Chart(
document.getElementById("grafSecretarias"),
{
    type:"bar",

    data:{
        labels:secretaria_labels,
        datasets:[{
            label:"Horas:Minutos Gastos",
            data:secretaria_data
        }]
    },

    plugins:[ChartDataLabels],

    options:{

        indexAxis:"y",

        plugins:{

            tooltip:{
                callbacks:{
                    label:function(context){
                        return minutosParaHHMM(context.raw);
                    }
                }
            },
            
            datalabels:{
                color:"#fff",

                formatter:function(value){

                    let hh =
                        Math.floor(value/60);

                    let mm =
                        value % 60;

                    return (
                        String(hh).padStart(2,'0')
                        + ':'
                        + String(mm).padStart(2,'0')
                    );
                }
            }
        }
    }
});

}

if(document.getElementById("grafCriterio")){

new Chart(
document.getElementById("grafCriterio"),
{
    type:"doughnut",

    data:{
        labels:criterio_labels,
        datasets:[{
            data:criterio_data
        }]
    },

    plugins:[ChartDataLabels],

    options:{

        responsive:true,
        maintainAspectRatio:false,

        plugins:{

            legend:{
                labels:{
                    color:"white"
                }
            },

            tooltip:{
                callbacks:{
                    label:function(context){

                        let valor = context.raw;

                        let total =
                            context.dataset.data
                            .reduce((a,b)=>a+b,0);

                        let perc =
                            ((valor / total) * 100)
                            .toFixed(2);

                        return (
                            valor
                            + " requisições ("
                            + perc
                            + "%)"
                        );
                    }
                }
            },

            datalabels:{

                color:"#fff",

                formatter:function(value,ctx){

                    let total =
                        ctx.chart.data.datasets[0].data
                        .reduce((a,b)=>a+b,0);

                    let perc =
                        ((value/total)*100)
                        .toFixed(1);

                    return (
                        value
                        + " (" + perc + "%)"
                    );
                }
            }
        }
    }
});

}

function abrirPaint(){
    document.getElementById("modalPaint").style.display="block";
}

function fecharPaint(){
    document.getElementById("modalPaint").style.display="none";
}

function abrirOS(){
    document.getElementById("modalOS").style.display="block";
}

function fecharOS(){
    document.getElementById("modalOS").style.display="none";
}

window.onclick=function(e){

    if(e.target===document.getElementById("modalPaint"))
        fecharPaint();

    if(e.target===document.getElementById("modalOS"))
        fecharOS();
}

function filterTable(inputId,tableId){

    let input =
        document.getElementById(inputId);

    let filter =
        input.value.toUpperCase();

    let table =
        document.getElementById(tableId);

    let tr =
        table.getElementsByTagName("tr");

    for(let i=1;i<tr.length;i++){

        let txt =
            tr[i].innerText.toUpperCase();

        tr[i].style.display =
            txt.indexOf(filter)>-1
            ? ""
            : "none";
    }
}

</script>
    """

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            html
        ),
    
        # usuário
        user=session["user"],
        perfil=session["perfil"],
    
        # visão geral
        total_paint=total_paint,
        total_os=total_os,
        total_hh=total_hh,
        total_exec_hhmm=total_exec_hhmm,
        percentual_global=percentual_global,
    
        # consultorias / atendimentos
        total_consultorias=total_consultorias,
        total_atendimentos=total_atendimentos,
        hhmm_consultorias=hhmm_consultorias,
        hhmm_atendimentos=hhmm_atendimentos,
    
        # pipeline OS
        os_plan=os_plan,
        os_exec=os_exec,
        os_rp=os_rp,
        os_rf=os_rf,
    
        # requisições
        cards_req=cards_req,
        cards_notas=cards_notas,
        card_req_nota=card_req_nota,
        perc_beneficio=perc_beneficio,
        perc_qtd_req_nota=perc_qtd_req_nota,
        perc_valor_req_nota=perc_valor_req_nota,
    
        # gráficos
        graf_horas_atividade=graf_horas_atividade or [],
        graf_horas_projeto=graf_horas_projeto or [],
        graf_secretarias=graf_secretarias or [],
        pizza_criterio=pizza_criterio or [],
        valor_criterio=valor_criterio or [],
    
        # tabelas
        paint_data=projetos,

        os_rows=os_rows,

        os_iniciadas=os_iniciadas,
        perc_os_exec=perc_os_exec,
        
        paint_planejados=paint_planejados,
        paint_executados=paint_executados,
        perc_paint_exec=perc_paint_exec,
        
        # utilidades
        fmt_br=fmt_br
    )

@app.route("/requisicoes_eng/import", methods=["GET","POST"])
def requisicoes_eng_import():

    if "user" not in session:
        return redirect("/")

    if session['perfil'] != 'admin' and session['user'] not in ['Laianne Fogaça', 'Grazielle Carrijo']:
        return 'Acesso negado'

    msg = ""

    editar = None

    if request.args.get("editar"):
    
        con = get_db()
        cur = con.cursor()
    
        cur.execute("""
            SELECT *
            FROM req_eng_apontamentos
            WHERE id=%s
        """,(request.args.get("editar"),))
    
        editar = cur.fetchone()
    
        con.close()

    # =====================================
    # CADASTRAR APONTAMENTO
    # =====================================
    if request.method == "POST" and request.form.get("acao") == "novo_ap":

        con = get_db()
        cur = con.cursor()

        descricao = request.form.get("descricao")
        tipo = request.form.get("tipo")

        if descricao:
            cur.execute("""
                INSERT INTO req_eng_apontamentos(
                    descricao,
                    tipo
                )
                VALUES(%s,%s)
                ON CONFLICT(descricao)
                DO NOTHING
            """,(
                descricao,
                tipo
            ))

            con.commit()

        con.close()

        return redirect("/requisicoes_eng/import")


    # =====================================
    # EXCLUIR APONTAMENTO
    # =====================================
    if request.method == "POST" and request.form.get("acao") == "del_ap":

        con = get_db()
        cur = con.cursor()

        cur.execute("""
            DELETE
            FROM req_eng_apontamentos
            WHERE id=%s
        """,(request.form.get("ap_id"),))

        con.commit()
        con.close()

        return redirect("/requisicoes_eng/import")

    # =====================================
    # EDITAR APONTAMENTO
    # =====================================
    if request.method == "POST" and request.form.get("acao") == "salvar_edit":

        con = get_db()
        cur = con.cursor()
    
        cur.execute("""
            UPDATE req_eng_apontamentos
            SET descricao=%s,
            tipo=%s
            WHERE id=%s
        """,(
            request.form.get("descricao"),
            request.form.get("tipo"),
            request.form.get("ap_id")
        ))
    
        con.commit()
        con.close()
    
        return redirect("/requisicoes_eng/import")

    # =====================================
    # IMPORTAÇÃO
    # =====================================
    if request.method == "POST" and not request.form.get("acao"):

        try:

            from openpyxl import load_workbook

            semana = request.form.get("semana")
            arq = request.files.get("arquivo")

            if not arq:
                raise Exception("Arquivo não enviado")

            wb = load_workbook(arq, data_only=True)
            ws = wb.active

            con = get_db()
            cur = con.cursor()

            inseridos = 0
            ignorados = 0

            import re
            from datetime import datetime
            def parse_data(v):
            
                if not v:
                    return None
            
                if isinstance(v, datetime):
                    return v
            
                formatos = [
                    "%d/%m/%Y %H:%M:%S",
                    "%d/%m/%Y %H:%M",
                    "%d/%m/%Y"
                ]
            
                for f in formatos:
                    try:
                        return datetime.strptime(
                            str(v).strip(),
                            f
                        )
                    except:
                        pass
            
                return None
            
            for linha in ws.iter_rows(min_row=2, values_only=True):
            
                secretaria = str(linha[0]).strip() if linha[0] else ""
                numero = str(linha[1]).strip() if linha[1] else ""
            
                if not secretaria or not numero:
                    continue
            
                m = re.match(r"^(\d+)", secretaria)
            
                if not m:
                    continue
            
                codigo = m.group(1).zfill(2)
            
                chave = f"{codigo}/{numero}"
            
                cur.execute("""
                    SELECT 1
                    FROM requisicoes_eng
                    WHERE chave=%s
                """, (chave,))
            
                if cur.fetchone():
                    ignorados += 1
                    continue
            
                # ==========================
                # VALOR
                # ==========================
                valor = None

                if linha[3] is not None:
                
                    if isinstance(linha[3], (int, float)):
                        valor = float(linha[3])
                
                    else:
                        txt = str(linha[3]).strip()
                
                        txt = txt.replace("R$", "")
                        txt = txt.replace(".", "")
                        txt = txt.replace(",", ".")
                
                        valor = float(txt)
            
                # ==========================
                # DATAS
                # ==========================
                data_criacao = None
                data_tramitacao = None
            
                try:
            
                    if linha[5]:
                        data_criacao = parse_data(linha[5])
            
                    if linha[7]:
                        data_tramitacao = parse_data(linha[7])
            
                except:
                    pass

                tipo_documento = linha[2] if linha[2] else ""

                # ===========================================
                # CLASSIFICAÇÃO DO TIPO DA REQUISIÇÃO
                # ===========================================
                
                CONTRATACAO = {
                    "REQUISIÇÕES DE COMPRAS",
                    "REQUERIMENTO PARA REGISTRO DE PREÇOS",
                    "REQUISIÇÃO DE TERMO DE COLABORAÇÃO",
                    "REQUISIÇÃO DE TERMO DE FOMENTO",
                    "REQUISIÇÕES CONSOME SALDO",
                    "REQUISIÇÃO DE PAGAMENTOS DIVERSOS",
                    "REQUISIÇÃO EXTRA ORÇAMENTARIA",
                    "CONTRATO DE GESTÃO",
                    "REQUISIÇÃO EXTRA ORÇAMENTARIA GERAL",
                    "REQUISIÇÃO DE REQUERIMENTO PERMISSÃO DE USO",
                    "REQUISIÇÃO DE COMPRAS - EMENDAS IMPOSITIVAS",
                    "REQUISIÇÃO PAGAMENTO DIVERSOS - EMENDAS IMPOSITIVAS",
                    "REQUISIÇAO TERMO DE FOMENTO-EMENDAS IMPOSITIVAS",
                    "REQUERIMENTO DE COMPRAS",
                    "REQUISIÇÃO COTAÇÃO",
                    "REQUISIÇÃO CONSOME RESERVA COMPRAS",
                    "CONTRATA+",
                    "REQUISIÇÕES P/ EMPENHAR TFD"
                }
                
                LIQUIDACAO = {
                    "REQUISIÇÕES P/ LIQUIDAR",
                    "REQUISIÇÕES P/ REAJUSTAR / REALINHAR - PAGAMENTO DIFERENÇA",
                    "REQUISIÇÕES P/ LIQUIDAR PAGAMENTOS DIVERSOS",
                    "REQUISIÇÕES P/ LIQUIDAR TFD",
                    "REQUISIÇÕES DE LIQUIDAÇÃO-EMENDAS IMPOSITIVAS",
                    "REQUISIÇOES P/ LIQUIDAR DIARIAS E ADIANTAMENTOS VIAGENS",
                    "REQUISIÇÃO DE LIQUIDAÇÃO REDUZIDO - DMAE",
                    "REQUISIÇÕES P/ LIQUIDAR MAIS MÉDICOS",
                    "REQUISIÇÃO DE LIQUIDAÇÃO REDUZIDO -  DMAE"
                }
                
                ADITAMENTO = {
                    "REQUISIÇÕES P/ ADITAR",
                    "REQUISIÇÕES P/ REAJUSTAR / REALINHAR - ACRÉSCIMO",
                    "REQUISIÇÕES P/ REAJUSTAR / REALINHAR - SUPRESSÃO",
                    "REQUERIMENTO DE SUPRESSÃO",
                    "REQUISIÇÕES DE SUBSTITUIÇÃO À DE PRÓXIMO ORÇAMENTO-ADITIVOS",
                    "REQUISIÇÕES P/ ADITAR - ACRÉSCIMO"
                }
                
                if tipo_documento in CONTRATACAO:
                    req_tipo = "CONTRATAÇÃO"
                
                elif tipo_documento in LIQUIDACAO:
                    req_tipo = "LIQUIDAÇÃO"
                
                elif tipo_documento in ADITAMENTO:
                    req_tipo = "ADITAMENTO"
                
                else:
                    req_tipo = None
            
                cur.execute("""
                    INSERT INTO requisicoes_eng(
                        chave,
                        semana,
                        secretaria,
                        numero_ano,
                        tipo_documento,
                        req_tipo,
                        valor_requisicao,
                        nome_solicitante,
                        data_criacao,
                        status_atual,
                        data_tramitacao,
                        natureza_despesa,
                        item_despesa,
                        item_despesa2,
                        nome_fornecedor,
                        edital,
                        contrato
                    )
                    VALUES(
                        %s,%s,%s,%s,%s,%s,%s,%s,%s,
                        %s,%s,%s,%s,%s,%s,%s,%s
                    )
                """, (
            
                    chave,
                    semana,
            
                    secretaria,
                    numero,
            
                    tipo_documento,
                    req_tipo,
            
                    valor,
            
                    linha[4] if linha[4] else None,
            
                    data_criacao,
            
                    linha[6] if linha[6] else None,
            
                    data_tramitacao,
            
                    linha[8] if linha[8] else None,
            
                    linha[9] if linha[9] else None,
            
                    linha[10] if linha[10] else None,
            
                    linha[11] if linha[11] else None,
            
                    linha[12] if linha[12] else None,
            
                    linha[13] if linha[13] else None
                ))
            
                inseridos += 1

            con.commit()
            con.close()

            msg = (
                f"{inseridos} importados. "
                f"{ignorados} já existiam."
            )

        except Exception as e:
            msg = str(e)

    # =====================================
    # CARREGA APONTAMENTOS
    # =====================================
    con = get_db()
    cur = con.cursor()

    cur.execute("""
        SELECT *
        FROM req_eng_apontamentos
        ORDER BY id
    """)

    aps = cur.fetchall()

    con.close()

    # =====================================
    # HTML
    # =====================================
    html = """

<h2>
📤 Importar Requisições Engenharia
</h2>

<form
method="post"
enctype="multipart/form-data">

    Semana<br>

    <input
        type="number"
        name="semana"
        required
        style="width:120px">

    <br><br>

    Arquivo Excel<br>

    <input
        type="file"
        name="arquivo"
        accept=".xlsx,.xls"
        required>

    <br><br>

    <button type="submit">
        📤 Importar
    </button>

</form>

{% if msg %}
<br>
<div style="
    background:#eef;
    padding:10px;
    border:1px solid #99c;
">
{{msg}}
</div>
{% endif %}

<hr>

<h3>
Checklist / Apontamentos
</h3>

<div style="
display:flex;
gap:30px;
">

<div style="
flex:1;
border:1px solid #ddd;
padding:15px;
border-radius:8px;
">

<h4>
{{ 'Editar apontamento' if editar else 'Novo apontamento' }}
</h4>

<form method="post">

    <input
        type="hidden"
        name="acao"
        value="{{ 'salvar_edit' if editar else 'novo_ap' }}">

    {% if editar %}
    <input
        type="hidden"
        name="ap_id"
        value="{{editar.id}}">
    {% endif %}

    <textarea
        name="descricao"
        required
        style="width:100%;height:100px;"
    >{{editar.descricao if editar else ''}}</textarea>

    Tipo<br>

<select
    name="tipo"
    required
    style="width:220px">

    <option value="CONTRATAÇÃO"
    {% if editar and editar.tipo=='CONTRATAÇÃO' %}selected{% endif %}>
        CONTRATAÇÃO
    </option>

    <option value="LIQUIDAÇÃO"
    {% if editar and editar.tipo=='LIQUIDAÇÃO' %}selected{% endif %}>
        LIQUIDAÇÃO
    </option>

    <option value="ADITAMENTO"
    {% if editar and editar.tipo=='ADITAMENTO' %}selected{% endif %}>
        ADITAMENTO
    </option>

</select>

<br><br>

    <br><br>

    <button type="submit">
        {{ '💾 Salvar' if editar else '➕ Cadastrar' }}
    </button>

</form>

</div>

<div style="
flex:2;
border:1px solid #ddd;
padding:15px;
border-radius:8px;
">

<h4>
Apontamentos cadastrados
</h4>

<div style="margin-bottom:10px;">

<button onclick="filtrarAp('')">
Todos
</button>

<button onclick="filtrarAp('CONTRATAÇÃO')">
Contratação
</button>

<button onclick="filtrarAp('LIQUIDAÇÃO')">
Liquidação
</button>

<button onclick="filtrarAp('ADITAMENTO')">
Aditamento
</button>

</div>

<table id ="tblAp"
border="1"
width="100%"
style="
border-collapse:collapse;
">

<tr>
    <th width="140">Tipo</th>
    <th>Descrição</th>
    <th width="120">Ações</th>
</tr>

{% for a in aps %}

<tr data-tipo="{{a.tipo}}">
    <td>{{a.tipo}}</td>
    <td>
        {{a.descricao}}
    </td>

    <td>

        <!-- editar -->
        <form method="post" style="display:inline;">

            <input
                type="hidden"
                name="acao"
                value="edit_ap">

            <input
                type="hidden"
                name="ap_id"
                value="{{a.id}}">

            <a href="/requisicoes_eng/import?editar={{a.id}}">
                ✏️
            </a>

        </form>

        <!-- excluir -->
        <form
            method="post"
            style="display:inline;"
        >

            <input
                type="hidden"
                name="acao"
                value="del_ap">

            <input
                type="hidden"
                name="ap_id"
                value="{{a.id}}">

            <button
                onclick="return confirm('Excluir?')">
                🗑
            </button>

        </form>

    </td>

</tr>

{% endfor %}

</table>

</div>
<script>
function filtrarAp(tipo){

    document.querySelectorAll("#tblAp tr[data-tipo]").forEach(function(linha){

        if(tipo=="" || linha.dataset.tipo==tipo)
            linha.style.display="";

        else
            linha.style.display="none";

    });

}
window.onload = function(){
    filtrarAp("CONTRATAÇÃO");
}
</script>
</div>
"""

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            html
        ),
        aps=aps,
        editar=editar,
        msg=msg,
        user=session["user"],
        perfil=session["perfil"]
    )

@app.route("/requisicoes_eng")
def requisicoes_eng():
    
    if session['perfil'] != 'admin' and session['user'] not in ['Laianne Fogaça', 'Grazielle Carrijo']:
        return 'Acesso negado'
    
    # aqui fica paginacao se precisar, limit offset, etc
    con = get_db()
    cur = con.cursor()

    por_pagina = 100
    
    pagina = request.args.get("pagina", 1, type=int)
    
    offset = (pagina - 1) * por_pagina

    # =========================
    # FUNÇÕES AUXILIARES
    # =========================
    def extrair_ano(numero_ano):
        try:
            if not numero_ano:
                return datetime.today().year
            return int(str(numero_ano).split("/")[-1])
        except:
            return datetime.today().year
    
    
    def semana_para_mes_ano(semana, ano):
        try:
            semana = int(semana)
    
            if semana <= 5:
                mes = "jan"
            elif semana <= 9:
                mes = "fev"
            elif semana <= 13:
                mes = "mar"
            elif semana <= 18:
                mes = "abr"
            elif semana <= 22:
                mes = "mai"
            elif semana <= 26:
                mes = "jun"
            elif semana <= 31:
                mes = "jul"
            elif semana <= 35:
                mes = "ago"
            elif semana <= 39:
                mes = "set"
            elif semana <= 44:
                mes = "out"
            elif semana <= 48:
                mes = "nov"
            else:
                mes = "dez"
    
            return f"{mes}/{str(ano)[-2:]}"
        except:
            return ""

    busca = request.args.get("busca", "").strip()
    filtro_req = request.args.get("req", "").strip()
    filtro_secretaria = request.args.get("secretaria", "").strip()
    filtro_semana = request.args.get("semana", "").strip()
    filtro_analise = request.args.get("analise", "").strip()
    where = []
    params = []
    
    if busca:
        where.append("""
        (
            numero_ano ILIKE %s
            OR secretaria ILIKE %s
            OR nome_fornecedor ILIKE %s
            OR edital ILIKE %s
            OR contrato ILIKE %s
        )
        """)
        txt = f"%{busca}%"
        params += [txt, txt, txt, txt, txt]
    
    if filtro_req:
    
        if filtro_req == "-":
            where.append("(req_tipo IS NULL OR req_tipo='')")
    
        else:
            where.append("req_tipo=%s")
            params.append(filtro_req)
    
    if filtro_secretaria:
        where.append("secretaria=%s")
        params.append(filtro_secretaria)
    
    if filtro_semana:
        where.append("semana=%s")
        params.append(filtro_semana)
    
    if filtro_analise:
        where.append("analise=%s")
        params.append(filtro_analise)
    
    sql_where = ""
    
    if where:
        sql_where = "WHERE " + " AND ".join(where)

    cur.execute(f"""
    SELECT COUNT(*)
    FROM requisicoes_eng
    {sql_where}
    """, params)
    
    total = cur.fetchone()["count"]
    
    params_select = params.copy()

    params_select.extend([por_pagina, offset])
    
    cur.execute(f"""
    SELECT *
    FROM requisicoes_eng
    {sql_where}
    ORDER BY semana DESC NULLS LAST,id DESC
    LIMIT %s
    OFFSET %s
    """, params_select)
    
    rows = cur.fetchall()

    import math

    total_paginas = max(1, math.ceil(total / por_pagina))

    # apontamentos
    cur.execute("""
        SELECT *
        FROM req_eng_apontamentos
        ORDER BY id
    """)
    apontamentos = cur.fetchall()

    # relacionamentos
    cur.execute("""
        SELECT requisicao_id,
               array_agg(apontamento_id) apontamentos
        FROM req_eng_apontamentos_rel
        GROUP BY requisicao_id
    """)

    mapa = {}

    for r in cur.fetchall():
        mapa[r["requisicao_id"]] = r["apontamentos"]

    for r in rows:
        r["apontamentos"] = mapa.get(r["id"], [])
        semana = r.get("semana")
        ano = extrair_ano(r.get("numero_ano"))

        if semana:
            mes_ano = semana_para_mes_ano(semana, ano)
            r["semana_formatada"] = f"{semana} ({mes_ano})"
        else:
            r["semana_formatada"] = ""

    cur.execute("""
        SELECT DISTINCT semana
        FROM requisicoes_eng
        WHERE semana IS NOT NULL
        ORDER BY semana DESC
    """)
    
    semanas = [r["semana"] for r in cur.fetchall()]

    cur.execute("""
    SELECT DISTINCT secretaria
    FROM requisicoes_eng
    ORDER BY secretaria
    """)
    
    secretarias = [
        r["secretaria"]
        for r in cur.fetchall()
    ]

    cur.execute("""
        SELECT DISTINCT analise
        FROM requisicoes_eng
        WHERE analise IS NOT NULL
          AND TRIM(analise) <> ''
        ORDER BY analise
    """)
    
    analises = [r["analise"] for r in cur.fetchall()]

    con.close()

    html = """
<style>

.card{
    background:white;
    border-radius:10px;
    padding:15px;
    box-shadow:0 2px 10px rgba(0,0,0,.08);
}

.toolbar{
    display:flex;
    gap:10px;
    margin-bottom:15px;
}

.toolbar input{
    padding:8px;
    width:300px;
}

.btn{
    background:#2563eb;
    color:white;
    border:none;
    border-radius:6px;
    padding:8px 12px;
    cursor:pointer;
    text-decoration:none;
}

.btn-green{
    background:#16a34a;
}

.btn-red{
    background:#dc2626;
}

table{
    width:100%;
    border-collapse:collapse;
    table-layout:fixed;
}

th{
    background:#f3f4f6;
    font-size:12px;
}

th,td{
    border:1px solid #ddd;
    padding:5px;
    vertical-align:top;
    font-size:12px;
    word-break:break-word;
}

input,select,textarea{
    width:100%;
    box-sizing:border-box;
    padding:4px;
    font-size:12px;
}

textarea{
    min-height:60px;
}

.valor{
    text-align:right;
}

.col-semana{width:110px}
.col-secretaria{width:180px}
.col-numero{width:100px}
.col-tipo{width:120px}
.col-valor{width:100px}
.col-status{width:90px}
.col-natureza{width:110px}
.col-item{width:70px}
.col-desc{width:180px}
.col-req{width:100px} /* 🔥 FALTAVA ISSO */
.col-fornecedor{width:180px}
.col-edital{width:140px}
.col-contrato{width:140px}
.col-analise{width:140px}
.col-oficio{width:120px}
.col-na{width:90px}
.col-monitor{width:90px}
.col-beneficio{width:110px}
.col-apont{width:360px}
.col-acao{width:145px}

.auditada td{
    background:#bbf7d0 !important; /* verde */
}

.aguardando td{
    background:#d1d5db !important; /* cinza */
}

.dispensavel td{
    background:#fdba74 !important; /* laranja */
}

.auditar td{
    background:#fde047 !important; /* amarelo */
}

/* Ações */
.acoes-eng {
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    white-space: nowrap;
}

.acao-icone {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 32px;
    height: 32px;
    border: none;
    border-radius: 7px;
    background: #f1f3f5;
    text-decoration: none;
    font-size: 17px;
    cursor: pointer;
    box-sizing: border-box;
}

.acao-icone:hover {
    background: #e2e6ea;
}

.acao-pdf {
    background: #fde8e7;
}

.acao-pdf:hover {
    background: #f8cfcc;
}

</style>

<div class="card">

<h2>
🏗️ Requisições Engenharia
</h2>

<div class="toolbar">

<a href="/requisicoes_eng/import"
class="btn">
📤 Importar
</a>

<a
    id="btnExportar"
    href="/requisicoes_eng/export"
    class="btn">
📥 Exportar
</a>

<input
id="busca"
value="{{request.args.get('busca','')}}"
placeholder="Pesquisar..."
onkeydown="if(event.key=='Enter') pesquisar()">

</div>

<div style="
display:flex;
gap:10px;
margin-bottom:10px;
flex-wrap:wrap;
">

<select id="filtroReq" onchange="pesquisar()">
<option value=""
{% if request.args.get("req","") == "" %}
selected
{% endif %}>
Req (todos)
</option>

<option value="-"
{% if request.args.get("req","") == "-" %}
selected
{% endif %}>
A CLASSIFICAR
</option>

<option value="ADITAMENTO"
{% if request.args.get("req")=="ADITAMENTO" %}
selected
{% endif %}>
ADITAMENTO
</option>

<option value="CONTRATAÇÃO"
{% if request.args.get("req")=="CONTRATAÇÃO" %}
selected
{% endif %}>
CONTRATAÇÃO
</option>

<option value="LIQUIDAÇÃO"
{% if request.args.get("req")=="LIQUIDAÇÃO" %}
selected
{% endif %}>
LIQUIDAÇÃO
</option>
</select>

<select id="filtroSecretaria" onchange="pesquisar()">
    <option value="">Secretaria (todas)</option>

    {% for s in secretarias %}
        {% if s %}
        <option
        value="{{s}}"
        {% if request.args.get("secretaria")==s %}
        selected
        {% endif %}>
        {{s}}
        </option>
        {% endif %}
    {% endfor %}
</select>

<select id="filtroSemana" onchange="pesquisar()">
    <option value="">Todas as semanas</option>

    {% for s in semanas %}
        <option
        value="{{s}}"
        {% if request.args.get("semana")==s|string %}
        selected
        {% endif %}>
        {{s}}
        </option>
    {% endfor %}
</select>

<select id="filtroAnalise" onchange="pesquisar()">
<option value="">Análise (todas)</option>

{% for a in analises %}
<option
    value="{{a}}"
    {% if request.args.get("analise")==a %}
    selected
    {% endif %}>
    {{a}}
</option>
{% endfor %}
</select>

</div>
<div style="overflow:auto;">

<table id="tbl">

<tr>
<th class="col-semana">Semana</th>
<th class="col-numero">Nº Req.</th>
<th class="col-secretaria">Secretaria</th>
<th class="col-tipo">Tipo</th>
<th class="col-valor">Valor</th>
<th class="col-status">Status</th>
<th class="col-natureza">Natureza</th>
<th class="col-item">Item</th>
<th class="col-desc">Item Desc</th>
<th class="col-req">Req</th>
<th class="col-fornecedor">Fornecedor</th>
<th class="col-edital">Edital</th>
<th class="col-contrato">Contrato</th>
<th class="col-analise">Análise</th>
<th class="col-oficio">Nº Ofício</th>
<th class="col-na">NA</th>
<th class="col-monitor">Monitor.</th>
<th class="col-oficio">Of. Resp.</th>
<th class="col-monitor">Monit. Resp.</th>
<th class="col-monitor">Acompanhamento?</th>
<th class="col-beneficio">Benefício</th>
<th class="col-apont">Apontamentos</th>
<th class="col-acao">Ação</th>

</tr>

{% for r in rows %}

<tr>
<td>{{r.semana_formatada}}</td>
<td>{{r.numero_ano}}</td>
<td>{{r.secretaria}}</td>
<td>{{r.tipo_documento}}</td>

<td class="valor">
R$ {{ "{:,.2f}".format(r.valor_requisicao or 0).replace(",", "X").replace(".", ",").replace("X",".") }}
</td>

<td>{{r.status_atual}}</td>
<td>{{r.natureza_despesa}}</td>
<td>{{r.item_despesa}}</td>
<td>{{r.item_despesa2}}</td>

<td>

<select
    id="req{{r.id}}"
    onchange="trocarTipo({{r.id}})">

    <option value=""
    {% if not r.req_tipo %}selected{% endif %}>
        -
    </option>

    <option value="ADITAMENTO"
    {% if r.req_tipo=='ADITAMENTO' %}selected{% endif %}>
        ADITAMENTO
    </option>

    <option value="CONTRATAÇÃO"
    {% if r.req_tipo=='CONTRATAÇÃO' %}selected{% endif %}>
        CONTRATAÇÃO
    </option>

    <option value="LIQUIDAÇÃO"
    {% if r.req_tipo=='LIQUIDAÇÃO' %}selected{% endif %}>
        LIQUIDAÇÃO
    </option>

</select>

</td>

<td>{{r.nome_fornecedor}}</td>

<td>{{r.edital}}</td>

<td>{{r.contrato}}</td>

<td>

<select
    id="analise{{r.id}}"
    onchange="aplicarCor(this)">

    <option value=""
    {% if not r.analise %}selected{% endif %}>
        -
    </option>

    <option value="AP"
    {% if r.analise=='AP' %}selected{% endif %}>
        AP - Auditada Preventivamente
    </option>

    <option value="AG"
    {% if r.analise=='AG' %}selected{% endif %}>
        AG - Aguardando envio
    </option>

    <option value="DI"
    {% if r.analise=='DI' %}selected{% endif %}>
        DI - Dispensável
    </option>

    <option value="AR"
    {% if r.analise=='AR' %}selected{% endif %}>
        AR - Deverá ser auditada
    </option>

</select>

</td>

<td>
<input
id="oficio{{r.id}}"
value="{{r.num_oficio or ''}}">
</td>

<td>
<input
id="na{{r.id}}"
value="{{r.na_gerada or ''}}">
</td>

<td>

<select id="monitor{{r.id}}">

<option value=""
{% if r.monitoramento is none %}
selected
{% endif %}>
-
</option>

<option value="1"
{% if r.monitoramento == True %}
selected
{% endif %}>
Sim
</option>

<option value="0"
{% if r.monitoramento == False %}
selected
{% endif %}>
Não
</option>

</select>

</td>

<td>
<input
id="oficioresp{{r.id}}"
value="{{r.oficio_resposta or ''}}">
</td>

<td>

<select id="monitorresp{{r.id}}">

<option value=""
{% if not r.monitoramento_resposta %}
selected
{% endif %}>
-
</option>

<option value="SIM"
{% if r.monitoramento_resposta=="SIM" %}
selected
{% endif %}>
Sim
</option>

<option value="PARCIALMENTE"
{% if r.monitoramento_resposta=="PARCIALMENTE" %}
selected
{% endif %}>
Parcialmente
</option>

<option value="NAO"
{% if r.monitoramento_resposta=="NAO" %}
selected
{% endif %}>
Não
</option>

</select>

</td>

<td>

<select id="acomp{{r.id}}">

<option value=""
{% if r.acompanhamento is none %}
selected
{% endif %}>
-
</option>

<option value="1"
{% if r.acompanhamento == True %}
selected
{% endif %}>
Sim
</option>

<option value="0"
{% if r.acompanhamento == False %}
selected
{% endif %}>
Não
</option>

</select>

</td>

<td>

<input
id="benef{{r.id}}"
type="number"
step="0.01"
value="{{r.beneficio_financeiro or ''}}">

</td>

<td>

<select
id="ap{{r.id}}"
multiple
size="5">

{% for a in apontamentos %}

{% if a.tipo == r.req_tipo %}

<option
value="{{a.id}}"
title="{{a.descricao}}"
{% if a.id in r.apontamentos %}
selected
{% endif %}
>
{{a.descricao}}
</option>

{% endif %}

{% endfor %}

</select>

</td>

<td>
    {% set url_pdf = gerar_url_pdf_requisicao_eng(r.numero_ano, r.secretaria) %}
    <div class="acoes-eng">
        <button
            type="button"
            class="acao-icone"
            onclick="salvar({{r.id}})"
            title="Salvar alterações">
            💾
        </button>

        <button
            type="button"
            class="acao-icone"
            onclick="excluir({{r.id}})"
            title="Excluir requisição">
            🗑️
        </button>

        {% if url_pdf %}
            <a href="{{ url_pdf }}"
               target="_blank"
               rel="noopener noreferrer"
               class="acao-icone acao-pdf"
               title="Abrir PDF da requisição">
                📄
            </a>
        {% endif %}
    </div>
</td>

</tr>

{% endfor %}

</table>
<div style="margin-top:20px;text-align:center;">

{% if pagina>1 %}

<a class="btn"
href="?pagina={{pagina-1}}
&busca={{request.args.get('busca','')}}
&req={{request.args.get('req','')}}
&secretaria={{request.args.get('secretaria','')}}
&semana={{request.args.get('semana','')}}
&analise={{request.args.get('analise','')}}">
◀ Anterior
</a>

{% endif %}

Página {{pagina}} de {{total_paginas}}

{% if pagina<total_paginas %}

<a class="btn"
href="?pagina={{pagina+1}}
&busca={{request.args.get('busca','')}}
&req={{request.args.get('req','')}}
&secretaria={{request.args.get('secretaria','')}}
&semana={{request.args.get('semana','')}}
&analise={{request.args.get('analise','')}}">
Próxima ▶
</a>

{% endif %}

</div>
</div>

</div>

<script>

const APONTAMENTOS = [

{% for a in apontamentos %}

{
    id: {{a.id}},
    tipo: {{a.tipo|tojson}},
    descricao: {{a.descricao|tojson}}
},
{% endfor %}
];
</script>

<script>

function trocarTipo(id){
    let tipo =
        document.getElementById("req"+id).value;

    let sel =
        document.getElementById("ap"+id);

    // guarda os já selecionados
    let selecionados = [];

    [...sel.options].forEach(o=>{
        if(o.selected)
            selecionados.push(o.value);
    });

    sel.innerHTML = "";

    APONTAMENTOS.forEach(function(a){

        if(a.tipo != tipo)
            return;

        let op = document.createElement("option");

        op.value = a.id;
        op.text = a.descricao;
        op.title = a.descricao;   // <-- adiciona isso

        if(selecionados.includes(String(a.id)))
            op.selected = true;
        sel.appendChild(op);
    });
}

function pesquisar(){
    let p = montarParametros();
    atualizarLinkExportacao(p);
    location.href = "/requisicoes_eng?" + p.toString();
}

function montarParametros(){
    let p = new URLSearchParams();

    p.set("req",
        document.getElementById("filtroReq").value);

    p.set("secretaria",
        document.getElementById("filtroSecretaria").value);

    p.set("semana",
        document.getElementById("filtroSemana").value);

    p.set("busca",
        document.getElementById("busca").value);

    p.set("analise",
        document.getElementById("filtroAnalise").value);

    return p;
}

function atualizarLinkExportacao(p){
    document.getElementById("btnExportar").href =
        "/requisicoes_eng/export?" + p.toString();
}

function salvar(id){
    let aps=[]

    document
    .querySelectorAll(
        "#ap"+id+" option:checked"
    )
    .forEach(
        x=>aps.push(x.value)
    )

    fetch(
        "/requisicoes_eng/salvar/"+id,
        {
            method:"POST",

            headers:{
                "Content-Type":
                "application/json"
            },

            body:JSON.stringify({

                req_tipo:
                document
                    .getElementById(
                        "req"+id
                    ).value,
                
                analise:
                document
                    .getElementById(
                        "analise"+id
                    ).value,

                num_oficio:
                    document
                    .getElementById(
                        "oficio"+id
                    ).value,

                na_gerada:
                    document
                    .getElementById(
                        "na"+id
                    ).value,

                monitoramento:
                    document
                    .getElementById(
                        "monitor"+id
                    ).value=="1",

                oficio_resposta:
                    document
                        .getElementById(
                            "oficioresp"+id
                        ).value,
                
                monitoramento_resposta:
                    document
                        .getElementById(
                            "monitorresp"+id
                        ).value,
                
                acompanhamento:
                    document
                        .getElementById(
                            "acomp"+id
                        ).value=="1",

                beneficio:
                    document
                    .getElementById(
                        "benef"+id
                    ).value,

                apontamentos:
                    aps
            })
        }
    )
    .then(r=>r.json())
    .then(r=>{
        if(r.ok){
            alert("Salvo")
        }
        else{
            alert("Erro")
        }
    })
}

function aplicarCor(sel){
    let tr = sel.closest("tr");
    
    tr.classList.remove(
        "auditada",
        "aguardando",
        "dispensavel",
        "auditar"
    );

    switch(sel.value){

        case "AP":
            tr.classList.add("auditada");
            break;

        case "AG":
            tr.classList.add("aguardando");
            break;

        case "DI":
            tr.classList.add("dispensavel");
            break;

        case "AR":
            tr.classList.add("auditar");
            break;
    }
}

function excluir(id){
    if(!confirm("Confirma exclusão?")) return;

    fetch("/requisicoes_eng/delete/" + id, {
        method: "POST"
    })
    .then(r => r.json())
    .then(r => {
        if(r.ok){
            alert("Excluído");
            location.reload();
        } else {
            alert("Erro ao excluir");
        }
    });

}
// AQUI NO FINAL
window.onload = function(){

    document
        .querySelectorAll("[id^='analise']")
        .forEach(aplicarCor);

    document
        .querySelectorAll("[id^='req']")
        .forEach(function(x){
            trocarTipo(
                x.id.replace("req","")
            );
        });
    atualizarLinkExportacao(
        montarParametros()
    );
}
</script>
"""

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            html
        ),
        rows=rows,
        apontamentos=apontamentos,
        semanas=semanas,
        analises=analises,
        secretarias=secretarias,
        pagina=pagina,
        total_paginas=total_paginas,
        request=request,
        user=session["user"],
        perfil=session["perfil"],
        gerar_url_pdf_requisicao_eng=gerar_url_pdf_requisicao_eng
    )

@app.route("/painel_reqs_engenharia")
def painel_reqs_engenharia():

    if "user" not in session:
        return redirect("/")

    con = get_db()
    cur = con.cursor()

    req_tipo = request.args.get("req_tipo", "TODOS")
    secretaria = request.args.get("secretaria", "TODAS")

    cur.execute("""
        SELECT DISTINCT req_tipo
        FROM requisicoes_eng
        WHERE req_tipo IS NOT NULL
        ORDER BY req_tipo
    """)
    tipos = [x["req_tipo"] for x in cur.fetchall()]

    cur.execute("""
        SELECT DISTINCT secretaria
        FROM requisicoes_eng
        WHERE secretaria IS NOT NULL
        ORDER BY secretaria
    """)
    secretarias = [x["secretaria"] for x in cur.fetchall()]

    where = "WHERE r.analise='AP'"
    params = []

    if req_tipo != "TODOS":
        where += " AND r.req_tipo=%s"
        params.append(req_tipo)

    if secretaria != "TODAS":
        where += " AND r.secretaria=%s"
        params.append(secretaria)

    filtro_graf = ""

    params_graf = []
    
    if req_tipo != "TODOS":
        filtro_graf += " AND req_tipo=%s"
        params_graf.append(req_tipo)
    
    if secretaria != "TODAS":
        filtro_graf += " AND secretaria=%s"
        params_graf.append(secretaria)

    sql = f"""
        SELECT
            COUNT(*) AS analisados,
            COALESCE(SUM(valor_requisicao),0) AS valor_analisado,
            COUNT(DISTINCT na_gerada) FILTER(WHERE TRIM(COALESCE(na_gerada,'')) <> '') AS notas,
            COALESCE(SUM(valor_requisicao) FILTER(WHERE TRIM(COALESCE(na_gerada,'')) <> ''),0) AS valor_notas,
            COUNT(*) FILTER(WHERE TRIM(COALESCE(na_gerada,'')) <> '') AS reqs_notas
        FROM (
            SELECT
                chave,
                MAX(valor_requisicao) AS valor_requisicao,
                MAX(na_gerada) AS na_gerada,
                MAX(req_tipo) AS req_tipo,
                MAX(secretaria) AS secretaria
            FROM requisicoes_eng
            WHERE analise='AP'
            GROUP BY chave
        ) r
        WHERE 1=1
        {"AND r.req_tipo=%s" if req_tipo != "TODOS" else ""}
        {"AND r.secretaria=%s" if secretaria != "TODAS" else ""}
    """

    cur.execute(sql, params)
    dados = cur.fetchone()

    cards = {
        "analisados": dados["analisados"] or 0,
        "valor_analisado": dados["valor_analisado"] or 0,
        "notas": dados["notas"] or 0,
        "valor_notas": dados["valor_notas"] or 0,
        "reqs_notas": dados["reqs_notas"] or 0,
        "apontamentos": 0
    }

    cur.execute(f"""
        SELECT COUNT(rel.id) AS apontamentos
        FROM req_eng_apontamentos_rel rel
        INNER JOIN requisicoes_eng r
            ON r.id = rel.requisicao_id
        {where}
    """, params)
    
    apont = cur.fetchone()
    
    cards["apontamentos"] = apont["apontamentos"] or 0    

    # ==========================
    # GRÁFICO ANALISADOS POR MÊS
    # ==========================
    
    cur.execute(f"""
    SELECT
        CASE
            WHEN semana BETWEEN 1 AND 4 THEN 'Jan'
            WHEN semana BETWEEN 5 AND 8 THEN 'Fev'
            WHEN semana BETWEEN 9 AND 13 THEN 'Mar'
            WHEN semana BETWEEN 14 AND 17 THEN 'Abr'
            WHEN semana BETWEEN 18 AND 22 THEN 'Mai'
            WHEN semana BETWEEN 23 AND 26 THEN 'Jun'
            WHEN semana BETWEEN 27 AND 30 THEN 'Jul'
            WHEN semana BETWEEN 31 AND 35 THEN 'Ago'
            WHEN semana BETWEEN 36 AND 39 THEN 'Set'
            WHEN semana BETWEEN 40 AND 44 THEN 'Out'
            WHEN semana BETWEEN 45 AND 48 THEN 'Nov'
            WHEN semana BETWEEN 49 AND 52 THEN 'Dez'
        END AS mes,
        COUNT(DISTINCT chave) AS qtd
    FROM requisicoes_eng
    WHERE analise='AP'
    AND EXTRACT(YEAR FROM data_criacao)=2026
    {filtro_graf}
    GROUP BY mes
    ORDER BY MIN(semana)
    """, params_graf)
    
    dados_mes = cur.fetchall()
    
    graf_mes_labels = [x["mes"] for x in dados_mes]
    graf_mes_valores = [x["qtd"] for x in dados_mes]
    
    
    
    # ==========================
    # ANALISADOS POR SECRETARIA
    # ==========================
    
    cur.execute(f"""
    SELECT
        secretaria,
        COUNT(DISTINCT chave) AS qtd
    FROM requisicoes_eng
    WHERE analise='AP'
    {filtro_graf}
    GROUP BY secretaria
    ORDER BY qtd DESC
    """, params_graf)
    
    dados_secretaria = cur.fetchall()
    
    secret_labels = [x["secretaria"] for x in dados_secretaria]
    secret_valores = [x["qtd"] for x in dados_secretaria]
    
    
    
    # ==========================
    # NOTAS POR SECRETARIA
    # ==========================
    
    cur.execute(f"""
    SELECT
        secretaria,
        COUNT(DISTINCT na_gerada) AS qtd
    FROM requisicoes_eng
    WHERE analise='AP'
    AND TRIM(COALESCE(na_gerada,'')) <> ''
    {filtro_graf}
    GROUP BY secretaria
    ORDER BY qtd DESC
    """, params_graf)
    
    dados_notas = cur.fetchall()
    
    notas_labels = [x["secretaria"] for x in dados_notas]
    notas_valores = [x["qtd"] for x in dados_notas]
    
    
    
    # ==========================
    # APONTAMENTOS POR DESCRIÇÃO
    # ==========================
    
    cur.execute(f"""
    SELECT
        a.descricao,
        COUNT(rel.id) AS qtd
    FROM req_eng_apontamentos_rel rel
    INNER JOIN req_eng_apontamentos a
    ON a.id = rel.apontamento_id
    INNER JOIN requisicoes_eng r
    ON r.id = rel.requisicao_id
    WHERE r.analise='AP'
    {filtro_graf.replace("req_tipo","r.req_tipo").replace("secretaria","r.secretaria")}
    GROUP BY a.descricao
    ORDER BY qtd DESC
    """, params_graf)
    
    dados_ap_desc = cur.fetchall()
    
    ap_desc_labels = [x["descricao"] for x in dados_ap_desc]
    ap_desc_valores = [x["qtd"] for x in dados_ap_desc]
    
    
    
    # ==========================
    # APONTAMENTOS POR SECRETARIA
    # ==========================
    
    cur.execute(f"""
    SELECT
        r.secretaria,
        COUNT(rel.id) AS qtd
    FROM req_eng_apontamentos_rel rel
    INNER JOIN requisicoes_eng r
    ON r.id = rel.requisicao_id
    WHERE r.analise='AP'
    {filtro_graf.replace("req_tipo","r.req_tipo").replace("secretaria","r.secretaria")}
    GROUP BY r.secretaria
    ORDER BY qtd DESC
    """, params_graf)
    
    dados_ap_sec = cur.fetchall()
    
    ap_sec_labels = [x["secretaria"] for x in dados_ap_sec]
    ap_sec_valores = [x["qtd"] for x in dados_ap_sec]
    
    
    
    # ==========================
    # TABELA FINAL
    # ==========================
    
    cur.execute("""
    SELECT
        COALESCE(x.secretaria,'TOTAL GERAL') AS secretaria,
        x.analisadas,
        x.valor_analisado,
        x.notas,
        x.valor_notas,
        COALESCE(a.apontamentos,0) AS apontamentos
    FROM (
    
        SELECT
            secretaria,
            COUNT(DISTINCT chave) AS analisadas,
            SUM(valor_requisicao) AS valor_analisado,
            COUNT(DISTINCT na_gerada)
                FILTER (
                    WHERE TRIM(COALESCE(na_gerada,'')) <> ''
                ) AS notas,
            SUM(valor_requisicao)
                FILTER (
                    WHERE TRIM(COALESCE(na_gerada,'')) <> ''
                ) AS valor_notas
        FROM requisicoes_eng
        WHERE analise='AP'
        GROUP BY GROUPING SETS (
            (secretaria),
            ()
        )
    
    ) x
    
    LEFT JOIN (
    
        SELECT
            secretaria,
            COUNT(rel.id) AS apontamentos
        FROM req_eng_apontamentos_rel rel
        INNER JOIN requisicoes_eng r
            ON r.id = rel.requisicao_id
        WHERE r.analise='AP'
        GROUP BY GROUPING SETS (
            (secretaria),
            ()
        )
    
    ) a
    ON (
        (x.secretaria = a.secretaria)
        OR (x.secretaria IS NULL AND a.secretaria IS NULL)
    )
    
    ORDER BY
        CASE WHEN x.secretaria IS NULL THEN 1 ELSE 0 END,
        x.secretaria;
    """)
    
    tabela_secretarias = cur.fetchall()
    
    con.close()

    html = """
<style>
.dashboard-cards {
    display:grid;
    grid-template-columns:repeat(6, 1fr);
    gap:20px;
    width:100%;
}

.dashboard-card {
    background:#ffffff;
    border:1px solid #d3e0f0;
    border-radius:16px;
    padding:20px;
    box-shadow:0 4px 12px rgba(0,0,0,0.08);
    min-height:170px;
    transition:0.2s;
}

.dashboard-card:hover {
    transform:translateY(-3px);
    box-shadow:0 8px 20px rgba(0,0,0,0.12);
}

.dashboard-icon {
    width:55px;
    height:55px;
    border-radius:50%;
    display:flex;
    align-items:center;
    justify-content:center;
    font-size:28px;
}

@media(max-width:1200px){
    .dashboard-cards{
        grid-template-columns:repeat(3,1fr);
    }
}

@media(max-width:768px){
    .dashboard-cards{
        grid-template-columns:repeat(1,1fr);
    }
}
.chart-box {
    background:#ffffff;
    border:1px solid #d3e0f0;
    border-radius:16px;
    padding:20px;
    margin-top:25px;
    box-shadow:0 4px 12px rgba(0,0,0,0.08);
}

.chart-box canvas {
    height:320px !important;
}

.chart-box.large canvas {
    height:450px !important;
}
</style>
<div class="container-fluid py-4">

<div class="card shadow-sm border-0 mb-4">
<div class="card-body text-center">

<h2 class="fw-bold mb-1">
<i class="bi bi-clipboard-data-fill text-primary"></i>
Painel Reqs. Engenharia
</h2>

<p class="text-muted mb-0">
Indicadores de análise das requisições de engenharia
</p>

</div>
</div>


<div class="card shadow-sm border-0 mb-4">
<div class="card-body">

<form method="GET" class="row justify-content-center g-3">

<div class="col-md-4">
<label class="fw-bold">
<i class="bi bi-diagram-3-fill"></i>
Tipo Requisição
</label>

<select name="req_tipo" class="form-select shadow-sm" onchange="this.form.submit()">

<option value="TODOS">
Todos
</option>

{% for t in tipos %}
<option value="{{t}}" {% if req_tipo==t %}selected{% endif %}>
{{t}}
</option>
{% endfor %}

</select>
</div>


<div class="col-md-4">
<label class="fw-bold">
<i class="bi bi-building-fill"></i>
Secretaria
</label>

<select name="secretaria" class="form-select shadow-sm" onchange="this.form.submit()">

<option value="TODAS">
Todas
</option>

{% for s in secretarias %}
<option value="{{s}}" {% if secretaria==s %}selected{% endif %}>
{{s}}
</option>
{% endfor %}

</select>
</div>

</form>

</div>
</div>
<div class="dashboard-cards">

<div class="dashboard-card">

<div class="rounded-circle bg-primary bg-opacity-10 p-3 d-inline-block">
<i class="bi bi-search text-primary fs-2"></i>
</div>

<h6 class="text-muted mt-3">
Analisados
</h6>

<h2 class="fw-bold">
{{cards.analisados}}
</h2>

</div>


<div class="dashboard-card">

<div class="rounded-circle bg-success bg-opacity-10 p-3 d-inline-block">
<i class="bi bi-currency-dollar text-success fs-2"></i>
</div>

<h6 class="text-muted mt-3">
Valor Analisado
</h6>

<h5 class="fw-bold">
R$ {{ "{:,.2f}".format(cards.valor_analisado).replace(",", "X").replace(".", ",").replace("X",".") }}
</h5>

</div>


<div class="dashboard-card">

<div class="rounded-circle bg-warning bg-opacity-10 p-3 d-inline-block">
<i class="bi bi-file-earmark-check-fill text-warning fs-2"></i>
</div>

<h6 class="text-muted mt-3">
Notas Auditoria
</h6>

<h2 class="fw-bold">
{{cards.notas}}
</h2>

</div>


<div class="dashboard-card">

<div class="rounded-circle bg-danger bg-opacity-10 p-3 d-inline-block">
<i class="bi bi-cash-stack text-danger fs-2"></i>
</div>

<h6 class="text-muted mt-3">
Valor Notas
</h6>

<h5 class="fw-bold">
R$ {{ "{:,.2f}".format(cards.valor_notas).replace(",", "X").replace(".", ",").replace("X",".") }}
</h5>

</div>


<div class="dashboard-card">

<div class="rounded-circle bg-info bg-opacity-10 p-3 d-inline-block">
<i class="bi bi-files text-info fs-2"></i>
</div>

<h6 class="text-muted mt-3">
Reqs com Nota
</h6>

<h2 class="fw-bold">
{{cards.reqs_notas}}
</h2>

</div>


<div class="dashboard-card">

<div class="rounded-circle bg-secondary bg-opacity-10 p-3 d-inline-block">
<i class="bi bi-exclamation-triangle-fill text-secondary fs-2"></i>
</div>

<h6 class="text-muted mt-3">
Apontamentos
</h6>

<h2 class="fw-bold">
{{cards.apontamentos}}
</h2>

</div>

</div>

<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-datalabels"></script>

<div class="chart-box">
<h3>
<i class="bi bi-graph-up"></i>
Analisados por mês
</h3>
<canvas id="grafMes"></canvas>
</div>


<div class="chart-box large">
<h3>Analisados por Secretaria</h3>
<canvas id="grafSecretaria"></canvas>
</div>


<div class="chart-box">
<h3>Notas Auditoria por Secretaria</h3>
<canvas id="grafNotas"></canvas>
</div>


<div class="chart-box">
<h3>Apontamentos por Descrição</h3>
<canvas id="grafApDesc"></canvas>
</div>


<div class="chart-box">
<h3>Apontamentos por Secretaria</h3>
<canvas id="grafApSec"></canvas>
</div>



<div class="card mt-4">

<h3>
Resumo por Secretaria
</h3>

<table width="100%">

<tr>
<th>Secretaria</th>
<th>Analisadas</th>
<th>Valor Analisado</th>
<th>Notas Auditoria</th>
<th>Valor Notas</th>
<th>Apontamentos</th>
</tr>


{% for t in tabela_secretarias %}

<tr>

<td>{{t.secretaria}}</td>

<td>{{t.analisadas}}</td>

<td>
R$ {{ "{:,.2f}".format(t.valor_analisado or 0) }}
</td>

<td>{{t.notas}}</td>

<td>
R$ {{ "{:,.2f}".format(t.valor_notas or 0) }}
</td>

<td>{{t.apontamentos}}</td>
</tr>

{% endfor %}

</table>

</div>



<script>
Chart.register(ChartDataLabels);

Chart.defaults.plugins.datalabels = {
    color:'#000',
    font:{
        size:11,
        weight:'bold'
    },
    formatter:(value)=>value
};

new Chart(
document.getElementById('grafMes'),
{
type:'line',
data:{
labels:{{graf_mes_labels|safe}},
datasets:[{
label:'Analisados',
data:{{graf_mes_valores|safe}},
borderWidth:3
}]
},
options:{
    responsive:true,
    maintainAspectRatio:false
}
});


new Chart(
document.getElementById('grafSecretaria'),
{
type:'bar',
data:{
labels:{{secret_labels|safe}},
datasets:[{
label:'Analisados',
data:{{secret_valores|safe}}
}]
},
options:{
responsive:true,
maintainAspectRatio:false,
indexAxis:'y'
}
});


new Chart(
document.getElementById('grafNotas'),
{
type:'bar',
data:{
labels:{{notas_labels|safe}},
datasets:[{
label:'Notas Auditoria',
data:{{notas_valores|safe}}
}]
},
options:{
responsive:true,
maintainAspectRatio:false
}
});


new Chart(
document.getElementById('grafApDesc'),
{
type:'bar',
data:{
labels:{{ap_desc_labels|safe}},
datasets:[{
label:'Quantidade',
data:{{ap_desc_valores|safe}}
}]
},
options:{
responsive:true,
maintainAspectRatio:false
}
});


new Chart(
document.getElementById('grafApSec'),
{
type:'bar',
data:{
labels:{{ap_sec_labels|safe}},
datasets:[{
label:'Quantidade',
data:{{ap_sec_valores|safe}}
}]
},
options:{
responsive:true,
maintainAspectRatio:false
}
});
</script>

"""

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            html
        ),
        cards=cards,
        tipos=tipos,
        secretarias=secretarias,
        req_tipo=req_tipo,
        secretaria=secretaria,
        user=session["user"],
        perfil=session["perfil"],
        graf_mes_labels=graf_mes_labels,
        graf_mes_valores=graf_mes_valores,
        secret_labels=secret_labels,
        secret_valores=secret_valores,
        notas_labels=notas_labels,
        notas_valores=notas_valores,
        ap_desc_labels=ap_desc_labels,
        ap_desc_valores=ap_desc_valores,
        ap_sec_labels=ap_sec_labels,
        ap_sec_valores=ap_sec_valores,
        tabela_secretarias=tabela_secretarias
    )

@app.route("/requisicoes_eng/export")
def requisicoes_eng_export():

    if "user" not in session:
        return redirect("/")

    import io
    from openpyxl import Workbook
    from flask import send_file

    req = request.args.get("req")
    secretaria = request.args.get("secretaria")
    semana = request.args.get("semana")
    busca = request.args.get("busca", "")
    analise = request.args.get("analise")

    con = get_db()
    cur = con.cursor()

    sql = """
        SELECT *
        FROM requisicoes_eng
        WHERE 1=1
    """

    params = []

    if req:
        if req == "-":
            sql += " AND (req_tipo IS NULL OR TRIM(req_tipo)='')"
        else:
            sql += " AND req_tipo=%s"
            params.append(req)

    if secretaria:
        sql += " AND secretaria=%s"
        params.append(secretaria)

    if semana:
        sql += " AND semana=%s"
        params.append(semana)

    if analise:
        sql += " AND analise=%s"
        params.append(analise)

    sql += """
        ORDER BY semana DESC,
                 id DESC
    """

    cur.execute(sql, params)
    rows = cur.fetchall()

    # apontamentos
    cur.execute("""
        SELECT
            r.requisicao_id,
            string_agg(
                a.descricao,
                ' | '
                ORDER BY a.id
            ) AS descricao
        FROM req_eng_apontamentos_rel r
        JOIN req_eng_apontamentos a
            ON a.id = r.apontamento_id
        GROUP BY r.requisicao_id
    """)

    mapa = {
        x["requisicao_id"]: x["descricao"]
        for x in cur.fetchall()
    }

    con.close()

    # descrição do código da análise
    analises = {
        "AP": "Auditada Preventivamente",
        "AG": "Aguardando envio da Planilha pela Sec. Ordenadora",
        "DI": "Dispensável de auditoria Req, poderá ser auditado processo",
        "AR": "Deverá ser auditada a requisição de compra, processo poderá ser oportunamente"
    }

    wb = Workbook()
    ws = wb.active
    ws.title = "Requisições"

    cabecalho = [
        "Semana",
        "Nº Req.",
        "Secretaria",
        "Tipo",
        "Valor",
        "Status",
        "Natureza",
        "Item",
        "Item Desc",
        "Req",
        "Fornecedor",
        "Edital",
        "Contrato",
        "Análise",
        "Nº Ofício",
        "NA",
        "Monitor.",
        "Benefício",
        "Apontamentos"
    ]

    ws.append(cabecalho)

    for r in rows:

        linha = [
            r["semana"],
            r["numero_ano"],
            r["secretaria"],
            r["tipo_documento"],
            r["valor_requisicao"],
            r["status_atual"],
            r["natureza_despesa"],
            r["item_despesa"],
            r["item_despesa2"],
            r["req_tipo"],
            r["nome_fornecedor"],
            r["edital"],
            r["contrato"],
            analises.get(r.get("analise"), ""),
            r["num_oficio"],
            r["na_gerada"],
            "Sim" if r["monitoramento"] else "Não",
            r["beneficio_financeiro"],
            mapa.get(r["id"], "")
        ]

        # filtro textual igual ao da tela
        if busca:
            texto = " ".join(
                str(x or "").lower()
                for x in linha
            )

            if busca.lower() not in texto:
                continue

        ws.append(linha)

    # largura automática aproximada
    for coluna in ws.columns:
        tamanho = max(
            len(str(c.value or ""))
            for c in coluna
        )
        ws.column_dimensions[
            coluna[0].column_letter
        ].width = min(tamanho + 2, 60)

    output = io.BytesIO()
    wb.save(output)
    output.seek(0)

    return send_file(
        output,
        download_name="requisicoes_eng.xlsx",
        as_attachment=True,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )

@app.route("/requisicoes_eng/delete/<int:id>", methods=["POST"])
def requisicoes_eng_delete(id):

    if "user" not in session:
        return {"ok": False}

    con = get_db()
    cur = con.cursor()

    # remove relacionamentos primeiro
    cur.execute("""
        DELETE FROM req_eng_apontamentos_rel
        WHERE requisicao_id = %s
    """, (id,))

    cur.execute("""
        DELETE FROM requisicoes_eng
        WHERE id = %s
    """, (id,))

    con.commit()
    con.close()

    return {"ok": True}

@app.route(
    "/requisicoes_eng/salvar/<int:id>",
    methods=["POST"]
)
def req_eng_salvar(id):

    if "user" not in session:
        return jsonify(ok=False)

    data=request.json

    con=get_db()
    cur=con.cursor()

    cur.execute("""
        UPDATE requisicoes_eng
        SET
            req_tipo=%s,
            analise=%s,
            num_oficio=%s,
            na_gerada=%s,
            monitoramento=%s,
            oficio_resposta=%s,
            monitoramento_resposta=%s,
            acompanhamento=%s,
            beneficio_financeiro=%s
        WHERE id=%s
    """,(
        data["req_tipo"],
        data["analise"],
        data["num_oficio"],
        data["na_gerada"],
        data["monitoramento"],
        data["oficio_resposta"],
        data["monitoramento_resposta"],
        data["acompanhamento"],
        data["beneficio"] or None,
        id
    ))

    cur.execute("""
        DELETE
        FROM req_eng_apontamentos_rel
        WHERE requisicao_id=%s
    """,(id,))

    for ap in data["apontamentos"]:

        cur.execute("""
            INSERT INTO
            req_eng_apontamentos_rel(
                requisicao_id,
                apontamento_id
            )
            VALUES(%s,%s)
        """,(id,ap))

    con.commit()
    con.close()

    return jsonify(ok=True)

@app.route('/recomendacoes', methods=['GET', 'POST'])
def recomendacoes_os():

    if 'user' not in session:
        return redirect('/')

    con = get_db()
    cur = con.cursor()

    # =========================================================
    # COLABORADOR LOGADO
    # =========================================================

    servidor_id = session.get("user_id")

    cur.execute("""
        SELECT id, nome
        FROM colaboradores
        WHERE id = %s
    """, (servidor_id,))

    colaborador = cur.fetchone()

    cur.execute("""
        SELECT
            id,
            nome
        FROM colaboradores
        WHERE nome IS NOT NULL
          AND TRIM(nome) <> ''
        ORDER BY nome
    """)
    
    colaboradores = cur.fetchall()

    if not colaborador:
        con.close()
        return "Colaborador não encontrado"

    # =========================================================
    # IDENTIFICAR O.S. SELECIONADA NAS LISTAS
    # =========================================================

    termo_os = request.args.get("os", "").strip()

    os_codigo = ""
    os_resumo = ""

    if termo_os:

        # O.S. da tabela principal liberada para monitoramento (monit = SIM)
        cur.execute("""
            SELECT
                codigo,
                COALESCE(resumo, '') AS resumo
            FROM os
            WHERE TRIM(codigo) = TRIM(%s)
              AND UPPER(TRIM(COALESCE(monit, ''))) = 'SIM'
            LIMIT 1
        """, (termo_os,))

        os_encontrada = cur.fetchone()

        if os_encontrada:
            os_codigo = os_encontrada["codigo"]
            os_resumo = os_encontrada["resumo"] or ""

        else:
            # Compatibilidade com O.S. que já possuem dados nesta área,
            # mesmo que não estejam com monit=SIM na tabela principal.
            cur.execute("""
                SELECT
                    x.os_codigo,
                    COALESCE(
                        NULLIF(MAX(x.resumo_recomendacao), ''),
                        MAX(o.resumo),
                        ''
                    ) AS resumo
                FROM (
                    SELECT
                        r.os_codigo,
                        MAX(r.resumo_os) AS resumo_recomendacao
                    FROM recomendacoes r
                    GROUP BY r.os_codigo

                    UNION ALL

                    SELECT
                        mc.os_codigo,
                        MAX(mc.resumo_os) AS resumo_recomendacao
                    FROM recomendacao_monitoramento_config mc
                    GROUP BY mc.os_codigo

                    UNION ALL

                    SELECT
                        rm.os_codigo,
                        NULL::text AS resumo_recomendacao
                    FROM recomendacao_monitoramentos rm
                    GROUP BY rm.os_codigo
                ) x
                LEFT JOIN os o
                    ON TRIM(o.codigo) = TRIM(x.os_codigo)
                WHERE TRIM(x.os_codigo) = TRIM(%s)
                GROUP BY x.os_codigo
                LIMIT 1
            """, (termo_os,))

            os_anterior = cur.fetchone()

            if os_anterior:
                os_codigo = os_anterior["os_codigo"]
                os_resumo = os_anterior["resumo"] or ""

    # =========================================================
    # O.S. JÁ CADASTRADAS NAS RECOMENDAÇÕES
    # =========================================================

    cur.execute("""
        SELECT
            x.os_codigo,
    
            COALESCE(
                NULLIF(MAX(x.resumo_recomendacao), ''),
                MAX(o.resumo),
                ''
            ) AS resumo,
    
            CASE
                WHEN x.os_codigo ~ '/[0-9]{4}$'
                THEN split_part(x.os_codigo, '/', 2)::int
                ELSE 0
            END AS ano
    
        FROM (
    
            /* O.S. com recomendações */
            SELECT
                r.os_codigo,
                MAX(r.resumo_os) AS resumo_recomendacao
            FROM recomendacoes r
            GROUP BY r.os_codigo
    
            UNION ALL
    
            /* O.S. que possuem somente monitoramento */
            SELECT
                mc.os_codigo,
                MAX(mc.resumo_os) AS resumo_recomendacao
            FROM recomendacao_monitoramento_config mc
            GROUP BY mc.os_codigo


            UNION ALL

            /* O.S. que possuem somente histórico de monitoramento */
            SELECT
                rm.os_codigo,
                NULL::text AS resumo_recomendacao
            FROM recomendacao_monitoramentos rm
            GROUP BY rm.os_codigo
    
        ) x
    
        LEFT JOIN os o
            ON o.codigo = x.os_codigo
    
        GROUP BY
            x.os_codigo,
            o.resumo
    
        ORDER BY
            ano DESC,
            x.os_codigo DESC
    """)
    
    os_cadastradas = cur.fetchall()

    # =========================================================
    # O.S. DA TABELA PRINCIPAL COM monit = SIM
    # Exibe somente as que ainda não possuem recomendações,
    # configuração ou histórico de monitoramento nesta área.
    # =========================================================

    cur.execute("""
        SELECT
            o.codigo,
            COALESCE(o.resumo, '') AS resumo
        FROM os o
        WHERE o.codigo IS NOT NULL
          AND TRIM(o.codigo) <> ''
          AND UPPER(TRIM(COALESCE(o.monit, ''))) = 'SIM'

          AND NOT EXISTS (
              SELECT 1
              FROM recomendacoes r
              WHERE TRIM(r.os_codigo) = TRIM(o.codigo)
          )

          AND NOT EXISTS (
              SELECT 1
              FROM recomendacao_monitoramento_config mc
              WHERE TRIM(mc.os_codigo) = TRIM(o.codigo)
          )

          AND NOT EXISTS (
              SELECT 1
              FROM recomendacao_monitoramentos rm
              WHERE TRIM(rm.os_codigo) = TRIM(o.codigo)
          )

        ORDER BY
            CASE
                WHEN o.codigo ~ '/[0-9]{4}$'
                THEN split_part(o.codigo, '/', 2)::int
                ELSE 0
            END DESC,
            o.codigo DESC
    """)

    os_disponiveis = cur.fetchall()

    # =========================================================
    # POST
    # =========================================================

    if request.method == 'POST':

        os_codigo = request.form.get("os_codigo", "").strip()
        os_resumo = request.form.get("os_resumo", "").strip()

        if not os_codigo:
            con.close()
            return "Selecione uma O.S. válida."

        # Só permite O.S. liberada na tabela principal (monit=SIM)
        # ou O.S. que já possui recomendações/monitoramento nesta área.
        cur.execute("""
            SELECT
                (
                    EXISTS (
                        SELECT 1
                        FROM os
                        WHERE TRIM(codigo) = TRIM(%s)
                          AND UPPER(TRIM(COALESCE(monit, ''))) = 'SIM'
                    )
                    OR EXISTS (
                        SELECT 1
                        FROM recomendacoes
                        WHERE TRIM(os_codigo) = TRIM(%s)
                    )
                    OR EXISTS (
                        SELECT 1
                        FROM recomendacao_monitoramento_config
                        WHERE TRIM(os_codigo) = TRIM(%s)
                    )
                    OR EXISTS (
                        SELECT 1
                        FROM recomendacao_monitoramentos
                        WHERE TRIM(os_codigo) = TRIM(%s)
                    )
                ) AS os_permitida
        """, (os_codigo, os_codigo, os_codigo, os_codigo))

        validacao_os = cur.fetchone()

        if not validacao_os or not validacao_os["os_permitida"]:
            con.close()
            return "Esta O.S. não está habilitada para recomendações. Selecione uma O.S. das listas disponíveis."

        cur.execute("""
            SELECT resumo
            FROM os
            WHERE TRIM(codigo) = TRIM(%s)
            LIMIT 1
        """, (os_codigo,))

        os_db = cur.fetchone()

        if os_db and os_db["resumo"]:
            os_resumo = os_db["resumo"]

        acao = request.form.get("acao")

        # =====================================================
        # EXCLUIR TODOS OS DADOS DA O.S.
        # =====================================================

        if acao == "excluir_monitoramento_os":

            # -------------------------------------------------
            # Apagar todos os monitoramentos
            # -------------------------------------------------

            cur.execute("""
                DELETE FROM recomendacao_monitoramentos
                WHERE os_codigo = %s
            """, (os_codigo,))

            # -------------------------------------------------
            # Apagar configuração de monitoramento
            # -------------------------------------------------

            cur.execute("""
                DELETE FROM recomendacao_monitoramento_config
                WHERE os_codigo = %s
            """, (os_codigo,))

            # -------------------------------------------------
            # Apagar todas as recomendações
            # -------------------------------------------------

            cur.execute("""
                DELETE FROM recomendacoes
                WHERE os_codigo = %s
            """, (os_codigo,))

            con.commit()
            con.close()

            return redirect("/recomendacoes")

        # =====================================================
        # SALVAR RECOMENDAÇÕES
        # =====================================================

        if acao == "salvar_recomendacoes":

            ids = request.form.getlist("rec_id[]")
            descricoes = request.form.getlist("recomendacao[]")
            prioridades = request.form.getlist("prioridade[]")
            status = request.form.getlist("status[]")

            # -------------------------------------------------
            # Atualizar recomendações existentes
            # -------------------------------------------------

            for rec_id, descricao, prioridade, st in zip(
                ids,
                descricoes,
                prioridades,
                status
            ):
            
                descricao = descricao.strip()
            
                if not descricao:
                    continue
            
                secretarias = request.form.getlist(
                    f"secretaria[{rec_id}][]"
                )
            
                secretaria = ", ".join(secretarias)
                
                cur.execute("""
                    UPDATE recomendacoes
                    SET
                        resumo_os = %s,
                        descricao = %s,
                        prioridade = %s,
                        status = %s,
                        secretaria = %s,
                        atualizado_em = NOW()
                    WHERE id = %s
                      AND os_codigo = %s
                """, (
                    os_resumo,
                    descricao,
                    prioridade,
                    st,
                    secretaria,
                    rec_id,
                    os_codigo
                ))

            # -------------------------------------------------
            # Novas recomendações
            # -------------------------------------------------

            novas_descricoes = request.form.getlist(
                "nova_recomendacao[]"
            )

            novas_prioridades = request.form.getlist(
                "nova_prioridade[]"
            )

            novos_status = request.form.getlist(
                "novo_status[]"
            )

            for i, (descricao, prioridade, st) in enumerate(
                zip(
                    novas_descricoes,
                    novas_prioridades,
                    novos_status
                )
            ):
            
                descricao = descricao.strip()
            
                if not descricao:
                    continue
            
                secretarias = request.form.getlist(
                    f"nova_secretaria[{i}][]"
                )
            
                secretaria = ", ".join(secretarias)
                    
                cur.execute("""
                    INSERT INTO recomendacoes (
                        os_codigo,
                        resumo_os,
                        descricao,
                        prioridade,
                        status,
                        secretaria
                    )
                    VALUES (%s,%s,%s,%s,%s,%s)
                """, (
                    os_codigo,
                    os_resumo,
                    descricao,
                    prioridade,
                    st,
                    secretaria
                ))

            # -------------------------------------------------
            # CONFIGURAÇÃO DE MONITORAMENTO DA O.S
            # -------------------------------------------------

            prazo = request.form.get(
                "prazo_monitoramento"
            ) or None
            
            coordenadores = request.form.getlist(
                "coordenador_monitoramento[]"
            )
            
            coordenador = ", ".join(coordenadores)
            
            cur.execute("""
                INSERT INTO recomendacao_monitoramento_config (
                    os_codigo,
                    resumo_os,
                    prazo_monitoramento,
                    coordenador,
                    atualizado_por,
                    atualizado_em
                )
                VALUES (%s,%s,%s,%s,%s,NOW())
            
                ON CONFLICT (os_codigo)
                DO UPDATE SET
                    resumo_os = EXCLUDED.resumo_os,
                    prazo_monitoramento = EXCLUDED.prazo_monitoramento,
                    coordenador = EXCLUDED.coordenador,
                    atualizado_por = EXCLUDED.atualizado_por,
                    atualizado_em = NOW()
            """, (
                os_codigo,
                os_resumo,
                prazo,
                coordenador,
                servidor_id
            ))

            con.commit()
            con.close()

            return redirect(
                f"/recomendacoes?os={quote(os_codigo)}"
            )

        # =====================================================
        # EXCLUIR UM MONITORAMENTO
        # =====================================================

        elif acao == "excluir_monitoramento":

            monitoramento_id = request.form.get(
                "monitoramento_id"
            )

            if monitoramento_id:

                cur.execute("""
                    DELETE FROM recomendacao_monitoramentos
                    WHERE id = %s
                      AND os_codigo = %s
                """, (
                    monitoramento_id,
                    os_codigo
                ))

            con.commit()
            con.close()

            return redirect(
                f"/recomendacoes?os={quote(os_codigo)}"
            )

        # =====================================================
        # EXCLUIR RECOMENDAÇÃO
        # =====================================================

        elif acao == "excluir_recomendacao":

            rec_id = request.form.get("rec_id")

            if rec_id:

                cur.execute("""
                    DELETE FROM recomendacoes
                    WHERE id = %s
                      AND os_codigo = %s
                """, (
                    rec_id,
                    os_codigo
                ))

            con.commit()
            con.close()

            return redirect(
                f"/recomendacoes?os={quote(os_codigo)}"
            )

        # =====================================================
        # REGISTRAR MONITORAMENTO
        # =====================================================

        elif acao == "registrar_monitoramento":

            data_monitoramento = request.form.get(
                "data_monitoramento"
            )

            observacao = request.form.get(
                "observacao_monitoramento"
            )

            if not data_monitoramento:

                con.close()

                return "Informe a data do monitoramento."

            cur.execute("""
                INSERT INTO recomendacao_monitoramentos (
                    os_codigo,
                    data_monitoramento,
                    observacao,
                    servidor_id
                )
                VALUES (%s,%s,%s,%s)
            """, (
                os_codigo,
                data_monitoramento,
                observacao,
                servidor_id
            ))

            con.commit()
            con.close()

            return redirect(
                f"/recomendacoes?os={quote(os_codigo)}"
            )

    # =========================================================
    # CARREGAR RECOMENDAÇÕES
    # =========================================================

    recomendacoes = []

    if os_codigo:

        cur.execute("""
            SELECT
                id,
                os_codigo,
                descricao,
                prioridade,
                status,
                secretaria,
                criado_em,
                atualizado_em
            FROM recomendacoes
            WHERE TRIM(os_codigo) = TRIM(%s)
            ORDER BY id
        """, (os_codigo,))

        recomendacoes = cur.fetchall()

    # =========================================================
    # CONFIGURAÇÃO DE MONITORAMENTO
    # =========================================================

    monitoramento = None

    if os_codigo:

        cur.execute("""
            SELECT
                prazo_monitoramento,
                coordenador,
                resumo_os
            FROM recomendacao_monitoramento_config
            WHERE TRIM(os_codigo) = TRIM(%s)
        """, (os_codigo,))

        monitoramento = cur.fetchone()

    # =========================================================
    # HISTÓRICO DE MONITORAMENTOS
    # =========================================================

    monitoramentos = []

    if os_codigo:

        cur.execute("""
            SELECT
                rm.id,
                rm.data_monitoramento,
                rm.observacao,
                rm.criado_em,
                c.nome AS colaborador
            FROM recomendacao_monitoramentos rm

            LEFT JOIN colaboradores c
                ON c.id = rm.servidor_id

            WHERE rm.os_codigo = %s

            ORDER BY
                rm.data_monitoramento DESC,
                rm.id DESC
        """, (os_codigo,))

        monitoramentos = cur.fetchall()

    # =========================================================
    # PROGRESSO
    # =========================================================

    total = len(recomendacoes)

    implementadas = len([
        r for r in recomendacoes
        if r["status"] == "IMPLEMENTADA"
    ])
    
    em_andamento = len([
        r for r in recomendacoes
        if r["status"] == "EM ANDAMENTO"
    ])
    
    nao_implementadas = len([
        r for r in recomendacoes
        if r["status"] == "NÃO IMPLEMENTADA"
    ])
    
    canceladas = len([
        r for r in recomendacoes
        if r["status"] == "CANCELADA"
    ])
    
    percentual = 0
    
    if total > 0:
        percentual = int(
            ((implementadas + em_andamento) / total) * 100
        )

    con.close()

    # =========================================================
    # HTML
    # =========================================================

    html = """
<style>

.card {
    background:#fff;
    border-radius:16px;
    padding:20px;
    margin-bottom:18px;
    box-shadow:0 6px 18px rgba(0,0,0,.07);
    border:1px solid #eef2f7;
}

.titulo {
    font-size:24px;
    font-weight:700;
    color:#1f2937;
}

.subtitulo {
    color:#6b7280;
    margin-top:4px;
}

.btn {
    background:#2563eb;
    color:#fff;
    border:none;
    padding:10px 16px;
    border-radius:9px;
    cursor:pointer;
    font-weight:600;
}

.btn:hover {
    background:#1d4ed8;
}

.btn-danger {
    background:#dc2626;
}

.btn-danger:hover {
    background:#b91c1c;
}

.btn-monitor {
    background:#7c3aed;
}

.btn-monitor:hover {
    background:#6d28d9;
}

.btn-secondary {
    background:#64748b;
}

input,
textarea,
select {
    width:100%;
    box-sizing:border-box;
    padding:10px;
    border:1px solid #d1d5db;
    border-radius:8px;
    margin-top:5px;
}

.rec {
    display:grid;
    grid-template-columns:40px 1fr 140px 150px 220px 45px;
    gap:10px;
    align-items:center;
    padding:12px;
    margin-top:10px;
    border-radius:10px;
    border-left:6px solid #dc2626;
    background:#fee2e2;
}

.rec-atendido {
    background:#dcfce7;
    border-left-color:#16a34a;
}

.rec-parcial {
    background:#fef9c3;
    border-left-color:#ca8a04;
}

.rec-nao {
    background:#fee2e2;
    border-left-color:#dc2626;
}

.rec-cancelada {
    background:#e5e7eb;
    border-left-color:#6b7280;
}

.prioridade {
    font-weight:700;
    text-align:center;
    padding:8px;
    border-radius:8px;
}

.prio-baixo {
    background:#dcfce7;
    color:#166534;
}

.prio-medio {
    background:#fef9c3;
    color:#854d0e;
}

.prio-alto {
    background:#fed7aa;
    color:#9a3412;
}

.prio-extremo {
    background:#111827;
    color:#fff;
}

.status-badge {
    font-weight:700;
    text-align:center;
    padding:8px;
    border-radius:8px;
}

.progress-box {
    background:#e5e7eb;
    border-radius:15px;
    height:28px;
    overflow:hidden;
    margin-top:10px;
}

.progress-bar {
    height:100%;
    background:#16a34a;
    color:white;
    font-weight:700;
    display:flex;
    align-items:center;
    justify-content:center;
}

.monitor-grid {
    display:grid;
    grid-template-columns:1fr 1fr;
    gap:15px;
}

.monitor-history {
    margin-top:15px;
}

.monitor-item {
    border-left:5px solid #7c3aed;
    background:#f5f3ff;
    padding:14px;
    border-radius:8px;
    margin-top:10px;
}

.modal {
    display:none;
    position:fixed;
    inset:0;
    background:rgba(0,0,0,.45);
    z-index:9999;
    align-items:center;
    justify-content:center;
}

.modal-content {
    background:white;
    width:min(600px,90%);
    border-radius:16px;
    padding:22px;
    box-shadow:0 15px 40px rgba(0,0,0,.25);
}

.rec-id-badge {
    display:inline-block;
    font-size:11px;
    font-weight:700;
    color:#475569;
    background:#f1f5f9;
    border:1px solid #cbd5e1;
    border-radius:6px;
    padding:3px 7px;
    margin-bottom:4px;
}
</style>


<!-- ===================================================== -->
<!-- CABEÇALHO / SELEÇÃO DA O.S. -->
<!-- ===================================================== -->

<div class="card">

    <div style="
        display:flex;
        justify-content:space-between;
        align-items:flex-start;
        gap:15px;
    ">

        <div>

            <div class="titulo">
                📋 Recomendações de Auditoria
            </div>

            <div class="subtitulo">
                Informe a O.S para consultar ou registrar as recomendações.
            </div>

        </div>

        <script>
        function selecionarOS(select) {
        
            const valor = select.value;
        
            if (!valor) {
                return;
            }
        
            window.location.href =
                "/recomendacoes?os=" +
                encodeURIComponent(valor);
        }
        </script>

        {% if os_codigo %}

        <form
            method="post"
            style="margin:0;"
            onsubmit="return confirmarExcluirOS();"
        >

            <input
                type="hidden"
                name="os_codigo"
                value="{{ os_codigo }}"
            >

            <input
                type="hidden"
                name="acao"
                value="excluir_monitoramento_os"
            >

            <button
                type="submit"
                class="btn btn-danger"
                title="Excluir todos os dados desta O.S"
            >
                🗑 Zerar O.S.
            </button>

        </form>

        {% endif %}

    </div>


    <form
        method="get"
        style="margin-top:15px;"
    >

        <div style="margin-bottom:15px;">

            <label>
                <b>O.S. que já possuem recomendações ou monitoramento</b>
            </label>

            <select
                id="osCadastrada"
                onchange="selecionarOS(this)"
            >
                <option value="">
                    Selecione uma O.S. já utilizada...
                </option>

                {% for o in os_cadastradas %}
                <option
                    value="{{ o.os_codigo }}"
                    {% if o.os_codigo == os_codigo %}selected{% endif %}
                >
                    {{ o.os_codigo }}
                    {% if o.resumo %}
                        — {{ o.resumo }}
                    {% endif %}
                </option>
                {% endfor %}
            </select>

        </div>

        <div style="margin-bottom:15px;">

            <label>
                <b>O.S. cadastradas no sistema com Monitoramento = SIM</b>
            </label>

            <select
                id="osDisponivel"
                onchange="selecionarOS(this)"
            >
                <option value="">
                    Selecione uma O.S. disponível...
                </option>

                {% for o in os_disponiveis %}
                <option
                    value="{{ o.codigo }}"
                    {% if o.codigo == os_codigo %}selected{% endif %}
                >
                    {{ o.codigo }}
                    {% if o.resumo %}
                        — {{ o.resumo }}
                    {% endif %}
                </option>
                {% endfor %}
            </select>

            <div style="
                margin-top:6px;
                font-size:12px;
                color:#64748b;
            ">
                Exibe somente O.S. da tabela principal com o campo
                <b>monit = SIM</b> que ainda não possuem recomendações
                ou monitoramentos nesta área.
            </div>

        </div>
        </div>
    </form>
</div>

{% if os_codigo %}

<!-- ===================================================== -->
<!-- FORMULÁRIO PRINCIPAL -->
<!-- SOMENTE RECOMENDAÇÕES + PRAZO -->
<!-- ===================================================== -->

<form method="post">
    <div style="margin-top:15px;">

        <label for="resumoOS">
            <b>Resumo da O.S</b>
        </label>
    
        <input
            type="text"
            id="resumoOS"
            name="os_resumo"
            value="{{ os_resumo }}"
            placeholder="Nome / descrição da O.S"
        >
    
        {% if os_resumo %}
    
        <div style="
            margin-top:6px;
            font-size:12px;
            color:#16a34a;
        ">
            ✓ Resumo carregado automaticamente.
        </div>
    
        {% else %}
    
        <div style="
            margin-top:6px;
            font-size:12px;
            color:#64748b;
        ">
            Esta O.S. não possui resumo cadastrado. Preencha o resumo para identificar as recomendações.
        </div>
    
        {% endif %}
    
    </div>
    
    <div style="margin-top:15px;">
        <label for="coordenadorMonitoramento">
            <b>Coordenador do Monitoramento</b>
        </label>
        {% set coordenadores_selecionados = [] %}
    
        {% if monitoramento and monitoramento.coordenador %}
            {% set coordenadores_selecionados = monitoramento.coordenador.split(',') | map('trim') | list %}
        {% endif %}
    
        <select
            id="coordenadorMonitoramento"
            name="coordenador_monitoramento[]"
            multiple
            size="5"
        >
    
            {% for c in colaboradores %}
    
            <option
                value="{{ c.nome }}"
                {% if c.nome in coordenadores_selecionados %}
                    selected
                {% endif %}
            >
                {{ c.nome }}
            </option>
    
            {% endfor %}
    
        </select>
    
        <div style="
            margin-top:6px;
            font-size:12px;
            color:#64748b;
        ">
            Selecione um ou mais coordenadores responsáveis pelo monitoramento.
        </div>
    </div>

    <input
        type="hidden"
        name="os_codigo"
        value="{{ os_codigo }}"
    >

    <input
        type="hidden"
        name="acao"
        value="salvar_recomendacoes"
    >


    <!-- ================================================= -->
    <!-- RECOMENDAÇÕES -->
    <!-- ================================================= -->

    <div class="card">

        <div style="
            display:flex;
            justify-content:space-between;
            align-items:center;
        ">

            <div>

                <div class="titulo">
                    📝 Recomendações
                </div>

                <div class="subtitulo">

                    <b>
                        O.S {{ os_codigo }}
                    </b>

                    {% if os_resumo %}
                        — {{ os_resumo }}
                    {% endif %}

                </div>

            </div>


            <button
                type="button"
                class="btn"
                onclick="adicionarRecomendacao()"
            >
                ➕ Nova recomendação
            </button>

        </div>


        <div style="margin-top:20px;">

            <b>
                📊 Progresso das recomendações: Total: {{ total }}
            </b>

            <div style="margin-top:8px;">

                {{ implementadas }} implementadas |
                {{ em_andamento }} em andamento |
                {{ nao_implementadas }} não implementadas |
                {{ canceladas }} canceladas

            </div>


            <div class="progress-box">

                <div
                    class="progress-bar"
                    style="width:{{ percentual }}%"
                >
                    {{ percentual }}%
                </div>

            </div>

        </div>


        <div id="recomendacoes">

            {% for r in recomendacoes %}

            <div
                class="rec
                {% if r.status == 'IMPLEMENTADA' %}
                    rec-atendido
                {% elif r.status == 'EM ANDAMENTO' %}
                    rec-parcial
                {% elif r.status == 'CANCELADA' %}
                    rec-cancelada
                {% else %}
                    rec-nao
                {% endif %}"
            >
            
                <div
                    class="icone-status"
                    style="font-size:22px;"
                >
            
                    {% if r.status == 'IMPLEMENTADA' %}
                        ✔
                    {% elif r.status == 'EM ANDAMENTO' %}
                        ◐
                    {% elif r.status == 'CANCELADA' %}
                        −
                    {% else %}
                        ✖
                    {% endif %}
            
                </div>
            
            
                <div>
            
                    <input
                        type="hidden"
                        name="rec_id[]"
                        value="{{ r.id }}"
                    >

                    <span class="rec-id-badge">ID {{ r.id }}</span>
            
                    <textarea
                        name="recomendacao[]"
                        rows="2"
                    >{{ r.descricao }}</textarea>
            
                </div>
            
            
                <div>
            
                    <label>
                        <b>Prioridade</b>
                    </label>
            
                    <select
                        name="prioridade[]"
                        onchange="atualizarLinha(this); atualizarPrioridade(this)"
                        class="prioridade"
                    >
            
                        <option
                            value="BAIXO"
                            {% if r.prioridade == 'BAIXO' %}selected{% endif %}
                        >
                            Baixo
                        </option>
            
                        <option
                            value="MÉDIO"
                            {% if r.prioridade == 'MÉDIO' %}selected{% endif %}
                        >
                            Médio
                        </option>
            
                        <option
                            value="ALTO"
                            {% if r.prioridade == 'ALTO' %}selected{% endif %}
                        >
                            Alto
                        </option>
            
                        <option
                            value="EXTREMO"
                            {% if r.prioridade == 'EXTREMO' %}selected{% endif %}
                        >
                            Extremo
                        </option>
            
                    </select>
            
                </div>
            
            
                <div>
            
                    <label>
                        <b>Status</b>
                    </label>
            
                    <select
                        name="status[]"
                        onchange="atualizarLinha(this)"
                    >
            
                        <option
                            value="NÃO IMPLEMENTADA"
                            {% if r.status == 'NÃO IMPLEMENTADA' %}selected{% endif %}
                        >
                            Não Implementada
                        </option>
            
                        <option
                            value="EM ANDAMENTO"
                            {% if r.status == 'EM ANDAMENTO' %}selected{% endif %}
                        >
                            Em andamento
                        </option>
            
                        <option
                            value="IMPLEMENTADA"
                            {% if r.status == 'IMPLEMENTADA' %}selected{% endif %}
                        >
                            Implementada
                        </option>
            
                        <option
                            value="CANCELADA"
                            {% if r.status == 'CANCELADA' %}selected{% endif %}
                        >
                            Cancelada
                        </option>
            
                    </select>
            
                </div>
            
            
                <div>
            
                    <label>
                        <b>Secretaria</b>
                    </label>
            
                    {% set secretarias_selecionadas =
                        (r.secretaria or '').split(',')
                        | map('trim')
                        | list
                    %}
            
                    <select
                        name="secretaria[{{ r.id }}][]"
                        multiple
                        size="5"
                    >
            
                        <option value="CM"
                            {% if 'CM' in secretarias_selecionadas %}selected{% endif %}
                        >
                            CM
                        </option>
            
                        <option value="SEGOV"
                            {% if 'SEGOV' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SEGOV
                        </option>
            
                        <option value="SMGAS"
                            {% if 'SMGAS' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMGAS
                        </option>
            
                        <option value="PGM"
                            {% if 'PGM' in secretarias_selecionadas %}selected{% endif %}
                        >
                            PGM
                        </option>
            
                        <option value="SMA"
                            {% if 'SMA' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMA
                        </option>
            
                        <option value="SMF"
                            {% if 'SMF' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMF
                        </option>
            
                        <option value="SME"
                            {% if 'SME' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SME
                        </option>
            
                        <option value="SMCT"
                            {% if 'SMCT' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMCT
                        </option>
            
                        <option value="SMS"
                            {% if 'SMS' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMS
                        </option>
            
                        <option value="SEDES"
                            {% if 'SEDES' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SEDES
                        </option>
            
                        <option value="SMAGRO"
                            {% if 'SMAGRO' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMAGRO
                        </option>
            
                        <option value="SEINFRA"
                            {% if 'SEINFRA' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SEINFRA
                        </option>
            
                        <option value="SETTRAN"
                            {% if 'SETTRAN' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SETTRAN
                        </option>
            
                        <option value="DMAE"
                            {% if 'DMAE' in secretarias_selecionadas %}selected{% endif %}
                        >
                            DMAE
                        </option>
            
                        <option value="IPREMU"
                            {% if 'IPREMU' in secretarias_selecionadas %}selected{% endif %}
                        >
                            IPREMU
                        </option>
            
                        <option value="FUTEL"
                            {% if 'FUTEL' in secretarias_selecionadas %}selected{% endif %}
                        >
                            FUTEL
                        </option>
            
                        <option value="FERUB"
                            {% if 'FERUB' in secretarias_selecionadas %}selected{% endif %}
                        >
                            FERUB
                        </option>
            
                        <option value="EMAM"
                            {% if 'EMAM' in secretarias_selecionadas %}selected{% endif %}
                        >
                            EMAM
                        </option>
            
                        <option value="CGM"
                            {% if 'CGM' in secretarias_selecionadas %}selected{% endif %}
                        >
                            CGM
                        </option>
            
                        <option value="SESURB"
                            {% if 'SESURB' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SESURB
                        </option>
            
                        <option value="SMH"
                            {% if 'SMH' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMH
                        </option>
            
                        <option value="SEJUV"
                            {% if 'SEJUV' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SEJUV
                        </option>
            
                        <option value="SECOM"
                            {% if 'SECOM' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SECOM
                        </option>
            
                        <option value="SEDEI"
                            {% if 'SEDEI' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SEDEI
                        </option>
            
                        <option value="SMGE"
                            {% if 'SMGE' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SMGE
                        </option>
            
                        <option value="SEPLAN"
                            {% if 'SEPLAN' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SEPLAN
                        </option>
            
                        <option value="SSEG"
                            {% if 'SSEG' in secretarias_selecionadas %}selected{% endif %}
                        >
                            SSEG
                        </option>
            
                        <option value="ARESAN"
                            {% if 'ARESAN' in secretarias_selecionadas %}selected{% endif %}
                        >
                            ARESAN
                        </option>
            
                        <option value="EXTERNO"
                            {% if 'EXTERNO' in secretarias_selecionadas %}selected{% endif %}
                        >
                            EXTERNO
                        </option>
            
                        <option value="OUTROS"
                            {% if 'OUTROS' in secretarias_selecionadas %}selected{% endif %}
                        >
                            OUTROS
                        </option>
            
                    </select>
            
                </div>
            
            
                <div>
            
                    <button
                        type="button"
                        class="btn btn-danger"
                        onclick="excluirRecomendacao(this, {{ r.id }})"
                        title="Excluir recomendação"
                    >
                        🗑
                    </button>
            
                </div>
            
            </div>
            
            {% endfor %}

        </div>

    </div>


    <!-- ================================================= -->
    <!-- MONITORAMENTO -->
    <!-- ================================================= -->

    <div class="card">

        <div class="titulo">
            📅 Monitoramento
        </div>


        <div
            class="monitor-grid"
            style="margin-top:15px;"
        >

            <div>

                <label>
                    <b>Prazo Monitoramento</b>
                </label>

                <input
                    type="date"
                    name="prazo_monitoramento"
                    value="{% if monitoramento %}{{ monitoramento.prazo_monitoramento or '' }}{% endif %}"
                >

            </div>

        </div>


        <div style="
            display:flex;
            gap:10px;
            margin-top:20px;
            flex-wrap:wrap;
        ">

            <button
                type="button"
                class="btn btn-monitor"
                onclick="abrirMonitoramento()"
            >
                ＋ Registrar Monitoramento
            </button>


            <button
                type="button"
                class="btn btn-secondary"
                onclick="abrirHistorico()"
            >
                📜 Ver monitoramentos registrados
            </button>

        </div>

    </div>


    <!-- ================================================= -->
    <!-- SALVAR -->
    <!-- ================================================= -->

    <div style="
        display:flex;
        justify-content:flex-end;
        margin-bottom:30px;
    ">

        <button
            type="submit"
            class="btn"
        >
            💾 Salvar alterações
        </button>

    </div>

</form>


<!-- ===================================================== -->
<!-- MODAL NOVO MONITORAMENTO -->
<!-- FORA DO FORM PRINCIPAL -->
<!-- ===================================================== -->

<div
    id="modalMonitoramento"
    class="modal"
>

    <div class="modal-content">

        <h3>
            📅 Registrar Monitoramento
        </h3>


        <form method="post">

            <input
                type="hidden"
                name="os_codigo"
                value="{{ os_codigo }}"
            >

            <input
                type="hidden"
                name="acao"
                value="registrar_monitoramento"
            >


            <label>
                <b>Data do monitoramento</b>
            </label>

            <input
                type="date"
                name="data_monitoramento"
                required
            >


            <label
                style="
                    display:block;
                    margin-top:12px;
                "
            >
                <b>Observações</b>
            </label>

            <textarea
                name="observacao_monitoramento"
                rows="6"
                placeholder="Descreva o que foi realizado no monitoramento..."
            ></textarea>


            <div style="
                display:flex;
                justify-content:flex-end;
                gap:10px;
                margin-top:15px;
            ">

                <button
                    type="button"
                    class="btn btn-secondary"
                    onclick="fecharMonitoramento()"
                >
                    Cancelar
                </button>


                <button
                    type="submit"
                    class="btn btn-monitor"
                >
                    Registrar
                </button>

            </div>

        </form>

    </div>

</div>


<!-- ===================================================== -->
<!-- MODAL HISTÓRICO -->
<!-- ===================================================== -->

<div
    id="modalHistorico"
    class="modal"
>

    <div class="modal-content">

        <h3>
            📜 Histórico de Monitoramentos
        </h3>


        <div class="monitor-history">

            {% if monitoramentos %}

                {% for m in monitoramentos %}

                <div class="monitor-item">

                    <div style="
                        display:flex;
                        justify-content:space-between;
                        align-items:center;
                        gap:10px;
                    ">

                        <div>

                            <b>
                                📅
                                {{ m.data_monitoramento.strftime('%d/%m/%Y') if m.data_monitoramento else '' }}
                            </b>

                        </div>


                        <form
                            method="post"
                            style="margin:0;"
                        >

                            <input
                                type="hidden"
                                name="os_codigo"
                                value="{{ os_codigo }}"
                            >

                            <input
                                type="hidden"
                                name="acao"
                                value="excluir_monitoramento"
                            >

                            <input
                                type="hidden"
                                name="monitoramento_id"
                                value="{{ m.id }}"
                            >

                            <button
                                type="submit"
                                class="btn btn-danger"
                                style="
                                    padding:6px 10px;
                                    font-size:13px;
                                "
                                title="Excluir este monitoramento"
                                onclick="
                                    return confirmarExcluirMonitoramento();
                                "
                            >
                                🗑
                            </button>

                        </form>

                    </div>


                    <div style="margin-top:8px;">

                        {{ m.observacao or 'Sem observações.' }}

                    </div>


                    <div style="
                        margin-top:8px;
                        color:#6b7280;
                        font-size:13px;
                    ">

                        👤 Registrado por:

                        <b>
                            {{ m.colaborador or 'Não identificado' }}
                        </b>

                    </div>

                </div>

                {% endfor %}

            {% else %}

                <div style="
                    padding:20px;
                    text-align:center;
                    color:#6b7280;
                ">
                    Nenhum monitoramento registrado.
                </div>

            {% endif %}

        </div>


        <div style="
            display:flex;
            justify-content:flex-end;
            margin-top:20px;
        ">

            <button
                type="button"
                class="btn btn-secondary"
                onclick="fecharHistorico()"
            >
                Fechar
            </button>

        </div>

    </div>

</div>


<!-- ===================================================== -->
<!-- FORMULÁRIO PARA EXCLUSÃO DE RECOMENDAÇÃO -->
<!-- ===================================================== -->

<form
    id="formExcluir"
    method="post"
    style="display:none;"
>

    <input
        type="hidden"
        name="os_codigo"
        value="{{ os_codigo }}"
    >

    <input
        type="hidden"
        name="acao"
        value="excluir_recomendacao"
    >

    <input
        type="hidden"
        name="rec_id"
        id="recIdExcluir"
    >

</form>

<script>
window.colaboradoresRecomendacoes = [
    {% for c in colaboradores %}
        {{ c.nome|tojson }}{% if not loop.last %},{% endif %}
    {% endfor %}
];
</script>

<script>

function abrirMonitoramento() {

    const modal =
        document.getElementById("modalMonitoramento");

    if (!modal) {
        return;
    }

    modal.style.display = "flex";
}


function fecharMonitoramento() {

    const modal =
        document.getElementById("modalMonitoramento");

    if (!modal) {
        return;
    }

    modal.style.display = "none";
}


function abrirHistorico() {

    const modal =
        document.getElementById("modalHistorico");

    if (!modal) {
        return;
    }

    modal.style.display = "flex";
}


function fecharHistorico() {

    const modal =
        document.getElementById("modalHistorico");

    if (!modal) {
        return;
    }

    modal.style.display = "none";
}


function excluirRecomendacao(botao, id) {

    if (!confirm(
        "Deseja realmente excluir esta recomendação?"
    )) {
        return;
    }

    const campo =
        document.getElementById("recIdExcluir");

    const formulario =
        document.getElementById("formExcluir");

    if (!campo || !formulario) {
        return;
    }

    campo.value = id;

    formulario.submit();
}


function atualizarPrioridade(select) {

    if (!select) {
        return;
    }

    select.classList.remove(
        "prio-baixo",
        "prio-medio",
        "prio-alto",
        "prio-extremo"
    );


    if (select.value === "BAIXO") {
        select.classList.add("prio-baixo");
    }

    else if (select.value === "MÉDIO") {
        select.classList.add("prio-medio");
    }

    else if (select.value === "ALTO") {
        select.classList.add("prio-alto");
    }

    else if (select.value === "EXTREMO") {
        select.classList.add("prio-extremo");
    }
}


function atualizarLinha(elemento) {

    if (!elemento) {
        return;
    }

    const linha =
        elemento.closest(".rec");

    if (!linha) {
        return;
    }


    const status =
        linha.querySelector(
            "select[name='status[]'], select[name='novo_status[]']"
        );


    const prioridade =
        linha.querySelector(
            "select[name='prioridade[]'], select[name='nova_prioridade[]']"
        );


    const icone =
        linha.querySelector(".icone-status");


    linha.classList.remove(
    "rec-atendido",
    "rec-parcial",
    "rec-nao",
    "rec-cancelada"
);

if (status) {

    if (status.value === "IMPLEMENTADA") {

        linha.classList.add("rec-atendido");

        if (icone) {
            icone.textContent = "✔";
        }

    }

    else if (status.value === "EM ANDAMENTO") {

        linha.classList.add("rec-parcial");

        if (icone) {
            icone.textContent = "◐";
        }

    }

    else if (status.value === "CANCELADA") {

        linha.classList.add("rec-cancelada");

        if (icone) {
            icone.textContent = "−";
        }

    }

    else {

        linha.classList.add("rec-nao");

        if (icone) {
            icone.textContent = "✖";
        }

    }
}


    if (prioridade) {
        atualizarPrioridade(prioridade);
    }
}

let indiceNovaRecomendacao = 0;
function adicionarRecomendacao() {

    const container =
        document.getElementById("recomendacoes");

    if (!container) {
        return;
    }

    const indice =
        indiceNovaRecomendacao++;

    const div =
        document.createElement("div");

    div.className =
        "rec rec-nao";


    // =====================================================
    // ÍCONE
    // =====================================================

    const icone =
        document.createElement("div");

    icone.className =
        "icone-status";

    icone.style.fontSize =
        "22px";

    icone.textContent =
        "✖";


    // =====================================================
    // DESCRIÇÃO
    // =====================================================

    const blocoDescricao =
        document.createElement("div");

    const textarea =
        document.createElement("textarea");

    textarea.name =
        "nova_recomendacao[]";

    textarea.rows =
        2;

    textarea.placeholder =
        "Digite a nova recomendação...";

    blocoDescricao.appendChild(
        textarea
    );


    // =====================================================
    // PRIORIDADE
    // =====================================================

    const blocoPrioridade =
        document.createElement("div");

    const labelPrioridade =
        document.createElement("label");

    labelPrioridade.innerHTML =
        "<b>Prioridade</b>";

    const selectPrioridade =
        document.createElement("select");

    selectPrioridade.name =
        "nova_prioridade[]";

    selectPrioridade.className =
        "prioridade prio-baixo";


    const opBaixo =
        document.createElement("option");

    opBaixo.value =
        "BAIXO";

    opBaixo.textContent =
        "Baixo";


    const opMedio =
        document.createElement("option");

    opMedio.value =
        "MÉDIO";

    opMedio.textContent =
        "Médio";


    const opAlto =
        document.createElement("option");

    opAlto.value =
        "ALTO";

    opAlto.textContent =
        "Alto";


    const opExtremo =
        document.createElement("option");

    opExtremo.value =
        "EXTREMO";

    opExtremo.textContent =
        "Extremo";


    selectPrioridade.appendChild(
        opBaixo
    );

    selectPrioridade.appendChild(
        opMedio
    );

    selectPrioridade.appendChild(
        opAlto
    );

    selectPrioridade.appendChild(
        opExtremo
    );


    selectPrioridade.addEventListener(
        "change",
        function() {

            atualizarLinha(
                selectPrioridade
            );

            atualizarPrioridade(
                selectPrioridade
            );

        }
    );


    blocoPrioridade.appendChild(
        labelPrioridade
    );

    blocoPrioridade.appendChild(
        selectPrioridade
    );


    // =====================================================
    // STATUS
    // =====================================================

    const blocoStatus =
        document.createElement("div");

    const labelStatus =
        document.createElement("label");

    labelStatus.innerHTML =
        "<b>Status</b>";


    const selectStatus =
        document.createElement("select");

    selectStatus.name =
        "novo_status[]";


    const opNaoImplementada =
    document.createElement("option");

    opNaoImplementada.value =
        "NÃO IMPLEMENTADA";
    
    opNaoImplementada.textContent =
        "Não Implementada";
    
    
    const opEmAndamento =
        document.createElement("option");
    
    opEmAndamento.value =
        "EM ANDAMENTO";
    
    opEmAndamento.textContent =
        "Em andamento";
    
    
    const opImplementada =
        document.createElement("option");
    
    opImplementada.value =
        "IMPLEMENTADA";
    
    opImplementada.textContent =
        "Implementada";
    
    
    const opCancelada =
        document.createElement("option");
    
    opCancelada.value =
        "CANCELADA";
    
    opCancelada.textContent =
        "Cancelada";
    
    
    selectStatus.appendChild(
        opNaoImplementada
    );
    
    selectStatus.appendChild(
        opEmAndamento
    );
    
    selectStatus.appendChild(
        opImplementada
    );
    
    selectStatus.appendChild(
        opCancelada
    );


    selectStatus.addEventListener(
        "change",
        function() {

            atualizarLinha(
                selectStatus
            );

        }
    );


    blocoStatus.appendChild(
        labelStatus
    );

    blocoStatus.appendChild(
        selectStatus
    );


    // =====================================================
    // SECRETARIA
    // =====================================================

    const blocoSecretaria =
        document.createElement("div");

    const labelSecretaria =
        document.createElement("label");

    labelSecretaria.innerHTML =
        "<b>Secretaria</b>";


    const selectSecretaria =
        document.createElement("select");

    selectSecretaria.name =
        "nova_secretaria[" + indice + "][]";

    selectSecretaria.multiple =
        true;

    selectSecretaria.size =
        5;


    const secretarias = [
        "CM",
        "SEGOV",
        "SMGAS",
        "PGM",
        "SMA",
        "SMF",
        "SME",
        "SMCT",
        "SMS",
        "SEDES",
        "SMAGRO",
        "SEINFRA",
        "SETTRAN",
        "DMAE",
        "IPREMU",
        "FUTEL",
        "FERUB",
        "EMAM",
        "CGM",
        "SESURB",
        "SMH",
        "SEJUV",
        "SECOM",
        "SEDEI",
        "SMGE",
        "SEPLAN",
        "SSEG",
        "ARESAN",
        "EXTERNO",
        "OUTROS"
    ];


    secretarias.forEach(
        function(nome) {

            const option =
                document.createElement("option");

            option.value =
                nome;

            option.textContent =
                nome;

            selectSecretaria.appendChild(
                option
            );

        }
    );


    blocoSecretaria.appendChild(
        labelSecretaria
    );

    blocoSecretaria.appendChild(
        selectSecretaria
    );


    // =====================================================
    // EXCLUIR
    // =====================================================

    const blocoExcluir =
        document.createElement("div");


    const botaoExcluir =
        document.createElement("button");

    botaoExcluir.type =
        "button";

    botaoExcluir.className =
        "btn btn-danger";

    botaoExcluir.textContent =
        "🗑";

    botaoExcluir.title =
        "Excluir recomendação";


    botaoExcluir.addEventListener(
        "click",
        function() {

            div.remove();

        }
    );


    blocoExcluir.appendChild(
        botaoExcluir
    );


    // =====================================================
    // MONTAR LINHA
    // =====================================================

    div.appendChild(
        icone
    );

    div.appendChild(
        blocoDescricao
    );

    div.appendChild(
        blocoPrioridade
    );

    div.appendChild(
        blocoStatus
    );

    div.appendChild(
        blocoSecretaria
    );

    div.appendChild(
        blocoExcluir
    );


    container.appendChild(
        div
    );


    // =====================================================
    // CORES INICIAIS
    // =====================================================

    atualizarLinha(
        selectStatus
    );

    atualizarPrioridade(
        selectPrioridade
    );
}

function confirmarExcluirOS(){

    return confirm(
        "ATENÇÃO! Você está prestes a apagar TODOS os dados desta O.S. " +
        "Serão excluídas todas as recomendações, todos os monitoramentos " +
        "e o prazo de monitoramento. A O.S será deixada do zero. " +
        "Essa operação não poderá ser desfeita. Deseja realmente continuar?"
    );

}

function confirmarExcluirMonitoramento(){

    return confirm(
        "Deseja realmente excluir este monitoramento? " +
        "A data e a observação deste registro serão apagadas."
    );

}


document.addEventListener(
    "DOMContentLoaded",
    function() {

        document
            .querySelectorAll(".rec")
            .forEach(
                function(linha) {

                    const status =
                        linha.querySelector(
                            "select[name='status[]']"
                        );

                    const prioridade =
                        linha.querySelector(
                            "select[name='prioridade[]']"
                        );


                    if (status) {

                        atualizarLinha(
                            status
                        );

                    }


                    if (prioridade) {

                        atualizarPrioridade(
                            prioridade
                        );

                    }

                }
            );


        const modalMonitoramento =
            document.getElementById(
                "modalMonitoramento"
            );


        if (modalMonitoramento) {

            modalMonitoramento.addEventListener(
                "click",
                function(event) {

                    if (
                        event.target ===
                        modalMonitoramento
                    ) {
                        fecharMonitoramento();
                    }

                }
            );

        }


        const modalHistorico =
            document.getElementById(
                "modalHistorico"
            );


        if (modalHistorico) {

            modalHistorico.addEventListener(
                "click",
                function(event) {

                    if (
                        event.target ===
                        modalHistorico
                    ) {
                        fecharHistorico();
                    }

                }
            );

        }

    }
);

</script>

{% endif %}
"""

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            html
        ),
        os_codigo=os_codigo,
        os_resumo=os_resumo,
        os_cadastradas=os_cadastradas,
        os_disponiveis=os_disponiveis,
        colaboradores=colaboradores,
        recomendacoes=recomendacoes,
        monitoramento=monitoramento,
        monitoramentos=monitoramentos,
        total=total,
        implementadas=implementadas,
        em_andamento=em_andamento,
        nao_implementadas=nao_implementadas,
        canceladas=canceladas,
        percentual=percentual,
        user=session['user'],
        perfil=session['perfil']
    )

@app.route('/recomendacoes/listar')
def listar_recomendacoes():

    if 'user' not in session:
        return redirect('/')

    # =========================================================
    # CONEXÃO
    # =========================================================

    con = get_db()
    cur = con.cursor()

    # =========================================================
    # FILTROS
    # =========================================================

    status_filtro = request.args.get("status", "").strip()
    busca = request.args.get("busca", "").strip()

    where = []
    params = []

    if status_filtro:

        where.append("""
            r.status = %s
        """)

        params.append(status_filtro)

    if busca:

        where.append("""
            (
                r.os_codigo ILIKE %s
                OR r.resumo_os ILIKE %s
                OR o.codigo ILIKE %s
                OR o.resumo ILIKE %s
                OR o.unidade ILIKE %s
                OR o.uo ILIKE %s
                OR r.descricao ILIKE %s
                OR r.status ILIKE %s
                OR r.prioridade ILIKE %s
                OR r.secretaria ILIKE %s
                OR mc.coordenador ILIKE %s
            )
        """)

        texto = f"%{busca}%"

        params.extend([
            texto,  # os_codigo
            texto,  # resumo_os
            texto,  # codigo os
            texto,  # resumo os
            texto,  # unidade
            texto,  # uo
            texto,  # recomendacao
            texto,  # status
            texto,  # prioridade
            texto,  # secretaria / órgão
            texto   # coordenador
        ])

    sql_where = ""

    if where:
        sql_where = "WHERE " + " AND ".join(where)

    # =========================================================
    # CONSULTA
    # =========================================================

    cur.execute(f"""
        SELECT
            r.id,
            r.os_codigo,

            COALESCE(
                NULLIF(r.resumo_os, ''),
                o.resumo,
                ''
            ) AS resumo,

            COALESCE(
                mc.coordenador,
                ''
            ) AS coordenador,

            COALESCE(
                r.secretaria,
                ''
            ) AS orgao_entidade,

            r.descricao AS recomendacao,
            r.status,
            r.prioridade,
            mc.prazo_monitoramento

        FROM recomendacoes r

        LEFT JOIN os o
            ON o.codigo = r.os_codigo

        LEFT JOIN recomendacao_monitoramento_config mc
            ON mc.os_codigo = r.os_codigo

        {sql_where}

        ORDER BY

            CASE
                WHEN r.os_codigo ~ '/[0-9]{4}$'
                THEN split_part(r.os_codigo, '/', 2)::int
                ELSE 0
            END DESC,

            r.os_codigo DESC,
            r.id ASC

    """, params)

    rows = cur.fetchall()

    hoje = date.today()

    for r in rows:
        r["dias_restantes"] = None
        r["classe_prazo"] = ""
    
        if r["prazo_monitoramento"]:
            # Implementada e cancelada não entram como prazo vencido
            if r["status"] in ("IMPLEMENTADA", "CANCELADA"):
                r["dias_restantes"] = None
                r["classe_prazo"] = "prazo-concluido"
    
            else:
                r["dias_restantes"] = (
                    r["prazo_monitoramento"] - hoje
                ).days
    
                if r["dias_restantes"] < 90:
                    r["classe_prazo"] = "prazo-vermelho"
    
                elif r["dias_restantes"] <= 180:
                    r["classe_prazo"] = "prazo-amarelo"
    
                else:
                    r["classe_prazo"] = "prazo-azul"

    con.close()

    # =========================================================
    # HTML
    # =========================================================

    html = """
<style>

.lista-card{
    background:white;
    border-radius:16px;
    padding:20px;
    box-shadow:0 6px 20px rgba(0,0,0,.08);
}

.lista-topo{
    display:flex;
    justify-content:space-between;
    align-items:center;
    gap:15px;
    margin-bottom:20px;
    flex-wrap:wrap;
}

.lista-titulo{
    font-size:24px;
    font-weight:700;
    color:#1f2937;
}

.btn{
    border:none;
    padding:10px 15px;
    border-radius:9px;
    text-decoration:none;
    cursor:pointer;
    font-weight:600;
    display:inline-flex;
    align-items:center;
    gap:6px;
}

.btn-blue{
    background:#2563eb;
    color:white !important;
}

.btn-green{
    background:#16a34a;
    color:white !important;
}

table{
    width:100%;
    border-collapse:collapse;
}

th{
    background:#1e3a8a;
    color:white;
    padding:11px;
    font-size:13px;
    text-align:left;
}

td{
    padding:10px;
    border-bottom:1px solid #e5e7eb;
    font-size:13px;
    vertical-align:middle;
}

tr:hover{
    background:#f8fafc;
}

.status{
    padding:6px 10px;
    border-radius:20px;
    font-weight:700;
    display:inline-block;
}

.status-atendido{
    background:#dcfce7;
    color:#166534;
}

.status-parcial{
    background:#fef9c3;
    color:#854d0e;
}

.status-nao{
    background:#fee2e2;
    color:#991b1b;
}

.prioridade{
    padding:6px 10px;
    border-radius:20px;
    font-weight:700;
    display:inline-block;
}

.prio-baixo{
    background:#dcfce7;
    color:#166534;
}

.prio-medio{
    background:#fef9c3;
    color:#854d0e;
}

.prio-alto{
    background:#fed7aa;
    color:#9a3412;
}

.prio-extremo{
    background:#111827;
    color:white;
}

.btn-monitor{
    width:36px;
    height:36px;
    border:none;
    border-radius:50%;
    background:#7c3aed;
    color:white;
    cursor:pointer;
    font-size:18px;
}

.modal{
    display:none;
    position:fixed;
    inset:0;
    background:rgba(0,0,0,.5);
    z-index:99999;
    align-items:center;
    justify-content:center;
}

.modal-box{
    background:white;
    width:min(700px,92%);
    max-height:80vh;
    overflow:auto;
    border-radius:16px;
    padding:22px;
    box-shadow:0 20px 50px rgba(0,0,0,.3);
}

.monitor-item{
    background:#f5f3ff;
    border-left:5px solid #7c3aed;
    border-radius:8px;
    padding:14px;
    margin-bottom:10px;
}

.filtro-box{
    display:flex;
    gap:10px;
    margin-bottom:18px;
    flex-wrap:wrap;
    align-items:center;
}

.filtro-box input{
    flex:1;
    min-width:300px;
    padding:10px 14px;
    border:1px solid #d1d5db;
    border-radius:9px;
}

.filtro-box select{
    width:220px;
    padding:10px;
    border:1px solid #d1d5db;
    border-radius:9px;
}
.prazo-box {
    display: inline-flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    min-width: 120px;
    padding: 7px 10px;
    border-radius: 10px;
    line-height: 1.2;
    text-align: center;
}

.prazo-data {
    font-size: 13px;
    font-weight: 700;
}

.prazo-dias {
    font-size: 11px;
    font-weight: 600;
    margin-top: 3px;
}

.prazo-vermelho {
    background: #fee2e2;
    color: #991b1b;
}

.prazo-amarelo {
    background: #fef3c7;
    color: #92400e;
}

.prazo-azul {
    background: #dbeafe;
    color: #1d4ed8;
}

</style>


<div class="lista-card">

    <div class="lista-topo">

        <div>
            <div class="lista-titulo">
                📋 Recomendações de Auditoria
            </div>

            <div style="color:#64748b;margin-top:5px;">
                Todas as recomendações cadastradas
            </div>
        </div>

        <div style="
            display:flex;
            gap:10px;
            flex-wrap:wrap;
        ">

            <a
                href="/recomendacoes"
                class="btn btn-blue"
            >
                ➕ Nova / Consultar
            </a>

            <a
                id="btnExcel"
                href="/recomendacoes/export"
                class="btn btn-green"
            >
                📊 Excel
            </a>

        </div>

    </div>


    <!-- ================================================= -->
    <!-- FILTROS -->
    <!-- ================================================= -->

    <div class="filtro-box">

        <input
            type="text"
            id="busca"
            value="{{ request.args.get('busca','') }}"
            placeholder="🔎 Pesquisar O.S, resumo, coordenador, órgão/entidade, recomendação..."
            onkeydown="if(event.key==='Enter') pesquisarTabela()"
        >

        <select
            id="filtroStatus"
            onchange="pesquisarTabela()"
        >

            <option
                value=""
                {% if not request.args.get('status') %}
                    selected
                {% endif %}
            >
                Todos os status
            </option>

            <option
                value="IMPLEMENTADA"
                {% if request.args.get('status') == 'IMPLEMENTADA' %}
                    selected
                {% endif %}
            >
                🟢 Implementada
            </option>
            
            <option
                value="EM ANDAMENTO"
                {% if request.args.get('status') == 'EM ANDAMENTO' %}
                    selected
                {% endif %}
            >
                🟡 Em andamento
            </option>
            
            <option
                value="NÃO IMPLEMENTADA"
                {% if request.args.get('status') == 'NÃO IMPLEMENTADA' %}
                    selected
                {% endif %}
            >
                🔴 Não Implementada
            </option>
            
            <option
                value="CANCELADA"
                {% if request.args.get('status') == 'CANCELADA' %}
                    selected
                {% endif %}
            >
                ⚪ Cancelada
            </option>

        </select>

    </div>


    <!-- ================================================= -->
    <!-- TABELA -->
    <!-- ================================================= -->

    <div style="overflow:auto;">

        <table>

            <thead>

                <tr>
                    <th>O.S</th>
                    <th>Resumo</th>
                    <th>Coordenador</th>
                    <th>Órgão/Entidade</th>
                    <th>Recomendação</th>
                    <th>Status</th>
                    <th>Prioridade</th>
                    <th>Prazo</th>
                    <th style="width:60px;">Ação</th>
                </tr>

            </thead>

            <tbody>

            {% for r in rows %}

                <tr>

                    <td>
                        <b>{{ r.os_codigo }}</b>
                    </td>

                    <td>
                        {{ r.resumo or '-' }}
                    </td>

                    <td>
                        {{ r.coordenador or '-' }}
                    </td>

                    <td>
                        {{ r.orgao_entidade or '-' }}
                    </td>

                    <td>
                        {{ r.recomendacao }}
                    </td>

                    <td>
                        {% if r.status == 'IMPLEMENTADA' %}
                            <span class="status status-atendido">
                                🟢 Implementada
                            </span>
            
                        {% elif r.status == 'EM ANDAMENTO' %}
                    
                            <span class="status status-parcial">
                                🟡 Em andamento
                            </span>
                    
                        {% elif r.status == 'CANCELADA' %}
                    
                            <span class="status" style="
                                background:#e5e7eb;
                                color:#374151;
                            ">
                                ⚪ Cancelada
                            </span>
                    
                        {% else %}
                    
                            <span class="status status-nao">
                                🔴 Não Implementada
                            </span>
                        {% endif %}
                    </td>

                    <td>

                        {% if r.prioridade == 'BAIXO' %}

                            <span class="prioridade prio-baixo">
                                Baixo
                            </span>

                        {% elif r.prioridade == 'MÉDIO' %}

                            <span class="prioridade prio-medio">
                                Médio
                            </span>

                        {% elif r.prioridade == 'ALTO' %}

                            <span class="prioridade prio-alto">
                                Alto
                            </span>

                        {% else %}

                            <span class="prioridade prio-extremo">
                                Extremo
                            </span>

                        {% endif %}

                    </td>

                    <td>

                        {% if r.prazo_monitoramento %}
                    
                            <div class="prazo-box {{ r.classe_prazo }}">
                    
                                <div class="prazo-data">
                                    {{ r.prazo_monitoramento.strftime('%d/%m/%Y') }}
                                </div>
                    
                                {% if r.status == 'IMPLEMENTADA' %}
                    
                                    <div class="prazo-dias">
                                        ✓ Implementada
                                    </div>
                    
                                {% elif r.status == 'CANCELADA' %}
                    
                                    <div class="prazo-dias">
                                        − Cancelada
                                    </div>
                    
                                {% elif r.dias_restantes > 0 %}
                    
                                    <div class="prazo-dias">
                                        {{ r.dias_restantes }}
                                        dia{% if r.dias_restantes != 1 %}s{% endif %}
                                        restantes
                                    </div>
                    
                                {% elif r.dias_restantes == 0 %}
                    
                                    <div class="prazo-dias">
                                        ⚠ Prazo é hoje
                                    </div>
                    
                                {% else %}
                    
                                    <div class="prazo-dias">
                                        ✕ Vencido há {{ r.dias_restantes|abs }} dias
                                    </div>
                    
                                {% endif %}
                    
                            </div>
                    
                        {% else %}
                    
                            -
                    
                        {% endif %}
                    
                    </td>

                    <td style="text-align:center;">

                        <button
                            type="button"
                            class="btn-monitor"
                            onclick="abrirMonitoramento('{{ r.os_codigo|e }}')"
                            title="Ver monitoramentos da O.S"
                        >
                            +
                        </button>

                    </td>

                </tr>

            {% endfor %}

            </tbody>

        </table>

    </div>

</div>


<!-- ===================================================== -->
<!-- MODAL -->
<!-- ===================================================== -->

<div
    id="modalMonitoramento"
    class="modal"
    onclick="fecharFora(event)"
>

    <div class="modal-box">

        <div style="
            display:flex;
            justify-content:space-between;
            align-items:center;
        ">

            <h3>
                📅 Histórico de Monitoramentos
            </h3>

            <button
                type="button"
                class="btn btn-blue"
                onclick="fecharMonitoramento()"
            >
                Fechar
            </button>

        </div>

        <div id="conteudoMonitoramento">
            Carregando...
        </div>

    </div>

</div>


<script>

function pesquisarTabela(){

    const busca =
        document.getElementById("busca").value;

    const status =
        document.getElementById("filtroStatus").value;

    const params =
        new URLSearchParams();

    if(busca){
        params.set("busca", busca);
    }

    if(status){
        params.set("status", status);
    }

    window.location.href =
        "/recomendacoes/listar?" +
        params.toString();
}


function atualizarExcel(){

    const params =
        new URLSearchParams();

    const busca =
        document.getElementById("busca").value;

    const status =
        document.getElementById("filtroStatus").value;

    if(busca){
        params.set("busca", busca);
    }

    if(status){
        params.set("status", status);
    }

    document.getElementById("btnExcel").href =
        "/recomendacoes/export?" +
        params.toString();
}


function abrirMonitoramento(os){

    const modal =
        document.getElementById(
            "modalMonitoramento"
        );

    const conteudo =
        document.getElementById(
            "conteudoMonitoramento"
        );

    if(!modal || !conteudo){
        return;
    }

    modal.style.display = "flex";

    conteudo.innerHTML =
        "Carregando...";

    fetch(
        "/recomendacoes/monitoramentos/" +
        encodeURIComponent(os)
    )
    .then(r => r.json())
    .then(dados => {

        if(!dados.length){

            conteudo.innerHTML = `
                <div style="
                    padding:25px;
                    text-align:center;
                    color:#64748b;
                ">
                    Nenhum monitoramento registrado
                    para esta O.S.
                </div>
            `;

            return;
        }

        conteudo.innerHTML =
            dados.map(m => `

                <div class="monitor-item">

                    <div>
                        <b>📅 ${m.data}</b>
                    </div>

                    <div style="
                        margin-top:8px;
                        white-space:pre-wrap;
                    ">
                        ${m.observacao || "Sem observações."}
                    </div>

                    <div style="
                        margin-top:8px;
                        font-size:13px;
                        color:#64748b;
                    ">
                        👤 Registrado por:
                        <b>
                            ${m.colaborador || "Não identificado"}
                        </b>
                    </div>

                </div>

            `).join("");

    })
    .catch(() => {

        conteudo.innerHTML = `
            <div style="
                color:#dc2626;
                padding:20px;
            ">
                Erro ao carregar os monitoramentos.
            </div>
        `;

    });
}


function fecharMonitoramento(){

    const modal =
        document.getElementById(
            "modalMonitoramento"
        );

    if(modal){
        modal.style.display = "none";
    }

}


function fecharFora(e){

    const modal =
        document.getElementById(
            "modalMonitoramento"
        );

    if(
        modal &&
        e.target === modal
    ){
        fecharMonitoramento();
    }

}


document.addEventListener(
    "DOMContentLoaded",
    function(){

        atualizarExcel();

    }
);

</script>
"""

    return render_template_string(
        BASE.replace(
            "{% block content %}{% endblock %}",
            html
        ),
        rows=rows,
        request=request,
        user=session['user'],
        perfil=session['perfil']
    )

@app.route('/recomendacoes/monitoramentos/<path:os_codigo>')
def recomendacoes_monitoramentos(os_codigo):

    if 'user' not in session:
        return jsonify([])

    con = get_db()
    cur = con.cursor()

    cur.execute("""
        SELECT
            rm.data_monitoramento,
            rm.observacao,
            c.nome AS colaborador

        FROM recomendacao_monitoramentos rm

        LEFT JOIN colaboradores c
            ON c.id = rm.servidor_id

        WHERE rm.os_codigo = %s

        ORDER BY
            rm.data_monitoramento DESC,
            rm.id DESC
    """, (os_codigo,))

    rows = cur.fetchall()

    con.close()

    resultado = []

    for r in rows:

        resultado.append({
            "data": (
                r["data_monitoramento"].strftime("%d/%m/%Y")
                if r["data_monitoramento"]
                else ""
            ),
            "observacao": r["observacao"] or "",
            "colaborador": r["colaborador"] or ""
        })

    return jsonify(resultado)

@app.route('/recomendacoes/export')
def recomendacoes_export():

    if 'user' not in session:
        return redirect('/')

    import io

    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter
    from flask import send_file

    con = get_db()
    cur = con.cursor()

    # =========================================================
    # FILTROS RECEBIDOS DA TELA
    # =========================================================

    status_filtro = request.args.get("status", "").strip()
    busca = request.args.get("busca", "").strip()

    where = []
    params = []

    # =========================================================
    # FILTRO STATUS
    # =========================================================

    if status_filtro:

        where.append("""
            r.status = %s
        """)

        params.append(status_filtro)

    # =========================================================
    # PESQUISA GERAL
    # =========================================================

    if busca:

        where.append("""
            (
                r.os_codigo ILIKE %s
                OR r.resumo_os ILIKE %s
                OR o.codigo ILIKE %s
                OR o.resumo ILIKE %s
                OR o.unidade ILIKE %s
                OR o.uo ILIKE %s
                OR r.descricao ILIKE %s
                OR r.status ILIKE %s
                OR r.prioridade ILIKE %s
                OR r.secretaria ILIKE %s
                OR mc.coordenador ILIKE %s
            )
        """)

        texto = f"%{busca}%"

        params.extend([
            texto,  # O.S
            texto,  # resumo
            texto,  # código O.S
            texto,  # resumo O.S
            texto,  # unidade
            texto,  # uo
            texto,  # recomendação
            texto,  # status
            texto,  # prioridade
            texto,  # órgão/entidade
            texto   # coordenador
        ])

    # =========================================================
    # WHERE
    # =========================================================

    sql_where = ""

    if where:
        sql_where = "WHERE " + " AND ".join(where)

    # =========================================================
    # CONSULTA
    # =========================================================

    cur.execute(f"""
        SELECT

            r.os_codigo,

            COALESCE(
                NULLIF(r.resumo_os, ''),
                o.resumo,
                ''
            ) AS resumo,

            COALESCE(
                mc.coordenador,
                ''
            ) AS coordenador,

            COALESCE(
                r.secretaria,
                ''
            ) AS orgao_entidade,
            r.descricao AS recomendacao,
            r.status,
            r.prioridade,
            mc.prazo_monitoramento

        FROM recomendacoes r

        LEFT JOIN os o
            ON o.codigo = r.os_codigo

        LEFT JOIN recomendacao_monitoramento_config mc
            ON mc.os_codigo = r.os_codigo

        {sql_where}

        ORDER BY
            CASE
                WHEN r.os_codigo ~ '/[0-9]{4}$'
                THEN split_part(r.os_codigo, '/', 2)::int
                ELSE 0
            END DESC,
            r.os_codigo DESC,
            r.id ASC

    """, params)

    rows = cur.fetchall()

    con.close()

    # =========================================================
    # CRIAR EXCEL
    # =========================================================

    wb = Workbook()

    ws = wb.active
    ws.title = "Recomendações"

    # =========================================================
    # CABEÇALHO
    # =========================================================

    cabecalho = [
        "O.S",
        "Resumo",
        "Coordenador",
        "Órgão/Entidade",
        "Recomendação",
        "Status",
        "Prioridade",
        "Data Prazo"
    ]

    ws.append(cabecalho)

    # =========================================================
    # ESTILO CABEÇALHO
    # =========================================================

    for cell in ws[1]:

        cell.font = Font(
            bold=True,
            color="FFFFFF"
        )

        cell.fill = PatternFill(
            fill_type="solid",
            fgColor="1E3A8A"
        )

        cell.alignment = Alignment(
            horizontal="center",
            vertical="center"
        )

    # =========================================================
    # DADOS
    # =========================================================

    for r in rows:

        ws.append([
            r["os_codigo"] or "",
            r["resumo"] or "",
            r["coordenador"] or "",
            r["orgao_entidade"] or "",
            r["recomendacao"] or "",
            r["status"] or "",
            r["prioridade"] or "",

            (
                r["prazo_monitoramento"].strftime("%d/%m/%Y")
                if r["prazo_monitoramento"]
                else ""
            )

        ])

    # =========================================================
    # CORES DOS STATUS / PRIORIDADE
    # =========================================================

    for row in ws.iter_rows(
        min_row=2,
        max_row=ws.max_row
    ):

        status = row[5].value
        prioridade = row[6].value

        # -----------------------------------------------------
        # STATUS
        # -----------------------------------------------------

        if status == "ATENDIDO":

            row[5].fill = PatternFill(
                fill_type="solid",
                fgColor="DCFCE7"
            )

            row[5].font = Font(
                bold=True,
                color="166534"
            )

        elif status == "PARCIALMENTE":

            row[5].fill = PatternFill(
                fill_type="solid",
                fgColor="FEF9C3"
            )

            row[5].font = Font(
                bold=True,
                color="854D0E"
            )

        elif status == "NÃO ATENDIDO":

            row[5].fill = PatternFill(
                fill_type="solid",
                fgColor="FEE2E2"
            )

            row[5].font = Font(
                bold=True,
                color="991B1B"
            )

        # -----------------------------------------------------
        # PRIORIDADE
        # -----------------------------------------------------

        if prioridade == "BAIXO":

            row[6].fill = PatternFill(
                fill_type="solid",
                fgColor="DCFCE7"
            )

            row[6].font = Font(
                bold=True,
                color="166534"
            )

        elif prioridade == "MÉDIO":

            row[6].fill = PatternFill(
                fill_type="solid",
                fgColor="FEF9C3"
            )

            row[6].font = Font(
                bold=True,
                color="854D0E"
            )

        elif prioridade == "ALTO":

            row[6].fill = PatternFill(
                fill_type="solid",
                fgColor="FED7AA"
            )

            row[6].font = Font(
                bold=True,
                color="9A3412"
            )

        elif prioridade == "EXTREMO":

            row[6].fill = PatternFill(
                fill_type="solid",
                fgColor="111827"
            )

            row[6].font = Font(
                bold=True,
                color="FFFFFF"
            )

    # =========================================================
    # ALINHAMENTO
    # =========================================================

    for row in ws.iter_rows():

        for cell in row:

            cell.alignment = Alignment(
                vertical="top",
                wrap_text=True
            )

    # =========================================================
    # LARGURAS
    # =========================================================

    larguras = [
        16,   # O.S
        45,   # Resumo
        35,   # Coordenador
        25,   # Órgão/Entidade
        80,   # Recomendação
        20,   # Status
        15,   # Prioridade
        18    # Data Prazo
    ]

    for i, largura in enumerate(
        larguras,
        start=1
    ):

        ws.column_dimensions[
            get_column_letter(i)
        ].width = largura

    # =========================================================
    # CONGELAR CABEÇALHO
    # =========================================================
    ws.freeze_panes = "A2"

    # =========================================================
    # FILTRO AUTOMÁTICO
    # =========================================================
    if ws.max_row >= 2:

        ws.auto_filter.ref = (
            f"A1:H{ws.max_row}"
        )

    # =========================================================
    # ALTURA DO CABEÇALHO
    # =========================================================
    ws.row_dimensions[1].height = 25

    # =========================================================
    # GERAR ARQUIVO
    # =========================================================
    arquivo = io.BytesIO()
    wb.save(arquivo)
    arquivo.seek(0)

    # =========================================================
    # NOME DO ARQUIVO
    # =========================================================

    nome_arquivo = "recomendacoes_auditoria"

    if status_filtro:

        nome_arquivo += (
            "_" +
            status_filtro
            .lower()
            .replace(" ", "_")
            .replace("ã", "a")
            .replace("ç", "c")
        )

    if busca:
        nome_busca = (
            busca
            .replace(" ", "_")
            .replace("/", "-")
        )
        nome_arquivo += "_" + nome_busca
    nome_arquivo += ".xlsx"

    # =========================================================
    # DOWNLOAD
    # =========================================================

    return send_file(
        arquivo,
        as_attachment=True,
        download_name=nome_arquivo,
        mimetype=(
            "application/vnd.openxmlformats-officedocument."
            "spreadsheetml.sheet"
        )
    )

@app.route("/api/<tabela>")
def api_tabela(tabela):

    permitidas = {
        "atendimentos",
        "consultorias",
        "notas_auditoria",
        "os",
        "os_status_user",
        "projeto_paint",
        "requisicoes",
        "horas",
        "req_eng_apontamentos",
        "requisicoes_eng",
        "req_eng_apontamentos_rel"
    }

    if tabela not in permitidas:
        return {"erro": "Tabela não permitida"}, 403

    conn = get_db()
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    from psycopg2 import sql

    cur.execute(
        sql.SQL("SELECT * FROM {}")
        .format(sql.Identifier(tabela))
    )

    dados = cur.fetchall()

    cur.close()
    conn.close()

    return Response(
        json.dumps(dados, default=str),
        mimetype="application/json"
    )

from flask import send_file
from openpyxl import Workbook
import io
import psycopg2.extras
from psycopg2 import sql

@app.route("/api/excel/<tabela>")
def api_excel(tabela):

    permitidas = {
        "atendimentos",
        "consultorias",
        "notas_auditoria",
        "os",
        "os_status_user",
        "projeto_paint",
        "requisicoes",
        "horas",
        "req_eng_apontamentos",
        "requisicoes_eng",
        "req_eng_apontamentos_rel"
    }

    if tabela not in permitidas:
        return {"erro": "Tabela não permitida"}, 403

    conn = get_db()
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    cur.execute(
        sql.SQL("SELECT * FROM {}")
        .format(sql.Identifier(tabela))
    )

    dados = cur.fetchall()

    cur.close()
    conn.close()

    wb = Workbook()
    ws = wb.active
    ws.title = tabela

    if dados:

        ws.append(list(dados[0].keys()))

        for linha in dados:
            ws.append(list(linha.values()))

    arquivo = io.BytesIO()
    wb.save(arquivo)
    arquivo.seek(0)

    return send_file(
        arquivo,
        as_attachment=True,
        download_name=f"{tabela}.xlsx",
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )

@app.route("/seed")
def seed():
    executar_seed()
    return "Seed executado com sucesso!"

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
    
