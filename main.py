"""
Script de Automação: Leitura de JSON + Consulta SQL + Atualização Google Sheets

Este script realiza monitoramento contínuo:
1. Monitora diretório de arquivos JSON em intervalos regulares
2. Processa apenas arquivos novos (não processados anteriormente)
3. Consulta de dados adicionais em banco Informix
4. Atualização automática de planilha no Google Sheets
5. Move arquivos processados para subpasta de histórico

Requisitos:
- Python 3.10+
- Bibliotecas: pyodbc, gspread, python-dotenv
- Arquivo .env com credenciais do banco e chave da planilha
- Arquivo JSON de credenciais do Google (service account)

Autor: Vanderlei Cordova
Data: 2025
"""

import os
import json
import logging
import shutil
import time
from pathlib import Path
from typing import List, Dict, Optional, Set
from datetime import datetime

import pyodbc
import gspread
from dotenv import load_dotenv

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class AutomacaoDados:
    """Classe principal para automação de dados JSON -> DB -> Sheets com monitoramento contínuo"""
    
    def __init__(self, diretorio_json: str, nome_planilha: str, intervalo_segundos: int = 300):
        """
        Inicializa a classe com configurações necessárias
        
        Args:
            diretorio_json: Caminho do diretório contendo arquivos JSON
            nome_planilha: Nome da planilha no Google Sheets
            intervalo_segundos: Intervalo em segundos para verificar novos arquivos (padrão: 300s = 5min)
        """
        self.diretorio_json = diretorio_json
        self.nome_planilha = nome_planilha
        self.intervalo_segundos = intervalo_segundos
        self.conexao_db = None
        self.cursor_db = None
        self.sheet = None
        self.arquivos_processados: Set[str] = set()  # Controle de arquivos já processados
        self.diretorio_processados = Path(diretorio_json) / "processados"
        
        # Criar diretório para arquivos processados
        self.diretorio_processados.mkdir(exist_ok=True)
        
    def conectar_banco(self) -> Optional[tuple]:
        """
        Estabelece conexão com banco de dados Informix via DSN
        
        Returns:
            Tupla (conexão, cursor) ou None em caso de erro
        """
        try:
            # Buscar credenciais das variáveis de ambiente
            dsn = os.getenv('DB_DSN')
            username = os.getenv('DB_USERNAME')
            password = os.getenv('DB_PASSWORD')
            
            # Validar se senha está presente
            if not password:
                raise ValueError("Senha do banco (DB_PASSWORD) não encontrada no arquivo .env")
            
            # String de conexão via DSN
            connection_string = f"DSN={dsn};UID={username};PWD={password}"
            
            logger.info(f"Conectando ao banco via DSN: {dsn}")
            cnxn = pyodbc.connect(connection_string)
            cursor = cnxn.cursor()
            logger.info("Conexão com banco Informix estabelecida com sucesso")
            
            return cnxn, cursor
            
        except pyodbc.Error as e:
            logger.error(f"Erro ao conectar ao banco de dados: {e}")
            return None
        except Exception as e:
            logger.error(f"Erro inesperado na conexão: {e}")
            return None
    
    def conectar_google_sheets(self) -> Optional[gspread.Worksheet]:
        """
        Conecta ao Google Sheets e retorna a worksheet específica
        
        Returns:
            Objeto worksheet do gspread ou None em caso de erro
        """
        try:
            # Caminho do arquivo de credenciais
            creds_path = os.getenv('GOOGLE_CREDENTIALS_PATH')
            
            if not os.path.exists(creds_path):
                raise FileNotFoundError(f"Arquivo de credenciais não encontrado: {creds_path}")
            
            # Autenticar com service_account
            logger.info("Autenticando com Google Sheets...")
            gc = gspread.service_account(filename=creds_path)
            
            # Chave da planilha (sheet key)
            sheet_key = os.getenv('GOOGLE_SHEET_KEY')
            if not sheet_key:
                raise ValueError("GOOGLE_SHEET_KEY não encontrada no arquivo .env")
            
            # Nome da aba/worksheet
            worksheet_name = os.getenv('GOOGLE_WORKSHEET_NAME')
            
            # Abrir planilha por chave
            logger.info(f"Abrindo planilha com key: {sheet_key}")
            spreadsheet = gc.open_by_key(sheet_key)
            
            # Tentar abrir worksheet específica ou criar se não existir
            try:
                sheet = spreadsheet.worksheet(worksheet_name)
                logger.info(f"Worksheet '{worksheet_name}' aberta com sucesso")
            except gspread.WorksheetNotFound:
                logger.info(f"Worksheet '{worksheet_name}' não encontrada. Criando nova...")
                sheet = spreadsheet.add_worksheet(title=worksheet_name, rows=1000, cols=20)
                
                # Adicionar cabeçalhos
                headers = [
                    'Número Pedido', 'Número Serviço', 'Data JSON',
                    'Nome Cliente', 'Valor Total', 'Status', 'Data Emissão',
                    'Data Processamento'
                ]
                sheet.append_row(headers)
                logger.info(f"Worksheet '{worksheet_name}' criada com cabeçalhos")
            
            return sheet
            
        except Exception as e:
            logger.error(f"Erro ao conectar com Google Sheets: {e}")
            return None
    
    def ler_jsons(self, diretorio: str) -> List[Dict]:
        """
        Lê apenas arquivos JSON novos (não processados) de um diretório
        
        Args:
            diretorio: Caminho do diretório contendo arquivos JSON
            
        Returns:
            Lista de dicionários com dados extraídos dos JSONs novos
        """
        dados_json = []
        diretorio_path = Path(diretorio)
        
        if not diretorio_path.exists():
            logger.error(f"Diretório não encontrado: {diretorio}")
            return dados_json
        
        # Buscar todos os arquivos .json
        arquivos_json = list(diretorio_path.glob('*.json'))
        
        # Filtrar apenas arquivos novos (não processados)
        arquivos_novos = [arq for arq in arquivos_json if arq.name not in self.arquivos_processados]
        
        if not arquivos_novos:
            logger.info("Nenhum arquivo novo encontrado")
            return dados_json
        
        logger.info(f"Encontrados {len(arquivos_novos)} arquivos JSON novos")
        
        for arquivo in arquivos_novos:
            try:
                logger.info(f"Lendo arquivo: {arquivo.name}")
                with open(arquivo, 'r', encoding='utf-8-sig') as f:
                    data = json.load(f)
                    
                    # Extrair campos específicos
                    dados_extraidos = {
                        'pedido_id': data.get('pedido_id'),
                        'opticlick': data.get('opticlick'),
                        'lab_destino_site': data.get('lab_destino_site'),
                        'data_registro': data.get('data_registro'),
                        'arquivo_origem': arquivo.name,
                        'caminho_completo': str(arquivo)
                    }
                    
                    # Validar se campos obrigatórios existem
                    if dados_extraidos['pedido_id'] is None:
                        logger.warning(f"Campo 'pedido_id' ausente em {arquivo.name}")
                        continue
                    
                    dados_json.append(dados_extraidos)
                    logger.info(f"✓ Dados extraídos de {arquivo.name}")
                    
            except json.JSONDecodeError as e:
                logger.error(f"Erro ao decodificar JSON {arquivo.name}: {e}")
                print(f"Erro ao decodificar JSON {arquivo.name}: {e}")
            except Exception as e:
                logger.error(f"Erro ao ler arquivo {arquivo.name}: {e}")
                print(f"Erro ao ler arquivo {arquivo.name}: {e}")
        
        logger.info(f"Total de {len(dados_json)} registros extraídos com sucesso")
        return dados_json
    
    def consultar_banco(self, pedido_id: str, cursor: pyodbc.Cursor) -> Optional[Dict]:
        """
        Consulta informações do pedido no banco de dados,
        incluindo datas de emissão, saída e gravação do log.

        Args:
            pedido_id: Número do pedido a ser consultado
            cursor: Objeto cursor pyodbc

        Returns:
            Dicionário com dados do banco ou None se não encontrado
        """
        try:
            # Query SQL atualizada
            query = """
                SELECT 
                    od_ref.ds_ref_fab AS od_ds_ref_fab,
                    oe_ref.ds_ref_fab AS oe_ds_ref_fab,
                    l.dt_emissao,
                    l.dtsaidaorig,
                    log.dtgravacao
                FROM lab_dados_os AS ldo
                LEFT JOIN referencia AS od_ref 
                    ON ldo.od_cd_referencia = od_ref.cd_referencia
                LEFT JOIN referencia AS oe_ref 
                    ON ldo.oe_cd_referencia = oe_ref.cd_referencia
                LEFT JOIN lab_os AS l
                    ON ldo.no_os = l.no_os
                LEFT JOIN logprocesso AS log
                    ON l.no_os = log.noos 
                    AND log.tpdoc = 'O'
                WHERE ldo.no_os = ?
                ORDER BY log.dtgravacao DESC
                LIMIT 1
            """

            logger.info(f"Consultando pedido: {pedido_id}")
            cursor.execute(query, (pedido_id,))
            resultado = cursor.fetchone()

            if resultado:
                dados_db = {
                    'referencia_od': resultado[0],
                    'referencia_oe': resultado[1],
                    'dt_emissao': resultado[2],
                    'dt_saida_origem': resultado[3],
                    'dt_gravacao_log': resultado[4],
                }
                logger.info(f"✓ Dados encontrados para pedido {pedido_id}")
                return dados_db
            else:
                logger.warning(f"Pedido {pedido_id} não encontrado no banco")
                return None

        except pyodbc.Error as e:
            logger.error(f"Erro na consulta SQL para pedido {pedido_id}: {e}")
            return None
        except Exception as e:
            logger.error(f"Erro inesperado na consulta: {e}")
            return None

    
    def mover_arquivo_processado(self, caminho_arquivo: str) -> bool:
        """
        Move arquivo processado para subpasta de histórico
        
        Args:
            caminho_arquivo: Caminho completo do arquivo a ser movido
            
        Returns:
            True se movido com sucesso, False caso contrário
        """
        try:
            arquivo = Path(caminho_arquivo)
            if not arquivo.exists():
                logger.warning(f"Arquivo não encontrado para mover: {arquivo.name}")
                return False
            
            # Criar nome único com timestamp para evitar sobrescrita
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            nome_destino = f"{arquivo.stem}_{timestamp}{arquivo.suffix}"
            destino = self.diretorio_processados / nome_destino
            
            # Mover arquivo
            shutil.move(str(arquivo), str(destino))
            logger.info(f"✓ Arquivo movido: {arquivo.name} -> processados/{nome_destino}")
            
            # Adicionar ao controle de processados
            self.arquivos_processados.add(arquivo.name)
            
            return True
            
        except Exception as e:
            logger.error(f"Erro ao mover arquivo {caminho_arquivo}: {e}")
            return False
    
    def atualizar_planilha(self, dados: List[Dict], sheet: gspread.Worksheet) -> List[str]:
        """
        Atualiza Google Sheets com os dados combinados célula por célula
        
        Args:
            dados: Lista de dicionários com dados completos
            sheet: Objeto worksheet do gspread
            
        Returns:
            Lista com caminhos dos arquivos processados com sucesso
        """
        arquivos_sucesso = []
        
        try:
            if not dados:
                logger.warning("Nenhum dado para atualizar na planilha")
                return arquivos_sucesso
            
            logger.info(f"Atualizando planilha com {len(dados)} registros...")
            
            # Obter todos os valores da planilha para determinar próxima linha disponível
            gsheets_lista_valores = sheet.get_all_values()
            linha_inicial = len(gsheets_lista_valores) + 1

            # Função auxiliar para converter datas
            def fmt(data):
                if isinstance(data, datetime):
                    return data.strftime("%d/%m/%Y %H:%M:%S")
                return data or ""
            
            # Processar cada registro individualmente
            for idx, item in enumerate(dados):
                linha_atual = linha_inicial + idx
                
                logger.info(f"Preenchendo linha {linha_atual} - Pedido: {item.get('pedido_id')}")
                
                # Atualizar célula por célula
                sheet.update_cell(linha_atual, 1, item.get('pedido_id'))
                sheet.update_cell(linha_atual, 2, fmt(item.get('dt_gravacao_log')))
                sheet.update_cell(linha_atual, 3, fmt(item.get('dt_emissao')))
                sheet.update_cell(linha_atual, 4, fmt(item.get('dt_saida_origem')))
                sheet.update_cell(linha_atual, 5, item.get('opticlick'))
                sheet.update_cell(linha_atual, 6, item.get('referencia_od'))
                sheet.update_cell(linha_atual, 7, item.get('referencia_oe'))
                sheet.update_cell(linha_atual, 8, item.get('lab_destino_site'))
                sheet.update_cell(linha_atual, 9, datetime.now().strftime('%d-%m-%Y %H:%M:%S'))
                
                # Adicionar arquivo à lista de sucesso
                arquivos_sucesso.append(item.get('caminho_completo'))
                
                # Pausa entre registros para evitar limite de taxa da API
                time.sleep(10)
                
                logger.info(f"✓ Linha {linha_atual} preenchida com sucesso")
            
            logger.info(f"✓ {len(arquivos_sucesso)} registros adicionados à planilha com sucesso")
            return arquivos_sucesso
            
        except Exception as e:
            logger.error(f"Erro ao atualizar planilha: {e}")
            return arquivos_sucesso  # Retorna os que foram processados até o erro
    
    def processar_ciclo(self) -> bool:
        """
        Executa um ciclo completo de processamento
        
        Returns:
            True se ciclo executado (com ou sem novos dados), False se erro crítico
        """
        logger.info("\n" + "=" * 60)
        logger.info(f"INICIANDO CICLO DE PROCESSAMENTO - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info("=" * 60)
        
        try:
            # 1. Ler arquivos JSON novos
            logger.info("\n[ETAPA 1/4] Lendo arquivos JSON novos...")
            dados_json = self.ler_jsons(self.diretorio_json)
            
            if not dados_json:
                logger.info("Nenhum arquivo novo para processar. Aguardando próximo ciclo...")
                return True
            
            # 2. Conectar ao banco de dados (se ainda não conectado)
            if not self.conexao_db or not self.cursor_db:
                logger.info("\n[ETAPA 2/4] Conectando ao banco de dados...")
                resultado_conexao = self.conectar_banco()
                
                if not resultado_conexao:
                    logger.error("Falha na conexão com banco. Tentando novamente no próximo ciclo.")
                    return True  # Continua o loop, mas não processa neste ciclo
                
                self.conexao_db, self.cursor_db = resultado_conexao
            else:
                logger.info("\n[ETAPA 2/4] Usando conexão existente com banco...")
                print("\n[ETAPA 2/4] Usando conexão existente com banco...")
            
            # 3. Consultar dados do banco e combinar
            logger.info("\n[ETAPA 3/4] Consultando dados no banco...")
            dados_completos = []
            
            for item in dados_json:
                pedido_id = item['pedido_id']

                
                dados_db = self.consultar_banco(pedido_id, self.cursor_db)
                
                # Combinar dados JSON + DB
                dados_combinados = {**item}
                if dados_db:
                    dados_combinados.update(dados_db)
                
                dados_completos.append(dados_combinados)
            
            # 4. Conectar ao Google Sheets (se ainda não conectado)
            if not self.sheet:
                logger.info("\n[ETAPA 4/4] Conectando ao Google Sheets...")
                self.sheet = self.conectar_google_sheets()
                
                if not self.sheet:
                    logger.error("Falha na conexão com Google Sheets. Tentando novamente no próximo ciclo.")
                    return True  # Continua o loop
            else:
                logger.info("\n[ETAPA 4/4] Usando conexão existente com Google Sheets...")
                print("\n[ETAPA 4/4] Usando conexão existente com Google Sheets...")
            
            # Atualizar planilha
            arquivos_processados = self.atualizar_planilha(dados_completos, self.sheet)
            
            # Mover arquivos processados com sucesso
            if arquivos_processados:
                logger.info("\nMovendo arquivos processados...")
                for arquivo in arquivos_processados:
                    self.mover_arquivo_processado(arquivo)
            
            logger.info("\n" + "=" * 60)
            logger.info(f"✓ CICLO CONCLUÍDO - Processados: {len(arquivos_processados)} arquivos")
            logger.info("=" * 60)
            return True
                
        except Exception as e:
            logger.error(f"Erro crítico no ciclo de processamento: {e}")
            # Resetar conexões em caso de erro
            self.conexao_db = None
            self.cursor_db = None
            self.sheet = None
            return True  # Continua tentando nos próximos ciclos
    
    def iniciar_monitoramento(self):
        """
        Inicia monitoramento contínuo do diretório
        Loop infinito que executa processamento em intervalos regulares
        """
        logger.info("\n" + "=" * 80)
        logger.info("INICIANDO MONITORAMENTO CONTÍNUO")
        logger.info("=" * 80)
        logger.info(f"Diretório monitorado: {self.diretorio_json}")
        logger.info(f"Intervalo de verificação: {self.intervalo_segundos} segundos")
        logger.info(f"Planilha destino: {self.nome_planilha}")
        logger.info(f"Arquivos processados serão movidos para: {self.diretorio_processados}")
        logger.info("=" * 80)
        logger.info("\nPressione Ctrl+C para interromper o monitoramento\n")
        
        ciclo_numero = 0
        
        try:
            while True:
                ciclo_numero += 1
                logger.info(f"\n{'='*60}\n CICLO #{ciclo_numero}\n{'='*60}")
                
                # Executar ciclo de processamento
                self.processar_ciclo()
                
                # Aguardar próximo ciclo
                logger.info(f"\nAguardando {self.intervalo_segundos} segundos até próximo ciclo...")
                time.sleep(self.intervalo_segundos)
                
        except KeyboardInterrupt:
            logger.info("\n\n" + "=" * 80)
            logger.info("INTERRUPÇÃO MANUAL DETECTADA (Ctrl+C)")
            logger.info("=" * 80)
            logger.info("Encerrando monitoramento de forma segura...")
            print("\n\n" + "=" * 80)
            print("INTERRUPÇÃO MANUAL DETECTADA (Ctrl+C)")
            
        finally:
            # Fechar conexões
            if self.cursor_db:
                self.cursor_db.close()
                logger.info("✓ Cursor do banco encerrado")
            if self.conexao_db:
                self.conexao_db.close()
                logger.info("✓ Conexão com banco encerrada")
            
            logger.info("\n" + "=" * 80)
            logger.info(f"📊 ESTATÍSTICAS FINAIS:")
            logger.info(f"   - Total de ciclos executados: {ciclo_numero}")
            logger.info(f"   - Total de arquivos processados: {len(self.arquivos_processados)}")
            logger.info("=" * 80)
            logger.info("✓ Monitoramento encerrado com sucesso\n")
    
    def executar(self) -> bool:
        """
        Executa o fluxo completo de automação
        
        Returns:
            True se execução foi bem-sucedida, False caso contrário
        """
        logger.info("=" * 60)
        logger.info("INICIANDO PROCESSO DE AUTOMAÇÃO")
        logger.info("=" * 60)
        
        try:
            # 1. Ler arquivos JSON
            logger.info("\n[ETAPA 1/4] Lendo arquivos JSON...")
            dados_json = self.ler_jsons(self.diretorio_json)
            
            if not dados_json:
                logger.error("Nenhum dado JSON foi lido. Abortando processo.")
                return False
            
            # 2. Conectar ao banco de dados
            logger.info("\n[ETAPA 2/4] Conectando ao banco de dados...")
            resultado_conexao = self.conectar_banco()
            
            if not resultado_conexao:
                logger.error("Falha na conexão com banco. Abortando processo.")
                return False
            
            self.conexao_db, self.cursor_db = resultado_conexao
            
            # 3. Consultar dados do banco e combinar
            logger.info("\n[ETAPA 3/4] Consultando dados no banco...")
            dados_completos = []
            
            for item in dados_json:
                pedido_id = item['pedido_id']
                dados_db = self.consultar_banco(pedido_id, self.cursor_db)
                
                # Combinar dados JSON + DB
                dados_combinados = {**item}
                if dados_db:
                    dados_combinados.update(dados_db)
                
                dados_completos.append(dados_combinados)
            
            # 4. Conectar ao Google Sheets e atualizar
            logger.info("\n[ETAPA 4/4] Atualizando Google Sheets...")
            self.sheet = self.conectar_google_sheets()
            
            if not self.sheet:
                logger.error("Falha na conexão com Google Sheets. Abortando processo.")
                return False
            
            sucesso = self.atualizar_planilha(dados_completos, self.sheet)
            
            if sucesso:
                logger.info("\n" + "=" * 60)
                logger.info("✓ PROCESSO CONCLUÍDO COM SUCESSO!")
                logger.info("=" * 60)
                return True
            else:
                logger.error("\n" + "=" * 60)
                logger.error("✗ PROCESSO CONCLUÍDO COM ERROS")
                logger.error("=" * 60)
                return False
                
        except Exception as e:
            logger.error(f"Erro crítico no processo de automação: {e}")
            return False
            
        finally:
            # Fechar cursor e conexão com banco
            if self.cursor_db:
                self.cursor_db.close()
                logger.info("Cursor do banco encerrado")
            if self.conexao_db:
                self.conexao_db.close()
                logger.info("Conexão com banco encerrada")


def main():
    """Função principal de execução"""
    
    # Configurações
    load_dotenv()

    DIRETORIO_JSON = os.getenv('DIRETORIO_JSON')
    NOME_WORKSHEET = os.getenv('GOOGLE_WORKSHEET_NAME')
    INTERVALO_SEGUNDOS = int(os.getenv('INTERVALO_SEGUNDOS', '300'))

    
    # Criar instância
    automacao = AutomacaoDados(
        diretorio_json=DIRETORIO_JSON,
        nome_planilha=NOME_WORKSHEET,
        intervalo_segundos=INTERVALO_SEGUNDOS
    )
    
    # Iniciar monitoramento contínuo
    automacao.iniciar_monitoramento()

if __name__ == "__main__":
    main()
