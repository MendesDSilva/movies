# Design do pipeline Medalhão de filmes

## Objetivo

Construir um pipeline local e idempotente que ingere `data/IMDbMovies.csv`, produz artefatos Parquet nas camadas Bronze e Silver e publica exclusivamente tabelas analíticas Gold em `data/gold/projeto_gold.duckdb` para consumo no Power BI.

## Perfil da fonte

O arquivo encontrado é `data/IMDbMovies.csv`, codificado em UTF-8 com BOM e delimitado por vírgula. Ele contém 9.083 registros e 14 colunas: `Title`, `Summary`, `Director`, `Writer`, `Main Genres`, `Motion Picture Rating`, `Runtime`, `Release Year`, `Rating`, `Number of Ratings`, `Budget`, `Gross in US & Canada`, `Gross worldwide` e `Opening Weekend Gross in US & Canada`.

Há listas separadas por vírgula em géneros, diretores e roteiristas. Duração usa formatos como `2h 38m`; nota usa `/10`; contagem de avaliações usa sufixos como `K`; valores financeiros estão sinalizados com `$`; e a bilheteria de estreia combina valor e data, como `$20,638,887Nov 26, 2023`. Existem nulos em diversos atributos e uma linha excedente duplicada pela chave de negócio aprovada.

## Arquitetura e fluxo

`CSV -> Bronze/Parquet -> Silver/Parquet -> validações -> Gold/DuckDB -> Power BI`

- Bronze: PySpark lê o CSV com opções centralizadas no YAML, preserva todas as colunas como texto, adiciona `arquivo_origem` e `data_hora_ingestao` e sobrescreve `data/bronze`.
- Silver: PySpark lê a Bronze, normaliza nomes e valores, converte tipos, exclui com métrica explícita os registros sem título ou ano, deduplica e sobrescreve `data/silver`.
- Qualidade: validações críticas bloqueiam a publicação quando o dataset está vazio, a chave é inválida ou duplicada, o schema diverge ou regras de domínio são violadas.
- Gold: DuckDB lê diretamente os arquivos Parquet Silver e recria atomicamente as tabelas analíticas no arquivo final.

O orquestrador cria uma única `SparkSession` local e sempre executa `spark.stop()` em bloco `finally`. Cada etapa registra início, fim, duração, contagens e falhas.

## Silver

O grão é um filme identificado pela chave de negócio normalizada `titulo + ano_lancamento + diretor`. A chave técnica `id_filme` será SHA-256 dessa composição, usando expressões nativas do Spark. A ausência de diretor será representada por string vazia apenas durante o cálculo do hash, sem imputar o atributo publicado.

A deduplicação ordenará registros da mesma chave de negócio pela quantidade de atributos não nulos, em ordem decrescente, e usará o hash do registro completo como desempate estável. Assim, o registro mais completo é preservado deterministicamente.

Transformações:

- `Title`, `Summary`, `Director`, `Writer`, `Main Genres` e `Motion Picture Rating` tornam-se `titulo`, `sinopse`, `diretor`, `roteirista`, `generos` e `classificacao_indicativa`.
- Espaços externos e sequências excedentes são normalizados; strings vazias tornam-se nulas.
- `Runtime` torna-se `duracao_minutos` inteira.
- `Release Year` torna-se `ano_lancamento` inteiro.
- `Rating` torna-se `nota_imdb` decimal.
- `Number of Ratings` torna-se `quantidade_avaliacoes` inteira, expandindo `K`, `M` e valores simples.
- Campos monetários tornam-se decimais em USD: `orcamento_usd`, `bilheteria_eua_canada_usd`, `bilheteria_mundial_usd` e `bilheteria_abertura_eua_canada_usd`.
- A data concatenada ao valor de abertura torna-se `data_abertura_eua_canada` do tipo date.
- Os metadados `arquivo_origem` e `data_hora_ingestao` são preservados.

Não haverá conversão cambial: o símbolo presente na fonte sustenta apenas a interpretação de USD, coerente com os nomes das colunas. Valores inválidos serão nulos, contabilizados no log e sujeitos às validações de domínio aplicáveis.

## Modelo Gold

### Processo e grão

O processo analítico é o catálogo e desempenho comercial/de audiência de filmes. `dim_filme` terá uma linha por `id_filme`. Tabelas-ponte terão uma linha por associação única entre filme e entidade multivalorada. Os marts terão uma linha por ano ou por género.

### Tabelas

- `dim_filme`: atributos descritivos, classificação, duração, nota, quantidade de avaliações, valores financeiros e datas.
- `dim_genero` e `ponte_filme_genero`: géneros normalizados e relação N:N com filmes.
- `dim_diretor` e `ponte_filme_diretor`: diretores e relação N:N.
- `dim_roteirista` e `ponte_filme_roteirista`: roteiristas e relação N:N.
- `mart_filmes_por_ano`: quantidade de filmes, médias de duração e nota, avaliações e somas financeiras por ano.
- `mart_desempenho_por_genero`: quantidade de filmes, médias de nota e duração, avaliações e somas financeiras por género. Métricas financeiras são atribuídas integralmente a cada género do filme; essa característica será documentada para impedir soma entre géneros como total global.
- `vw_dicionario_dados`: catálogo derivado de `information_schema.columns`, com tabela, coluna, tipo e descrição mantida por mapeamento SQL.

As chaves das dimensões multivaloradas também serão hashes determinísticos do valor normalizado. Não haverá SCD, pois a fonte é um snapshot sem histórico de alterações.

## Qualidade e falhas

Regras críticas:

- dataset Silver não vazio;
- registros sem título ou ano são excluídos antes da publicação e contabilizados no log;
- `id_filme` não nulo e único;
- nenhuma duplicidade pela chave de negócio;
- tipos publicados iguais ao contrato esperado;
- `ano_lancamento` entre 1800 e o ano corrente mais 5;
- `nota_imdb` entre 0 e 10;
- duração, contagens e valores monetários não negativos;
- classificações permanecem abertas aos valores encontrados, sem lista fechada inventada.

Serão registradas contagens de entrada e saída, registros excluídos por chave inválida, linhas removidas na deduplicação, nulos por coluna tipada e violações. Uma falha crítica lançará exceção com a regra, a contagem de violações e uma mensagem acionável. A única exclusão aprovada é a de registros sem título ou ano, pois não é possível formar a chave de negócio; não haverá outros descartes silenciosos nem quarentena.

## Configuração e interfaces

`config/pipeline.yaml` centralizará raiz de dados, arquivo fonte, destinos Bronze/Silver/Gold, nome do banco, encoding, delimitador, modo de escrita e parâmetros locais do Spark. A leitura produzirá dataclasses imutáveis e validará campos obrigatórios, tipos e caminhos relativos à raiz do projeto.

As transformações serão funções testáveis que recebem e retornam DataFrames. I/O e sequência ficarão no pipeline; configuração e logging ficarão em utilitários; regras de qualidade ficarão isoladas em `quality`.

## Testes

- Configuração: carregamento válido, resolução de caminhos e rejeição de configuração ausente/inválida.
- Silver: nomes, trim/nulos, duração, nota, contagem abreviada, moeda/data de abertura, hash e deduplicação determinística.
- Gold: criação em DuckDB temporário, leitura direta de Parquet, lista de tabelas, contagens das pontes e agregações dos marts.

Os testes usarão diretórios temporários e dados sintéticos pequenos. A suíte não dependerá do CSV real.

## Idempotência e publicação

Bronze e Silver usam escrita Spark em modo overwrite. O banco Gold será construído em arquivo temporário no mesmo diretório e substituído no final somente após criação e validação de todas as tabelas; isso evita deixar um banco parcialmente publicado. Reexecuções produzem o mesmo modelo lógico, ressalvado o timestamp de ingestão.

## Premissas e limitações

- A chave de negócio aprovada é `título + ano de lançamento + diretor`.
- Quando duplicada, vence a linha mais completa, com desempate determinístico.
- Listas internas usam vírgula como separador conforme os valores observados.
- Campos com `$` são tratados como USD; não há conversão cambial.
- Totais por género repetem métricas de filmes multigénero e não devem ser somados entre géneros.
- O ano 2027 observado é aceito pela tolerância de cinco anos para títulos futuros.
- A execução local requer Java compatível com PySpark. No ambiente atualmente inspecionado, Java e as dependências Python ainda não estão instalados; isso será tratado ou reportado na etapa de execução.
