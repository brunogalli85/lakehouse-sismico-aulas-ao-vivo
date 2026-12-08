-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05_gold_desafio · com que força e onde
-- MAGIC
-- MAGIC **Lakehouse Sísmico · desafio 3**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Entra** | `sismos.silver.eventos` · as duas fontes |
-- MAGIC | **Sai** | `sismos.gold.terremotos_por_magnitude` · 1 linha por grau inteiro **e por fonte** |
-- MAGIC | | `sismos.gold.terremotos_por_regiao` · 1 linha por região **e por fonte** |
-- MAGIC | **Filtro** | só `tipo = 'earthquake'` |
-- MAGIC | **Regra** | `CREATE OR REPLACE`: as duas Gold são recalculadas inteiras a cada execução |
-- MAGIC
-- MAGIC O notebook 04 respondeu **com que frequência**. Este responde as outras duas partes que cabem numa Gold:
-- MAGIC **com que força** (distribuição por grau de magnitude) e **onde** (contagem por região).
-- MAGIC
-- MAGIC Linguagem padrão SQL: nenhuma célula em Python.
-- MAGIC
-- MAGIC > **Suposição:** a coluna de profundidade da Silver se chama `profundidade_km`. Se o nome for outro, troque
-- MAGIC > na seção 3.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS sismos;
CREATE SCHEMA  IF NOT EXISTS sismos.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Com que força: terremotos por grau de magnitude e por fonte
-- MAGIC O grau é a parte inteira da magnitude: `floor(4,7) = 4`, então o grau 4 junta tudo de 4,0 a 4,9.
-- MAGIC
-- MAGIC O percentual é **dentro da fonte**: o grau 3 do EMSC é comparado com o total do EMSC, e não com a soma das
-- MAGIC duas fontes. Para isso, a função de janela `sum(count(*)) OVER (PARTITION BY fonte)` calcula o total de cada
-- MAGIC fonte sem desfazer o `GROUP BY`. A janela roda **depois** da agregação, por isso dá para somar um `count(*)`.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
COMMENT 'Terremotos por grau inteiro de magnitude (floor) e por fonte, com o percentual de cada grau dentro da sua fonte. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
AS
SELECT CAST(floor(magnitude) AS INT)                                      AS grau,
       fonte,
       count(*)                                                           AS terremotos,
       round(100 * count(*) / sum(count(*)) OVER (PARTITION BY fonte), 2) AS pct_na_fonte
FROM sismos.silver.eventos
WHERE tipo = 'earthquake'
GROUP BY ALL;

SELECT * FROM sismos.gold.terremotos_por_magnitude ORDER BY fonte, grau;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Lado a lado fica mais fácil de ler. O esperado: no EMSC, os graus 2 e 3 pesam muito mais, porque as redes
-- MAGIC regionais europeias registram terremoto pequeno que o USGS não cataloga fora dos EUA. Do grau 5 para cima, os
-- MAGIC números absolutos ficam perto. É o **viés de detecção** do notebook 04, agora medido grau a grau.

-- COMMAND ----------

SELECT grau,
       sum(terremotos)   FILTER (WHERE fonte = 'usgs') AS usgs,
       sum(pct_na_fonte) FILTER (WHERE fonte = 'usgs') AS usgs_pct,
       sum(terremotos)   FILTER (WHERE fonte = 'emsc') AS emsc,
       sum(pct_na_fonte) FILTER (WHERE fonte = 'emsc') AS emsc_pct
FROM sismos.gold.terremotos_por_magnitude
GROUP BY grau
ORDER BY grau

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Onde: tirando a região de dentro do texto
-- MAGIC Cada fonte escreve o `lugar` de um jeito:
-- MAGIC
-- MAGIC | Fonte | Exemplo | Padrão |
-- MAGIC |---|---|---|
-- MAGIC | USGS | `140 km E of Petropavlovsk-Kamchatsky, Russia` | distância + cidade + **país ou estado** depois da última vírgula |
-- MAGIC | USGS | `2025 Kamchatka Peninsula, Russia Earthquake` | evento com nome: ano no começo, `Earthquake` no fim |
-- MAGIC | USGS | `south of the Fiji Islands` | sem vírgula: só a região |
-- MAGIC | EMSC | `TARAPACA, CHILE` | região Flinn-Engdahl, maiúsculas, país depois da vírgula |
-- MAGIC | EMSC | `OFF EAST COAST OF KAMCHATKA` | sem vírgula, com prefixo de posição |
-- MAGIC | EMSC | `FIJI IS. REG.` | abreviado |
-- MAGIC
-- MAGIC **Até onde normalizar (a decisão):**
-- MAGIC - A região é o **último trecho depois da vírgula** (`split` + `element_at(..., -1)`), que quase sempre é o país,
-- MAGIC   o estado americano ou uma grande região oceânica. A cidade e a distância não interessam à resseguradora.
-- MAGIC - Tiro o ruído com `regexp_replace`: distância (`140 km E of`), ano e `Earthquake` do USGS; prefixos de posição
-- MAGIC   (`OFF`, `NEAR`, `COAST OF`, `SOUTHERN`...) e abreviações (`IS.`, `REG.`, `PEN.`) do EMSC.
-- MAGIC - Ponho as duas fontes em `Iniciais Maiúsculas`, para a mesma região se parecer nas duas.
-- MAGIC - **Não** tento casar 100% o vocabulário do USGS com o do EMSC. O USGS diz `Russia`, o EMSC às vezes diz
-- MAGIC   `Kamchatka`. Casar tudo exigiria uma tabela de-para ou usar latitude e longitude, e isso é trabalho de
-- MAGIC   dimensão, não de `CASE`. Faço só o caso que importa para a pergunta: Kamchatka vira `Russia`.
-- MAGIC
-- MAGIC A regra fica numa view temporária para dar para inspecionar antes de agregar.
-- MAGIC
-- MAGIC As expressões regulares usam `[0-9]` e `[.]` em vez de `\d` e `\.`: assim não dependem de como o Spark trata a
-- MAGIC barra invertida dentro da string.

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW eventos_com_regiao AS
WITH limpo AS (
  SELECT *,
         CASE fonte
           -- USGS: tira a distância do começo, depois pega o último trecho e limpa o nome do evento
           WHEN 'usgs' THEN
             trim(regexp_replace(regexp_replace(
               element_at(split(regexp_replace(lugar, '^[0-9.]+ km [NSEW]+ of ', ''), ','), -1),
               ' Earthquake$', ''), '^[0-9]{4} ', ''))
           -- EMSC: expande abreviações, pega o último trecho e tira prefixos e sufixos de posição
           WHEN 'emsc' THEN
             trim(regexp_replace(regexp_replace(regexp_replace(
               element_at(split(
                 regexp_replace(regexp_replace(regexp_replace(upper(lugar),
                   'IS[.]',  'ISLANDS'),
                   'REG[.]', 'REGION'),
                   'PEN[.]', 'PENINSULA'),
                 ','), -1),
               '^ *(OFF|NEAR) (THE )?((NORTH|SOUTH|EAST|WEST)+ )?(COAST OF )?', ''),
               '^ *(NORTHERN|SOUTHERN|EASTERN|WESTERN|CENTRAL) ', ''),
               ' REGION$', ''))
         END AS trecho
  FROM sismos.silver.eventos
  WHERE tipo = 'earthquake'
)
SELECT *,
       CASE
         WHEN trecho IS NULL OR trecho = ''          THEN 'Desconhecida'
         WHEN upper(trecho) LIKE '%KAMCHATKA%'      THEN 'Russia'
         WHEN fonte = 'usgs' AND trecho = 'CA'      THEN 'California'
         WHEN fonte = 'usgs' AND trecho = 'B.C., MX' THEN 'Mexico'
         ELSE initcap(lower(trecho))
       END AS regiao
FROM limpo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Conferência da regra: os textos originais mais frequentes e a região que cada um virou. Se aparecer algo
-- MAGIC estranho aqui (uma cidade no lugar do país, uma abreviação sobrando), ajuste o `CASE` acima e rode de novo.

-- COMMAND ----------

SELECT fonte, lugar, regiao, count(*) AS n
FROM eventos_com_regiao
GROUP BY ALL
ORDER BY n DESC
LIMIT 50

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Onde: terremotos por região e por fonte
-- MAGIC Mesma lógica do notebook 04: `fonte` no grão, `count_if` para a contagem de magnitude 5 ou mais.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
COMMENT 'Terremotos por região e por fonte: total, magnitude 5 ou mais, magnitude máxima e profundidade média (km). Região = último trecho do campo lugar, normalizado por fonte; os nomes não são idênticos entre USGS e EMSC. Não some as fontes. Origem: sismos.silver.eventos, tipo = earthquake'
AS
SELECT regiao,
       fonte,
       count(*)                       AS terremotos,
       count_if(magnitude >= 5)       AS m5_ou_mais,
       max(magnitude)                 AS magnitude_max,
       round(avg(profundidade_km), 1) AS profundidade_media_km
FROM eventos_com_regiao
GROUP BY ALL;

SELECT * FROM sismos.gold.terremotos_por_regiao ORDER BY fonte, terremotos DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Para a resseguradora, o que interessa é onde há terremoto **forte**. Ordenando por magnitude 5 ou mais, o viés
-- MAGIC de detecção some e as duas fontes passam a contar quase a mesma história.

-- COMMAND ----------

SELECT fonte, regiao, terremotos, m5_ou_mais, magnitude_max, profundidade_media_km
FROM sismos.gold.terremotos_por_regiao
WHERE m5_ou_mais > 0
ORDER BY m5_ou_mais DESC, fonte
LIMIT 30

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Conferências
-- MAGIC Por fonte, as três Gold têm que somar o mesmo que a Silver filtrada. Se uma regra de região jogar linhas fora,
-- MAGIC ou se um grau ficar de fora, a soma denuncia. `bate` tem que dar `true` nas duas linhas.

-- COMMAND ----------

WITH silver AS (
  SELECT fonte, count(*) AS na_silver
  FROM sismos.silver.eventos
  WHERE tipo = 'earthquake'
  GROUP BY fonte
),
por_mes AS (
  SELECT fonte, sum(terremotos) AS gold_mes
  FROM sismos.gold.terremotos_por_mes
  GROUP BY fonte
),
por_magnitude AS (
  SELECT fonte, sum(terremotos) AS gold_magnitude, round(sum(pct_na_fonte), 1) AS soma_pct
  FROM sismos.gold.terremotos_por_magnitude
  GROUP BY fonte
),
por_regiao AS (
  SELECT fonte, sum(terremotos) AS gold_regiao
  FROM sismos.gold.terremotos_por_regiao
  GROUP BY fonte
)
SELECT s.fonte,
       s.na_silver,
       m.gold_mes,
       g.gold_magnitude,
       r.gold_regiao,
       g.soma_pct,
       s.na_silver = m.gold_mes
         AND s.na_silver = g.gold_magnitude
         AND s.na_silver = r.gold_regiao AS bate
FROM silver s
LEFT JOIN por_mes       m ON s.fonte = m.fonte
LEFT JOIN por_magnitude g ON s.fonte = g.fonte
LEFT JOIN por_regiao    r ON s.fonte = r.fonte
ORDER BY s.fonte

-- COMMAND ----------

-- MAGIC %md
-- MAGIC `soma_pct` deve dar 100 em cada fonte (pode variar um centésimo por causa do arredondamento).
-- MAGIC
-- MAGIC Rode o notebook de novo: as tabelas são recriadas, os números não mudam e `DESCRIBE HISTORY` ganha uma versão
-- MAGIC por execução.

-- COMMAND ----------

DESCRIBE HISTORY sismos.gold.terremotos_por_regiao