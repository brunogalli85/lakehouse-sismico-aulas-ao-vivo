# lakehouse-sismico-aulas-ao-vivo
Pipeline medalhão de terremotos no Databriks

## Deploy com Databricks Asset Bundles

O projeto é um bundle (`databricks.yml`) com um job serverless que roda o pipeline inteiro:

```
bronze_usgs ─► silver_usgs ─┐
                            ├─► silver_emsc ─► gold ─► gold_desafio
bronze_emsc ────────────────┘
```

| Arquivo | Conteúdo |
|---|---|
| `databricks.yml` | nome do bundle, variáveis (`ano`, `extrair`) e targets `dev` / `prod` |
| `resources/sismos_pipeline.job.yml` | definição do job `pipeline_terremotos` |

### Pré-requisitos

- Databricks CLI ≥ 0.218 (`databricks --version`)
- Login no workspace: `databricks auth login --profile lakehouse --host https://dbc-e9700a43-3797.cloud.databricks.com`

### Comandos

```bash
databricks bundle validate                 # confere a configuração
databricks bundle deploy                   # envia notebooks e cria o job (target dev)
databricks bundle run pipeline_terremotos      # executa o pipeline
databricks bundle run pipeline_terremotos --params ano=2024,extrair=nao
databricks bundle deploy -t prod           # deploy de produção (agendamento diário 06:00) 
databricks bundle destroy                  # remove o que o bundle criou
```

No target `dev` o job ganha o prefixo `[dev <usuário>]` e o agendamento fica pausado.
