from leitura_dados import ler_dados
from tratamento_dados import tratar_dados
from pyspark.sql.functions import  sum, avg, count, desc,round, format_number, regexp_replace

caminho_csv = "dados/pagamentos.csv"

df = ler_dados(caminho_csv)

df_tratado = tratar_dados(df)

df_tratado.show(5)
df_tratado.printSchema()

df_tratado.agg(
    round(sum("valor_parcela"),2).alias("total_pago"),
    round(avg("valor_parcela"),2).alias("media_pagamento")   
).show()

# Aplicando a formatação no Top 5 por UF
df_tratado.groupBy("UF") \
    .agg(sum("valor_parcela").alias("total_pago_numerico")) \
    .orderBy("total_pago_numerico", ascending=False) \
    .limit(5) \
    .withColumn("total_pago_formatado", 
        regexp_replace(
            regexp_replace(
                regexp_replace(format_number("total_pago_numerico", 2), r',', 'X'), 
                r'\.', ','), 
                r'X', '.')
    ) \
    .select("UF", "total_pago_formatado") \
    .show(truncate=False)

ranking_favorecido = df_tratado.groupBy("cpf_favorecido", "nome_favorecido")\
    .agg(
        sum("valor_parcela").alias("valor_total_acumulado"),
        count("valor_parcela").alias("quantidade_parcela")
    )\
    .orderBy(desc("valor_total_acumulado"))

print("Ranking dos 5 primeiros com valores acumulados")
ranking_favorecido.show(5, truncate=False)

def analise_parcelas_por_pessoas(df, cpf, nome):
    
    df_pessoa = (
        df.filter((df.cpf_favorecido == cpf) & (df.nome_favorecido == nome))\
        .orderBy("ano_competencia", "mes_competencia"))
    resumo = (
        df_pessoa.agg(
            count("*").alias("quantidade_parcelas"),
            sum("valor_parcela").alias("total_recebido"),
            avg("valor_parcela").alias("valor_medio_parcela")
        )
        )
    return df_pessoa , resumo

cpf_exemplo = "***.600.238-**"
nome = "CRISTIANE FERNANDES DA SILVA"

df_pessoa, resumo_pessoa = analise_parcelas_por_pessoas(df_tratado, cpf_exemplo, nome)

df_pessoa.show()
resumo_pessoa.show()
