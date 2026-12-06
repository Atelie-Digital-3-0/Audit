FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

# Copia os arquivos de configuração 
COPY pyproject.toml uv.lock ./

# Instala as dependências no sistema do container usando o uv
# Instala exatamente as versões do uv.lock; o build falha se o lock estiver desatualizado
RUN uv export --locked --no-dev --no-emit-project -o /tmp/requirements.txt \
    && uv pip install --system --no-cache -r /tmp/requirements.txt

# Copia o restante do projeto
COPY . .


RUN sed -i 's/\r$//' entrypoint.sh

# Permissão para o script de entrada
RUN chmod +x entrypoint.sh

EXPOSE 8000 8081

ENTRYPOINT ["sh", "entrypoint.sh"]
