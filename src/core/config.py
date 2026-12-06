from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    PROJECT_NAME: str = 'Ateliê Digital - Log Service'
    SERVICE_NAME: str = 'atelie-logs'
    ENVIRONMENT: str = 'development'
    DESCRIPTION: str = 'Serviço de registro de logs'
    VERSION: str = '0.1.0'

    DATABASE_URL: str
    DATABASE_SCHEMA: str

    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 10
    DB_POOL_TIMEOUT_SECONDS: float = 30.0
    DB_POOL_RECYCLE_SECONDS: int = 1800
    DB_STATEMENT_TIMEOUT_MS: int = 15000
    DB_SLOW_QUERY_THRESHOLD_SECONDS: float = 0.25

    MESSAGING_URL: str
    MESSAGING_RETRY_DELAY_MS: int = 30000
    MESSAGING_MAX_ATTEMPTS: int = 10

    MIDDLEWARE_STARTLETTE: str
    NAME_ADMIN: str
    PASSWORD_ADMIN: str

    # Porta de gerenciamento (health + /metrics), só na rede interna do Docker.
    MANAGEMENT_ENABLED: bool = True
    MANAGEMENT_HOST: str = '0.0.0.0'
    MANAGEMENT_PORT: int = 8081
    HEALTH_DB_TIMEOUT_SECONDS: float = 2.0
    HEALTH_DB_CHECK_INTERVAL_SECONDS: float = 15.0
    OBS_MONITOR_PASSWORD: str = ''

    model_config = SettingsConfigDict(
        env_file='.env', env_file_encoding='utf-8', extra='ignore'
    )


settings = Settings()
