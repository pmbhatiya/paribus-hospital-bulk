from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    hospital_directory_base_url: str = "https://hospital-directory.onrender.com"
    http_timeout_seconds: float = 15.0
    create_concurrency: int = 5


settings = Settings()


