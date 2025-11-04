from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    access_token: str
    reconnect_delay: int = 5
    max_reconnect_attempts: int = 10

    class Config:
        env_file = ".env"

settings = Settings()
