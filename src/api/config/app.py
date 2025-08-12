from fastapi import FastAPI
from src.api.routers.notification_router import router as notification_router


PREFIX = "/api"

app = FastAPI()


@app.get(PREFIX)
def health_check():
    return {"message": "OK"}


app.include_router(notification_router, prefix=f"{PREFIX}/notificacao")
