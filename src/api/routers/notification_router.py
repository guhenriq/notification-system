from fastapi import APIRouter
from src.api.schemas import (
    Notification, 
    NotificationResponse, 
    NotificationStatusResponse
)
from src.controllers import (
    send_notification_controller, 
    get_notification_status_controller
)

router = APIRouter()


@router.post("/notificar", response_model=NotificationResponse, status_code=202)
async def send_notification(notification: Notification):
    return await send_notification_controller.handle(notification)


@router.get("/status/{trace_id}", response_model=NotificationStatusResponse, status_code=200)
async def get_notification_status(trace_id: str):
    return await get_notification_status_controller.handle(trace_id)
