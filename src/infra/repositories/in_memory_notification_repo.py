import threading
from src.domain.enums.notification import NotificationStatus


class InMemoryNotificationRepo:

    def __init__(self):
        self.notifications = []
        self.__lock = threading.Lock()

    def save(self, notification):
        with self.__lock:
            self.notifications.append(notification)
            return notification

    def get_by_trace_id(self, trace_id: str):
        with self.__lock:
            return [n for n in self.notifications if n['traceId'] == trace_id]
    
    def update_status(self, trace_id: str, status: NotificationStatus):
        with self.__lock:
            for notification in self.notifications:
                if notification['traceId'] == trace_id:
                    notification['status'] = status.value
                    return [notification]
            return []
    