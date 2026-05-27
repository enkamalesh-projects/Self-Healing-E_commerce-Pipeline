import time
from collections import OrderedDict

class TTLIdempotencyStore:
    def __init__(self, ttl_seconds: int = 3600):
        self.ttl_seconds = ttl_seconds
        self.store: OrderedDict[str, float] = OrderedDict()
    
    def seen(self, key: str) -> bool:
        now = time.time()
        # Cleanup expired entries
        expired = [k for k, t in self.store.items() if now - t > self.ttl_seconds]
        for k in expired:
            del self.store[k]
        
        if key in self.store:
            return True
        
        self.store[key] = now
        return False
