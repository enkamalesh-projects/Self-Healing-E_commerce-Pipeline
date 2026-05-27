import requests
import json
from src.shared.core.config import get_settings
from src.shared.core.logging import configure_logging

log = configure_logging("nvidia-client")

class NvidiaReasoner:
    def __init__(self):
        self.settings = get_settings()
        self.api_key = self.settings.nvidia_api_key
        self.endpoint = self.settings.nvidia_endpoint
    
    def generate_json(self, system_prompt: str, context: dict) -> dict | None:
        if not self.api_key:
            log.warning("NVIDIA_API_KEY not set; skipping LLM inference")
            return None
        
        try:
            headers = {
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json"
            }
            payload = {
                "model": self.settings.nvidia_model,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": json.dumps(context)}
                ],
                "temperature": 0.2,
                "top_p": 0.7,
                "max_tokens": 500
            }
            
            response = requests.post(
                f"{self.endpoint}/chat/completions",
                headers=headers,
                json=payload,
                timeout=10
            )
            
            if response.status_code == 200:
                result = response.json()
                content = result.get("choices", [{}])[0].get("message", {}).get("content", "{}")
                return json.loads(content)
            else:
                log.warning(f"NVIDIA API error: {response.status_code}")
                return None
        except Exception as e:
            log.warning(f"NVIDIA inference failed: {e}")
            return None
