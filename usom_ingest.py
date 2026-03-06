import json
import random
import time
from typing import Iterator, Dict, Any, Optional

import requests


class USOMIngest:
    def __init__(self):
        self.BASE_URL = "https://www.usom.gov.tr/api/address/index"
        self.headers = {
            "accept": "application/json",
            "user-agent": "USOMIngest/1.0 (+contact: you@example.com)",
        }
        self.session = requests.Session()
        self.params = {}  
        self.page_count = self.get_page_count()

    def _request_with_backoff(
        self,
        params: dict,
        timeout: int = 30,
        max_retries: int = 8,
        base_sleep: float = 1.0,
        max_sleep: float = 60.0,
    ) -> requests.Response:

        last_exc: Optional[Exception] = None

        for attempt in range(max_retries):
            try:
                r = self.session.get(
                    self.BASE_URL,
                    params=params,
                    headers=self.headers,
                    timeout=timeout,
                )

                if r.status_code == 429:
                    retry_after = r.headers.get("Retry-After")
                    if retry_after and retry_after.isdigit():
                        sleep_s = min(int(retry_after), max_sleep)
                    else:

                        sleep_s = min(base_sleep * (2 ** attempt), max_sleep)
                        sleep_s += random.uniform(0, 0.75)

                    print(f"[429] Rate limited. Sleeping {sleep_s:.2f}s (attempt {attempt+1}/{max_retries})")
                    time.sleep(sleep_s)
                    continue
                
                if 500 <= r.status_code <= 599:
                    sleep_s = min(base_sleep * (2 ** attempt), max_sleep) + random.uniform(0, 0.75)
                    print(f"[{r.status_code}] Server error. Sleeping {sleep_s:.2f}s (attempt {attempt+1}/{max_retries})")
                    time.sleep(sleep_s)
                    continue

                return r 

            except (requests.Timeout, requests.ConnectionError) as e:
                last_exc = e
                sleep_s = min(base_sleep * (2 ** attempt), max_sleep) + random.uniform(0, 0.75)
                print(f"[NET] {e}. Sleeping {sleep_s:.2f}s (attempt {attempt+1}/{max_retries})")
                time.sleep(sleep_s)

        raise RuntimeError(f"Request failed after {max_retries} retries. Last error: {last_exc}")

    def get_page_count(self) -> int:
        r = self._request_with_backoff(params=self.params)
        r.raise_for_status()
        data = r.json()
        return int(data["pageCount"])

    def iter_addresses(self, per_page_delay: float = 0.6) -> Iterator[Dict[str, Any]]:
        """
        Tüm sayfalardaki address kayıtlarını yield eder.
        per_page_delay: sayfalar arası bekleme (rate limit'i azaltır)
        """
        for page in range(1, self.page_count + 1):
            params = dict(self.params)
            params["page"] = page

            r = self._request_with_backoff(params=params)
            if not r.ok:

                raise RuntimeError(f"HTTP {r.status_code}: {r.text[:300]}")

            payload = r.json()
            models = payload.get("models", [])
            print(f"Page {page}/{self.page_count}: {len(models)} items")

            for item in models:
                yield item

            time.sleep(per_page_delay + random.uniform(0, 0.35))

    def ingest_addresses(self, out_path: str = "usom_output.jsonl") -> None:
        with open(out_path, "a", encoding="utf-8") as f:
            for item in self.iter_addresses():
                f.write(json.dumps(item, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    ing = USOMIngest()
    ing.ingest_addresses("usom_output.jsonl")
