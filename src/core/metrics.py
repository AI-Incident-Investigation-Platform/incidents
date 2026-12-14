from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "path", "status"])
HTTP_DURATION = Histogram("http_request_duration_seconds", "HTTP duration", ["method", "path"])
HTTP_ACTIVE = Gauge("http_requests_active", "HTTP-запросы в обработке", ["method"])
