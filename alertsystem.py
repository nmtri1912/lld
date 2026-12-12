from collections import defaultdict, deque
import uuid

# for example, only support last month, old events can backfill from offline storage, eg s3
MAX_RETENTION_SECONDS = 1000
BUCKET_SIZE_SECONDS = 60

class Bucket:
    def __init__(self, bucket_id):
        self.bucket_id = bucket_id
        self.error_count = 0
        self.total_count = 0

class ServiceInfo:
    def __init__(self):
        self.buckets = deque()

    def add_event(self, event):
        self.clean_up(event["timestamp"])

        bucket_id = event["timestamp"] // BUCKET_SIZE_SECONDS
        if not self.buckets or self.buckets[-1].bucket_id != bucket_id:
            self.buckets.append(Bucket(bucket_id))

        bucket = self.buckets[-1]
        bucket.total_count += 1
        if event["status"] == "error":
            bucket.error_count += 1

    def clean_up(self, now):
        oldest_allowed_time = now - MAX_RETENTION_SECONDS
        while self.buckets:
            bucket_end = (self.buckets[0]["bucket_id"] + 1) * BUCKET_SIZE_SECONDS
            if bucket_end <= oldest_allowed_time:
                self.buckets.popleft()
            else:
                break

    def get_metrics(self, window_seconds, now):
        window_start = now - window_seconds

        error_count = 0
        total_count = 0

        for bucket in self.buckets:
            bucket_start = bucket.bucket_id * BUCKET_SIZE_SECONDS
            bucket_end = (bucket.bucket_id + 1) * BUCKET_SIZE_SECONDS

            if bucket_end <= window_start:
                continue
            if bucket_start >= now:
                continue

            error_count += bucket.error_count
            total_count += bucket.total_count

        return error_count, total_count
    
class AlertRule:
    def __init__(self, service, metric, threshold, window_seconds, cooldown):
        self.rule_id = uuid.uuid4()
        self.service = service
        self.metric = metric
        self.threshold = threshold
        self.window_seconds = window_seconds
        self.cooldown = cooldown
        self.last_triggered_time = None
    
    def is_trigger(self, value):
        return value >= self.threshold
    
    def can_trigger(self, now):
        return self.last_triggered_time is None or now - self.last_triggered_time >= self.cooldown
    
    def mark_triggered(self, now):
        self.last_triggered_time = now

class AlertSystem:
    def __init__(self):
        self.services = defaultdict(ServiceInfo)
        self.alert_rules = {}
    
    def ingest(self, event):
        service_info = self.services[event["service"]]
        service_info.add_event(event)

    def get_service_status_by_rule(self, rule_id, now):
        rule = self.alert_rules.get(rule_id)
        if rule is None:
            return 0
        
        service_info = self.services.get(rule.service)
        if service_info is None:
            return 0
        
        error_count, total_count = service_info.get_metrics(rule.window_seconds, now)
        if rule.metric == "error_count":
            value = error_count
        elif rule.metric == "error_rate":
            value = error_count / total_count if total_count > 0 else 0
        else:
            return 0

        return rule.is_trigger(value)

    def add_alert_rule(self, service, metric, threshold, window_seconds, cooldown):
        if metric not in ["error_count", "error_rate"]:
            raise ValueError("Invalid metric. Must be 'error_count' or 'error_rate'.")
        
        if window_seconds > MAX_RETENTION_SECONDS:
            raise ValueError("Window exceeds retention period")
        
        
        rule = AlertRule(service, metric, threshold, window_seconds, cooldown)
        self.alert_rules[rule.rule_id] = rule
        return rule

    def remove_alert_rule(self, rule_id):
        if rule_id in self.alert_rules:
            del self.alert_rules[rule_id]
    
    def evaluate(self, now):
        for _, rule in self.alert_rules.items():
            service_info = self.services.get(rule.service)
            if service_info is None:
                continue
            
            error_count, total_count = service_info.get_metrics(rule.window_seconds, now)
            if rule.metric == "error_count":
                value = error_count
            elif rule.metric == "error_rate":
                value = error_count / total_count if total_count > 0 else 0
            else:
                continue
            
            if rule.is_trigger(value) and rule.can_trigger(now):
                rule.mark_triggered(now)
                ## create alert, for now just print
                print(f"ALERT: Service '{rule.service}' has {value} {rule.metric} in the last {rule.window_seconds} seconds.")
