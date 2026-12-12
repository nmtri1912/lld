import time
import copy

class KeyValue:
    def __init__(self, value, ttl):
        self.value = value
        if ttl is not None:
            self.ttl = time.monotonic() + ttl
        else:
            self.ttl = None

class KeyValueStore:
    def __init__(self):
        self.version = 0
        self.data = {}
        self.snapshots = {}
        self.transaction_data = None
        self.is_transaction_active = False

    def set(self, key, value, ttl = None):
        if ttl is not None and ttl < 0:
            raise ValueError("ttl cannot be negative")
        key_value = KeyValue(value, ttl)
        if self.is_transaction_active:
            self.transaction_data[key] = key_value
        else:
            self.data[key] = key_value

    def get(self, key):
        data = self.transaction_data if self.is_transaction_active else self.data
        key_value = data.get(key)
        if key_value is not None:
            now = time.monotonic()
            if key_value.ttl is None or key_value.ttl > now:
                    return key_value.value
            else:
                self.delete(key)
        return None

    def delete(self, key):
        if self.is_transaction_active:
            self.transaction_data.pop(key, None)
        else:
            self.data.pop(key, None)
    
    def snapshot(self) -> int:
        self.version += 1
        self.snapshots[self.version] = copy.deepcopy(self.data)
        return self.version

    def restore(self, snapshot_id: int) -> None:
        if self.is_transaction_active:
            raise ValueError("Cannot restore during an active transaction")
        if snapshot_id not in self.snapshots:
            raise ValueError("Invalid snapshot ID")
        self.data = copy.deepcopy(self.snapshots[snapshot_id])

    def begin(self):
        if self.is_transaction_active:
            raise ValueError("Transaction already active")
        self.transaction_data = copy.deepcopy(self.data)
        self.is_transaction_active = True

    def commit(self):
        if self.transaction_data is None:
            raise ValueError("No active transaction to commit")
        self.data = self.transaction_data
        self.transaction_data = None
        self.is_transaction_active = False

    def rollback(self):
        if self.transaction_data is None:
            raise ValueError("No active transaction to rollback")
        self.transaction_data = None
        self.is_transaction_active = False