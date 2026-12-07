"""Bounded CPU workers for pure clean-case value preparation.

Listing evidence, source ranking, identity guards and SQLite writes remain with
the calling process. Worker exceptions return to that process as case errors.
"""
from concurrent.futures import ProcessPoolExecutor, wait, FIRST_COMPLETED, ALL_COMPLETED
from time import perf_counter


def normalize_batch(items):
    # Lazy import avoids an import cycle and initializes the existing date/field
    # caches independently in each spawned Windows worker.
    from sipp_clean_case_export import normalized_case_values
    result = []
    for case_id, arguments in items:
        started = perf_counter()
        try:
            values, error = normalized_case_values(*arguments), None
        except Exception as exc:
            values, error = None, str(exc)
        result.append((case_id, values, error, perf_counter()-started))
    return result


class NormalizationPool:
    def __init__(self, workers, callback, batch_size=64):
        self.workers = workers
        self.callback = callback
        self.batch_size = batch_size
        self.executor = ProcessPoolExecutor(max_workers=workers)
        self.batch = []
        self.pending = {}
        self.compute_seconds = 0.0

    def add(self, metadata, arguments):
        self.batch.append((metadata, arguments))
        if len(self.batch) >= self.batch_size:
            self._submit()

    def _submit(self):
        if not self.batch:
            return
        batch, self.batch = self.batch, []
        items = [(metadata['case_id'], arguments) for metadata, arguments in batch]
        future = self.executor.submit(normalize_batch, items)
        self.pending[future] = {metadata['case_id']: metadata for metadata, _ in batch}
        if len(self.pending) >= self.workers:
            self._drain()

    def _drain(self, all_done=False):
        if not self.pending:
            return
        completed, _ = wait(self.pending, return_when=ALL_COMPLETED if all_done else FIRST_COMPLETED)
        for future in completed:
            metadata = self.pending.pop(future)
            for case_id, values, error, compute_seconds in future.result():
                self.compute_seconds += compute_seconds
                self.callback(metadata[case_id], values, error)

    def flush(self):
        """Flush each court before its rank/identity context can change."""
        self._submit()
        self._drain(all_done=True)

    def close(self):
        try:
            self.flush()
        finally:
            self.executor.shutdown(wait=True)
